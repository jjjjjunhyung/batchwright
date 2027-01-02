//! Between a process and the server there is a door, where every request of the engine waits until it is told what becomes of it.

use crate::cluster::{Cluster, has};
use batchwright::mongodb::Mongo;
use mongodb::Client;
use mongodb::options::{ClientOptions, ServerAddress, ServerMonitoringMode};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, oneshot};
use tokio::time::timeout;

/// How long a request may take. It is much longer than any of them needs, because the computer can have too much to do.
const LIMIT: Duration = Duration::from_secs(60);

/// What becomes of a request.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Fate {
    Pass,
    /// It is carried out, and nobody hears the answer.
    Lose,
    /// It does not arrive.
    Cut,
    /// It arrives when somebody lets the late ones go on.
    Late,
}

/// Where the requests of a process wait.
#[derive(Default)]
pub struct Door {
    waiting: Mutex<Vec<oneshot::Sender<Fate>>>,
    late: Mutex<Vec<oneshot::Sender<()>>>,
    /// How many requests are on their way to the server or back.
    under_way: AtomicUsize,
    /// How many wait until most members have what they have written.
    held: AtomicUsize,
    /// Whether the process is at its end.
    has_ended: AtomicBool,
    changed: Notify,
    /// Ends the call that the process is in.
    cut: Notify,
}

impl Door {
    /// For the next case.
    pub fn clear(&self) {
        self.waiting.lock().unwrap().clear();
        self.forget_late();
        self.under_way.store(0, SeqCst);
        self.held.store(0, SeqCst);
        self.has_ended.store(false, SeqCst);
    }

    pub fn has_ended(&self) -> bool {
        self.has_ended.load(SeqCst)
    }

    /// The process is at its end.
    pub fn ends(&self) {
        self.has_ended.store(true, SeqCst);
        self.changed.notify_one();
    }

    /// Whether a request is on its way to the server or back.
    fn is_under_way(&self) -> bool {
        self.under_way.load(SeqCst) > 0
    }

    /// Whether the process can do nothing until somebody decides what comes next.
    fn waits(&self) -> bool {
        let held = self.held.load(SeqCst) > 0;
        held || self.has_ended() || !self.waiting.lock().unwrap().is_empty()
    }

    /// Comes back when nothing happens here any more until somebody decides what comes next.
    pub async fn quiet(&self) -> Result<(), String> {
        self.until(|| self.waits() && !self.is_under_way()).await
    }

    /// Comes back when no request is under way any more.
    pub async fn carried_out(&self) -> Result<(), String> {
        self.until(|| !self.is_under_way()).await
    }

    async fn until(&self, is_so: impl Fn() -> bool) -> Result<(), String> {
        let until = async {
            while !is_so() {
                // A notice can get lost if somebody else has waited for it.
                let _ = timeout(Duration::from_millis(20), self.changed.notified()).await;
            }
        };
        let in_time = timeout(LIMIT, until).await;
        in_time.map_err(|_| format!("nothing happens any more at a door for {LIMIT:?}"))
    }

    /// How many requests wait for what becomes of them.
    pub fn waiting(&self) -> usize {
        let mut waiting = self.waiting.lock().unwrap();
        waiting.retain(|tell| !tell.is_closed());
        waiting.len()
    }

    /// Decides what becomes of one of the requests that wait.
    pub fn decide(&self, which: usize, fate: Fate) {
        let tell = self.waiting.lock().unwrap().remove(which);
        self.under_way.fetch_add(1, SeqCst);
        if tell.send(fate).is_err() {
            self.under_way.fetch_sub(1, SeqCst);
        }
    }

    pub fn has_late(&self) -> bool {
        !self.late.lock().unwrap().is_empty()
    }

    /// The first of the late requests arrives.
    pub fn let_late_go(&self) {
        let tell = self.late.lock().unwrap().remove(0);
        self.under_way.fetch_add(1, SeqCst);
        if tell.send(()).is_err() {
            self.under_way.fetch_sub(1, SeqCst);
        }
    }

    /// The late requests never arrive.
    pub fn forget_late(&self) {
        self.late.lock().unwrap().clear();
    }

    /// One more waits for most members.
    pub fn holds(&self) {
        self.held.fetch_add(1, SeqCst);
    }

    /// Somebody who has waited for most members hears what has become of it.
    pub fn goes_on(&self, tell: oneshot::Sender<bool>, is_sure: bool) {
        self.held.fetch_sub(1, SeqCst);
        self.under_way.fetch_add(1, SeqCst);
        if tell.send(is_sure).is_err() {
            self.under_way.fetch_sub(1, SeqCst);
        }
    }

    fn done(&self) {
        self.under_way.fetch_sub(1, SeqCst);
        self.changed.notify_one();
    }

    /// The process gives up the call that it is in, as after the time limit of a call.
    pub fn cut_call(&self) {
        self.cut.notify_one();
    }

    /// A call of the process. It is nothing if the process has given it up.
    pub async fn call<T>(&self, call: impl Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            () = self.cut.notified() => None,
            answer = call => Some(answer),
        }
    }

    /// Makes a call again and again, until there is an answer that is no error.
    pub async fn insist<T, E>(&self, call: impl AsyncFn() -> Result<T, E>) -> T {
        loop {
            match self.call(call()).await {
                Some(Ok(answer)) => return answer,
                Some(Err(_)) => tokio::time::sleep(Duration::from_millis(1)).await,
                None => {}
            }
        }
    }
}

/// One of the processes that share the runs.
pub struct Process {
    pub store: Mongo,
    pub door: Arc<Door>,
}

impl Process {
    /// Only the engine has to go through the door. `near` is the client for everything else.
    pub async fn new(
        address: &str,
        database: &str,
        near: &Client,
        cluster: &Arc<Cluster>,
    ) -> batchwright::Result<Self> {
        let door = Arc::new(Door::default());
        let mut options = ClientOptions::parse(address).await?;
        let Some(ServerAddress::Tcp { host, port }) = options.hosts.first() else {
            return Err("the address has to name a server".into());
        };
        let server = (host.clone(), port.unwrap_or(27017));
        let port = open(server, Arc::clone(&door), Arc::clone(cluster)).await?;
        options.hosts = vec![ServerAddress::Tcp {
            host: "127.0.0.1".into(),
            port: Some(port),
        }];
        options.direct_connection = Some(true);
        // The driver does not ask for the state of the server in between.
        options.server_monitoring_mode = Some(ServerMonitoringMode::Poll);
        options.heartbeat_freq = Some(Duration::from_secs(600));
        if cluster.is_on {
            // The server would say what has become of the first try, and not do it once more after a failover.
            (options.retry_writes, options.retry_reads) = (Some(false), Some(false));
        }
        let own = Client::with_options(options)?;
        let store = Mongo::with_clients(own, near.clone(), database);
        Ok(Process { store, door })
    }
}

/// Opens the door, and returns its port.
async fn open(server: (String, u16), door: Arc<Door>, cluster: Arc<Cluster>) -> io::Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let (server, door, cluster) = (server.clone(), door.clone(), cluster.clone());
            tokio::spawn(async move {
                // An error means that one of the two is gone, and this ends the other one.
                let _ = carry(client, server, &door, &cluster).await;
            });
        }
    });
    Ok(port)
}

/// Carries the requests of one connection to the server, and the answers back.
async fn carry(
    mut client: TcpStream,
    server: (String, u16),
    door: &Arc<Door>,
    cluster: &Cluster,
) -> io::Result<()> {
    let mut server = TcpStream::connect(server).await?;
    client.set_nodelay(true)?;
    server.set_nodelay(true)?;
    loop {
        let mut request = message(&mut client).await?;
        if !has(&request, b"batchwright_") {
            // One of the driver itself, such as the first one of each connection.
            let answer = ask(&mut server, &request).await?;
            client.write_all(&answer).await?;
            continue;
        }
        let (tell, hear) = oneshot::channel();
        door.waiting.lock().unwrap().push(tell);
        door.changed.notify_one();
        let Ok(fate) = hear.await else {
            return Ok(());
        };
        match fate {
            Fate::Cut => {
                door.done();
                return Ok(());
            }
            Fate::Late => {
                let (tell, hear) = oneshot::channel();
                door.late.lock().unwrap().push(tell);
                // The process does not wait for it any more.
                door.done();
                if hear.await.is_ok() {
                    cluster.takes(&mut request);
                    let _ = ask(&mut server, &request).await;
                    door.done();
                }
                return Ok(());
            }
            Fate::Lose => {
                cluster.takes(&mut request);
                let _ = ask(&mut server, &request).await;
                door.done();
                return Ok(());
            }
            Fate::Pass => {}
        }
        let waits = cluster.takes(&mut request);
        let Ok(answer) = ask(&mut server, &request).await else {
            door.done();
            return Ok(());
        };
        if waits {
            let sure = cluster.hold(door);
            door.done();
            match sure.await {
                Ok(true) => {}
                Ok(false) => {
                    door.done();
                    return Ok(());
                }
                // The case is over.
                Err(_) => return Ok(()),
            }
        }
        let heard = client.write_all(&answer).await;
        door.done();
        heard?;
    }
}

async fn ask(server: &mut TcpStream, request: &[u8]) -> io::Result<Vec<u8>> {
    server.write_all(request).await?;
    message(server).await
}

/// Reads one whole message. It begins with its length.
async fn message(from: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut message = vec![0; 4];
    from.read_exact(&mut message).await?;
    let length = u32::from_le_bytes(message[..].try_into().expect("4 bytes"));
    message.resize((length as usize).max(4), 0);
    from.read_exact(&mut message[4..]).await?;
    Ok(message)
}
