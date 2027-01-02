//! Stands between one process and the database, and loses what it is told to lose.

use crate::plan::Cut;
use mongodb::bson::Document;
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

pub struct Relay {
    pub port: u16,
    line: Arc<Line>,
    listening: JoinSet<()>,
    /// Closed when the last connection has ended.
    open: mpsc::Receiver<()>,
}

/// The language of a database.
#[derive(Clone, Copy, PartialEq)]
pub enum Protocol {
    Postgres,
    /// Also that of MariaDB.
    Mysql,
    Mongodb,
}

impl Protocol {
    pub fn of(url: &str) -> Self {
        match url.split(':').next() {
            Some("mongodb" | "mongodb+srv") => Protocol::Mongodb,
            Some("mysql" | "mariadb") => Protocol::Mysql,
            _ => Protocol::Postgres,
        }
    }
}

struct Line {
    server: String,
    protocol: Protocol,
    /// What happens to which commit, counting from 1.
    cuts: BTreeMap<u32, Cut>,
    commits: Mutex<Commits>,
    /// How many connections there were.
    connections: AtomicU64,
    silence: watch::Sender<Silence>,
    /// The words of the message that is held back.
    #[cfg(test)]
    hold: Mutex<Option<&'static [u8]>>,
}

#[derive(Default)]
struct Commits {
    count: u32,
    cut: Vec<Cut>,
    /// What happens to the next one, whatever its number is.
    next: Option<Cut>,
    /// What happens to the second try of a commit. Only the driver of MongoDB makes one.
    again: HashMap<String, Cut>,
}

#[derive(Default)]
struct Silence {
    /// Nothing gets through.
    all: bool,
    /// Nothing gets through on the connections with a number below this one.
    before: u64,
    /// The answers are thrown away on the connections with a number below this one.
    unheard: u64,
    /// Nothing gets through on these connections.
    deaf: Vec<u64>,
    /// All connections have ended, and new ones end at once.
    away: bool,
}

impl Relay {
    pub async fn open(
        server: &str,
        protocol: Protocol,
        cuts: BTreeMap<u32, Cut>,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let line = Arc::new(Line {
            server: server.into(),
            protocol,
            cuts,
            commits: Mutex::default(),
            connections: AtomicU64::new(0),
            silence: watch::Sender::default(),
            #[cfg(test)]
            hold: Mutex::default(),
        });
        let (is_open, open) = mpsc::channel(1);
        let mut listening = JoinSet::new();
        listening.spawn(listen(listener, Arc::clone(&line), is_open));
        Ok(Relay {
            port,
            line,
            listening,
            open,
        })
    }

    /// Cuts the next commit. The second try of the driver of MongoDB is lost as well.
    #[cfg(test)]
    pub fn cut_next(&self, cut: Cut) {
        self.line.commits.lock().unwrap().next = Some(cut);
    }

    /// Holds back the next message with these words, and all that comes after it on its connection.
    #[cfg(test)]
    pub fn hold(&self, words: &'static [u8]) {
        *self.line.hold.lock().unwrap() = Some(words);
    }

    /// Waits until there is such a message.
    #[cfg(test)]
    pub async fn holds(&self) {
        let mut silence = self.line.silence.subscribe();
        let _ = silence.wait_for(|silence| !silence.deaf.is_empty()).await;
    }

    /// Lets it go.
    #[cfg(test)]
    pub fn let_go(&self) {
        let silence = &self.line.silence;
        silence.send_modify(|silence| silence.deaf.clear());
    }

    pub fn silence(&self, all: bool) {
        self.line.silence.send_modify(|silence| silence.all = all);
    }

    /// Ends all connections, and new ones as well for as long as this is so.
    pub fn away(&self, away: bool) {
        let silence = &self.line.silence;
        silence.send_modify(|silence| silence.away = away);
    }

    /// Lets nothing through any more on the connections that are open now.
    pub fn deafen(&self) {
        let open = self.line.connections.load(Relaxed);
        let silence = &self.line.silence;
        silence.send_modify(|silence| silence.before = open);
    }

    /// Loses all answers from now on, on the connections that are open now. The database still does
    /// what it is asked to do.
    pub fn mute(&self) {
        let open = self.line.connections.load(Relaxed);
        let silence = &self.line.silence;
        silence.send_modify(|silence| silence.unheard = open);
    }

    /// Lets everything arrive that was held back, and waits for that. Returns what happened to commits.
    pub async fn end(mut self) -> Vec<Cut> {
        self.listening.shutdown().await;
        self.line.silence.send_replace(Silence::default());
        let _ = timeout(Duration::from_secs(10), self.open.recv()).await;
        self.line.commits.lock().unwrap().cut.clone()
    }
}

async fn listen(listener: TcpListener, line: Arc<Line>, is_open: mpsc::Sender<()>) {
    loop {
        if let Ok((client, _)) = listener.accept().await {
            let (line, is_open) = (Arc::clone(&line), is_open.clone());
            tokio::spawn(async move {
                let mut silence = line.silence.subscribe();
                tokio::select! {
                    // An error means that one of the two is gone, and this ends the other one.
                    _ = carry(&line, client) => {}
                    _ = silence.wait_for(|silence| silence.away) => {}
                }
                drop(is_open);
            });
        }
    }
}

/// What happens to the answers of one connection.
#[derive(Default)]
struct Answers {
    /// They are thrown away.
    muted: AtomicBool,
    /// One was thrown away.
    heard: Notify,
}

async fn carry(line: &Arc<Line>, client: TcpStream) -> io::Result<()> {
    let number = line.connections.fetch_add(1, Relaxed);
    let server = TcpStream::connect(&line.server).await?;
    client.set_nodelay(true)?;
    server.set_nodelay(true)?;
    let (mut from_client, to_client) = client.into_split();
    let (from_server, mut to_server) = server.into_split();
    let answers = Arc::new(Answers::default());
    let mut back = JoinSet::new();
    {
        let (line, answers) = (Arc::clone(line), Arc::clone(&answers));
        back.spawn(
            async move { bring_back(&line, number, &answers, from_server, to_client).await },
        );
    }

    let mut first = true;
    loop {
        let message = read(&mut from_client, line.protocol, first).await?;
        first = false;
        #[cfg(test)]
        if line.has_to_wait(&message) {
            let silence = &line.silence;
            silence.send_modify(|silence| silence.deaf.push(number));
        }
        line.passable(number).await;
        let Some(cut) = line.cut(&message) else {
            to_server.write_all(&message).await?;
            continue;
        };
        match cut {
            Cut::Before => return Ok(()),
            Cut::Stall => {
                // The driver of MongoDB first looks for the server, over a connection of its own.
                let looks = u64::from(line.protocol == Protocol::Mongodb);
                let next = line.connections.load(Relaxed) + looks;
                let silence = &line.silence;
                silence.send_modify(|silence| silence.deaf.push(next));
                return Ok(());
            }
            Cut::Deaf => {
                let silence = &line.silence;
                silence.send_modify(|silence| silence.deaf.push(number));
                line.passable(number).await;
                to_server.write_all(&message).await?;
            }
            Cut::After | Cut::Mute => {
                answers.muted.store(true, Relaxed);
                to_server.write_all(&message).await?;
                if cut == Cut::After {
                    // Until there is an answer, it is not sure that the database has done it.
                    let _ = timeout(Duration::from_secs(2), answers.heard.notified()).await;
                    return Ok(());
                }
            }
            Cut::Late(ms) => {
                back.shutdown().await;
                drop(from_client);
                sleep(Duration::from_millis(ms)).await;
                line.passable(number).await;
                to_server.write_all(&message).await?;
                // The database may not have read it yet.
                sleep(Duration::from_secs(1)).await;
                return Ok(());
            }
        }
    }
}

async fn bring_back(
    line: &Line,
    number: u64,
    answers: &Answers,
    mut from_server: OwnedReadHalf,
    mut to_client: OwnedWriteHalf,
) -> io::Result<()> {
    let mut bytes = vec![0; 64 * 1024];
    loop {
        let length = from_server.read(&mut bytes).await?;
        if answers.muted.load(Relaxed) || number < line.silence.borrow().unheard {
            answers.heard.notify_one();
            if length == 0 {
                // The process does not hear of this end either.
                std::future::pending::<()>().await;
            }
            continue;
        }
        line.passable(number).await;
        if length == 0 {
            return Ok(());
        }
        to_client.write_all(&bytes[..length]).await?;
    }
}

/// Reads one whole message to the database.
async fn read(from: &mut OwnedReadHalf, protocol: Protocol, first: bool) -> io::Result<Vec<u8>> {
    // In PostgreSQL there is a letter before the length, except in the first message, and the
    // length does not count it.
    let letter = usize::from(protocol == Protocol::Postgres && !first);
    let mut message = vec![0; letter + 4];
    from.read_exact(&mut message).await?;
    let length: [u8; 4] = message[letter..].try_into().expect("4 bytes");
    let length = match protocol {
        Protocol::Mongodb => i32::from_le_bytes(length) as usize,
        Protocol::Postgres => i32::from_be_bytes(length) as usize,
        // Three bytes, and then one with a number, which the length does not count either.
        Protocol::Mysql => (u32::from_le_bytes(length) & 0xff_ffff) as usize + 4,
    };
    let begun = message.len();
    message.resize((letter + length).max(begun), 0);
    from.read_exact(&mut message[begun..]).await?;
    Ok(message)
}

impl Line {
    async fn passable(&self, number: u64) {
        let mut silence = self.silence.subscribe();
        let _ = silence
            .wait_for(|silence| {
                !silence.all && number >= silence.before && !silence.deaf.contains(&number)
            })
            .await;
    }

    #[cfg(test)]
    fn has_to_wait(&self, message: &[u8]) -> bool {
        let mut hold = self.hold.lock().unwrap();
        let waits = hold.is_some_and(|words| message.windows(words.len()).any(|w| w == words));
        if waits {
            *hold = None;
        }
        waits
    }

    /// What has to happen to this message, if it is a commit whose turn it is.
    fn cut(&self, message: &[u8]) -> Option<Cut> {
        let transaction = match self.protocol {
            Protocol::Mongodb => Some(mongodb_commit(message)?),
            Protocol::Postgres => (message == b"Q\0\0\0\x0bCOMMIT\0").then_some(None)?,
            // It goes together with the statements before and after it.
            Protocol::Mysql => {
                let commit = b"COMMIT and no chain";
                let mut pieces = message.windows(commit.len());
                pieces.any(|piece| piece == commit).then_some(None)?
            }
        };
        let mut commits = self.commits.lock().unwrap();
        if let Some(cut) = transaction.as_ref().and_then(|id| commits.again.remove(id)) {
            return Some(cut);
        }
        commits.count += 1;
        let next = commits.next.take();
        let cut = next.or_else(|| self.cuts.get(&commits.count).copied())?;
        commits.cut.push(cut);
        // The driver of MongoDB asks again by itself. Every other time this is lost as well, so that
        // the engine has to find out what happened.
        if let Some(id) = transaction.filter(|_| next.is_some() || commits.count % 2 == 1) {
            let again = match cut {
                Cut::After => Cut::After,
                _ => Cut::Before,
            };
            commits.again.insert(id, again);
        }
        Some(cut)
    }
}

/// The session and the number of the transaction that a message to MongoDB commits.
fn mongodb_commit(message: &[u8]) -> Option<String> {
    // 16 bytes of header, 4 of flags and 1 for the kind of what follows. Then comes the command.
    let command = message.get(21..)?;
    // Its length, and the type of the first field.
    if !command.get(5..)?.starts_with(b"commitTransaction\0") {
        return None;
    }
    let command = Document::from_reader(command).ok()?;
    let session = command.get_document("lsid").ok()?;
    Some(format!("{session} {}", command.get_i64("txnNumber").ok()?))
}
