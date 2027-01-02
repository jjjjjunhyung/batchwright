//! The signals with which a system asks a program to end (R29).

pub(crate) use own::Signals;

#[cfg(feature = "signal")]
mod own {
    use crate::error::{Error, ErrorKind};
    use crate::log::warn;
    use crate::shared::lock;
    use std::io;
    use std::sync::{LazyLock, Mutex, OnceLock, mpsc};
    use std::thread;
    use std::time::{Duration, Instant};
    use tokio::sync::watch;

    /// What the signals of this program have asked for.
    #[derive(Default)]
    struct State {
        /// The first one, once it has come, and when that was.
        first: watch::Sender<Option<(&'static str, Instant)>>,
        /// How many starts are at work that listen to them.
        starts: Mutex<usize>,
    }

    static STATE: LazyLock<State> = LazyLock::new(State::default);

    /// For a job that listens to them, or why that does not work.
    pub(crate) struct Signals(Result<(), String>);

    /// A start that does, for as long as it is at work.
    pub(crate) struct Listens(());

    impl Signals {
        /// From now on they belong to the engine. tokio never gives a signal back once somebody has listened to it, so one thread does it for
        /// all starts, for as long as the program lives.
        pub fn listen() -> Self {
            static LISTENS: OnceLock<Result<(), String>> = OnceLock::new();
            let begin = || {
                let (ready, is_ready) = mpsc::channel();
                let listener = thread::Builder::new().name("batchwright signals".into());
                listener.spawn(move || listen(&ready))?;
                is_ready.recv().map_err(io::Error::other)?
            };
            let listens = LISTENS.get_or_init(|| begin().map_err(|e| e.to_string()));
            Signals(listens.clone())
        }

        pub fn start(self) -> Result<Listens, Error> {
            self.0.map_err(|e| {
                let what = "cannot listen to the signals of the system for `stop_on_signals`";
                Error::new(ErrorKind::Misuse, what).because(e)
            })?;
            *lock(&STATE.starts) += 1;
            Ok(Listens(()))
        }
    }

    impl Listens {
        /// Waits for the first one. It can have come before this start.
        pub fn asked(&self) -> impl Future<Output = &'static str> + Send + use<> {
            let mut first = STATE.first.subscribe();
            async move {
                match first.wait_for(Option::is_some).await.map(|first| *first) {
                    Ok(Some((signal, _))) => signal,
                    _ => std::future::pending().await,
                }
            }
        }
    }

    impl Drop for Listens {
        fn drop(&mut self) {
            *lock(&STATE.starts) -= 1;
        }
    }

    impl State {
        /// The first one asks all starts to stop. Another one, or one for which nobody is there, ends the program as if nobody listened.
        fn came(&self, signal: &'static str, code: i32) {
            let starts = lock(&self.starts);
            let first = *self.first.borrow();
            match first {
                // Some programs send each of them twice. `timeout` sends it to this program, and to the group it is in.
                Some((_, at)) if at.elapsed() < Duration::from_secs(1) => return,
                None if *starts > 0 => {
                    self.first.send_replace(Some((signal, Instant::now())));
                    return;
                }
                _ => {}
            }
            if *starts > 0 {
                let starts = *starts;
                warn!(
                    signal,
                    starts, "a signal came again, and ends the program at once"
                );
            }
            std::process::exit(code);
        }
    }

    fn listen(ready: &mpsc::Sender<io::Result<()>>) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        let listened = runtime.and_then(|runtime| runtime.block_on(listen_for_ever(ready)));
        if let Err(e) = listened {
            let _ = ready.send(Err(e));
        }
    }

    #[cfg(unix)]
    async fn listen_for_ever(ready: &mpsc::Sender<io::Result<()>>) -> io::Result<()> {
        use tokio::signal::unix::{SignalKind, signal};
        let (mut end, mut interrupt) = (
            signal(SignalKind::terminate())?,
            signal(SignalKind::interrupt())?,
        );
        let _ = ready.send(Ok(()));
        loop {
            tokio::select! {
                _ = end.recv() => STATE.came("SIGTERM", 143),
                _ = interrupt.recv() => STATE.came("SIGINT", 130),
            }
        }
    }

    #[cfg(windows)]
    async fn listen_for_ever(ready: &mpsc::Sender<io::Result<()>>) -> io::Result<()> {
        let mut interrupt = tokio::signal::windows::ctrl_c()?;
        let _ = ready.send(Ok(()));
        loop {
            interrupt.recv().await;
            STATE.came("Ctrl-C", 130);
        }
    }
}

/// Without the feature no job can ask for them.
#[cfg(not(feature = "signal"))]
mod own {
    use crate::error::Error;

    pub(crate) enum Signals {}
    pub(crate) enum Listens {}

    impl Signals {
        pub fn start(self) -> Result<Listens, Error> {
            match self {}
        }
    }

    impl Listens {
        pub fn asked(&self) -> std::future::Pending<&'static str> {
            match *self {}
        }
    }
}
