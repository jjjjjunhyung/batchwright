//! One case: starts processes, hurts them, and starts others until the run is completed.

use crate::check::{check, files};
use crate::db::{Db, Left, insist};
use crate::jobs::{Told, Work, text_of};
use crate::plan::{Case, Cut, Kind, Life, Plan, What, When, number};
use crate::receiver::Receiver;
use crate::relay::{Protocol, Relay};
use crate::trace::begun_without_an_answer;
use batchwright::Result;
use batchwright::store::Store;
use futures_util::future::join_all;
use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::fmt::Write as _;
use std::fs;
use std::io::{self, BufRead, Write as _};
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep, sleep_until, timeout};

/// How long it may take after the last bad thing until the run is completed, and then until all
/// processes have ended. The longest lease of a part that lost 4 owners is 32 seconds.
const LIMIT: Duration = Duration::from_secs(40);
/// As long as the last process was about to save something a moment ago, the disk or the computer is only slow.
const MOMENT: Duration = Duration::from_secs(5);
/// How long to wait after that, to see whether it ends at all.
const LAST_LIMIT: Duration = Duration::from_secs(150);

/// What all cases use.
pub struct Tools {
    pub program: PathBuf,
    /// For files and logs.
    pub folder: PathBuf,
    /// Whether the tables and logs stay, also if nothing is wrong.
    pub keep: bool,
    /// How often the connections of all cases were ended.
    pub ended_all: AtomicU32,
    pub signals: Signals,
}

/// Sends signals through one shell, because a new process for each of them would take too long.
pub struct Signals(Mutex<Shell>);

type Shell = (
    std::process::ChildStdin,
    io::BufReader<std::process::ChildStdout>,
);

impl Signals {
    pub fn new() -> io::Result<Self> {
        let mut shell = std::process::Command::new("/bin/sh")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let pipes = shell.stdin.take().zip(shell.stdout.take());
        let (ask, answer) = pipes.expect("both are pipes");
        Ok(Signals(Mutex::new((ask, io::BufReader::new(answer)))))
    }

    /// Comes back when the signal was sent, so that the number cannot belong to another process.
    fn send(&self, signal: &str, process: u32) {
        let (ask, answer) = &mut *self.0.lock().unwrap();
        let sent = writeln!(ask, "kill -{signal} {process} 2>/dev/null; echo");
        sent.and_then(|()| answer.read_line(&mut String::new()))
            .expect("the shell is there");
    }
}

/// What happened in a case.
#[derive(Default)]
pub struct Story {
    pub processes: u32,
    pub kills: u32,
    pub freezes: u32,
    /// The commits that were cut, with the process.
    pub cuts: Vec<(usize, Cut)>,
    pub ends: u32,
    /// Whether the connections of all cases were ended meanwhile, perhaps by another case.
    pub ended_all: bool,
    pub silences: u32,
    /// How often a process could not reach the database for a while.
    pub outages: u32,
    /// The processes that may have lost what they were doing, one entry for each time.
    pub interrupted: Vec<usize>,
    /// How often a part had to be freed because it had lost too many owners.
    pub unblocked: u32,
    /// The starts that ended with an error.
    pub failed: Vec<Failed>,
    /// How long processes stood still.
    pub frozen: HashMap<usize, Duration>,
    /// What the starts said that completed the run.
    pub completed: Vec<Told>,
    /// What is not as it should be.
    pub wrong: Vec<String>,
    /// Every bad thing with the time, for a person to read.
    lines: Vec<String>,
}

pub struct Failed {
    pub who: usize,
    pub kind: String,
    pub error: String,
}

struct Scene<'a, D> {
    tools: &'a Tools,
    db: &'a D,
    url: &'a str,
    plan: &'a Plan,
    receiver: Receiver,
    file: PathBuf,
    next: AtomicUsize,
    completed: AtomicBool,
    /// When the last bad thing was over, or the run was completed.
    calm: Mutex<Instant>,
    /// When a process was about to save something the last time.
    saves: Mutex<Instant>,
    /// The ids of the processes that have not ended.
    alive: Mutex<BTreeMap<usize, u32>>,
    /// Those of the processes. They stay open until the end, because a commit can still be on its way
    /// when its process is gone.
    relays: Mutex<Vec<(usize, Relay)>>,
    story: Mutex<Story>,
}

/// The kind of the error if a part has lost too many owners.
pub const GIVEN_UP: &str = "Some(GivenUp)";

/// How a process ended.
enum End {
    Told(Told),
    /// By a signal of ours.
    Killed,
    /// Nobody knows why.
    Gone,
}

/// Plays a case. If something is wrong, its tables and logs stay.
pub async fn play<D: Db>(tools: &Tools, db: &D, url: &str, plan: &Plan) -> Result<Story> {
    let case = &plan.case;
    let file = tools.folder.join(format!("{}.csv", case.name));
    if case.kind == (Kind::Load { file: true }) {
        fs::write(&file, rows_of_file(case))?;
    }
    insist(async || db.make_tables(case).await).await?;
    let scene = Scene {
        tools,
        db,
        url,
        plan,
        receiver: Receiver::open().await?,
        file,
        next: AtomicUsize::new(0),
        completed: AtomicBool::new(false),
        calm: Mutex::new(Instant::now()),
        saves: Mutex::new(Instant::now()),
        alive: Mutex::default(),
        relays: Mutex::default(),
        story: Mutex::default(),
    };
    let ended_all = tools.ended_all.load(Relaxed);
    let all = async {
        join_all((0..plan.processes).map(|_| scene.keep_going())).await;
        scene.start_again().await;
    };
    // Processes that are left are killed when `all` is dropped.
    let ended = tokio::select! {
        () = all => true,
        () = scene.watch() => false,
        never = scene.look_at_files() => match never {},
    };
    let mut story = scene.story.into_inner().unwrap();
    story.ended_all = tools.ended_all.load(Relaxed) > ended_all;
    let mut left = match ended {
        true => insist(async || db.left_open(case).await).await?,
        false => BTreeMap::new(),
    };
    // What a process had sent before it died can arrive now. It can begin a transaction that nobody
    // will end, but that one has nothing locked, because all parts are done.
    for (who, relay) in scene.relays.into_inner().unwrap() {
        let cuts = relay.end().await.into_iter();
        story.cuts.extend(cuts.map(|cut| (who, cut)));
    }
    let cuts = format!("the commits that were cut: {:?}", story.cuts);
    story.lines.push(cuts);
    if ended {
        let calls = scene.receiver.calls();
        let wrong = insist(async || check(db, plan, &story, &calls, &tools.folder).await).await?;
        story.wrong.extend(wrong);
        // All processes are gone. A connection that was lost a moment ago can still be open there.
        for _ in 0..8 {
            if !left.is_empty() {
                sleep(Duration::from_millis(250)).await;
                let now = insist(async || db.left_open(case).await).await?;
                left.retain(|name, _| now.contains_key(name));
            }
        }
        let logs = |by: &str| fs::read_to_string(tools.folder.join(format!("{by}.log")));
        story.wrong.extend(in_the_way(left.into_values(), logs));
    }

    if tools.keep || !story.wrong.is_empty() {
        let lines = story.lines.join("\n");
        fs::write(tools.folder.join(format!("{}.story", case.name)), lines)?;
        return Ok(story);
    }
    insist(async || db.drop_tables(case).await).await?;
    for who in 0..scene.next.into_inner() {
        let _ = fs::remove_file(tools.folder.join(format!("{}-{who}.log", case.name)));
    }
    let _ = fs::remove_file(&scene.file);
    for name in files(case).keys() {
        let _ = fs::remove_file(tools.folder.join(name));
    }
    Ok(story)
}

fn rows_of_file(case: &Case) -> String {
    let mut text = String::from("id,n\n");
    for id in 1..=case.rows {
        let _ = match id % 83 {
            2 => writeln!(text, "{id},?"),
            _ => writeln!(text, "{id},{}", number(id)),
        };
    }
    text
}

impl<D: Db> Scene<'_, D> {
    fn case(&self) -> &Case {
        &self.plan.case
    }

    fn note(&self, line: String) {
        let now = crate::trace::now();
        self.story
            .lock()
            .unwrap()
            .lines
            .push(format!("{now} {line}"));
    }

    fn wrong(&self, what: String) {
        self.note(what.clone());
        self.story.lock().unwrap().wrong.push(what);
    }

    /// Starts one process after another until the run is completed.
    async fn keep_going(&self) {
        while !self.completed.load(Relaxed) {
            let who = self.next.fetch_add(1, Relaxed);
            let life = self.plan.lives.get(who).cloned().unwrap_or_default();
            sleep(Duration::from_millis(life.pause.max(50))).await;
            if self.completed.load(Relaxed) {
                return;
            }
            match self.live(who, life).await {
                End::Told(Told::Failed { kind, error }) => {
                    if kind == GIVEN_UP {
                        self.unblock().await;
                    }
                    let mut story = self.story.lock().unwrap();
                    story.interrupted.push(who);
                    story.failed.push(Failed { who, kind, error });
                }
                End::Told(told) => {
                    if !self.completed.swap(true, Relaxed) {
                        *self.calm.lock().unwrap() = Instant::now();
                    }
                    self.story.lock().unwrap().completed.push(told);
                }
                End::Killed => {}
                End::Gone => {
                    self.wrong(format!("process {who} ended without a word, see its log"));
                }
            }
        }
    }

    /// Comes back if it takes much too long.
    async fn watch(&self) {
        let calm = || self.calm.lock().unwrap().elapsed();
        let saves = || self.saves.lock().unwrap().elapsed();
        while calm() < LAST_LIMIT && (calm() < LIMIT || saves() < MOMENT) {
            sleep(LIMIT.saturating_sub(calm()).max(MOMENT / 10)).await;
        }
        self.look().await;
        while calm() < LAST_LIMIT {
            sleep(LAST_LIMIT.saturating_sub(calm())).await;
        }
        self.wrong(format!(
            "nothing has changed {LAST_LIMIT:?} after the last harm"
        ));
    }

    /// Looks at the files all the time. Whatever is there under its name has to be whole.
    async fn look_at_files(&self) -> Infallible {
        let (files, mut seen) = (files(self.case()), BTreeMap::new());
        loop {
            for (name, text) in &files {
                let path = self.tools.folder.join(name);
                let Ok(about) = fs::metadata(&path) else {
                    continue;
                };
                // It is another file whenever one gets the name.
                if seen.insert(name, about.ino()) != Some(about.ino()) {
                    let found = text_of(self.case(), &path);
                    if found.ok().as_ref() != Some(text) {
                        self.wrong(format!("{name} was there before it was whole"));
                    }
                }
            }
            sleep(Duration::from_millis(5)).await;
        }
    }

    async fn unblock(&self) {
        self.story.lock().unwrap().unblocked += 1;
        let (store, key) = (self.db.store(), &self.case().name);
        if let Err(e) = insist(async || Ok(store.unblock("chaos", key).await?)).await {
            self.wrong(format!("cannot unblock: {e}"));
        }
    }

    /// A start of a completed run changes nothing and returns the same (R2).
    async fn start_again(&self) {
        let who = self.next.fetch_add(1, Relaxed);
        let end = self.live(who, Life::default()).await;
        let mut story = self.story.lock().unwrap();
        match end {
            End::Told(told @ Told::Completed { already: true, .. }) => story.completed.push(told),
            End::Told(told) => story
                .wrong
                .push(format!("a start of the completed run told {told:?}")),
            _ => story
                .wrong
                .push("a start of the completed run did not end well".into()),
        }
    }

    /// One process, from its start to its end.
    async fn live(&self, who: usize, life: Life) -> End {
        self.story.lock().unwrap().processes += 1;
        let name = format!("{}-{who}", self.case().name);
        let mut url = self.url.to_owned();
        let mut relay = None;
        if self.plan.relayed() {
            let server = server(self.url);
            let new = Relay::open(server, Protocol::of(self.url), life.cuts).await;
            let new = new.expect("there is a free port");
            url = url.replacen(server, &format!("127.0.0.1:{}", new.port), 1);
            let mut relays = self.relays.lock().unwrap();
            relays.push((who, new));
            relay = Some(relays.len() - 1);
        }
        let work = Work {
            url,
            case: self.case().clone(),
            who,
            file: self.file.clone(),
            receiver: self.receiver.port,
        };
        let log = fs::File::create(self.tools.folder.join(format!("{name}.log")));
        let mut child = Command::new(&self.tools.program)
            .arg("worker")
            .arg(serde_json::to_string(&work).expect("no odd keys"))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(log.expect("the folder is there"))
            .kill_on_drop(true)
            .spawn()
            .expect("the program is there");
        let process = child.id().expect("it was not waited for");
        self.alive.lock().unwrap().insert(who, process);
        self.note(format!("{who} is process {process}"));

        let mut points = BufReader::new(child.stdout.take().expect("a pipe")).lines();
        let (born, mut faults) = (Instant::now(), life.faults);
        let (mut seen, mut told, mut killed) = (HashMap::<String, u32>::new(), None, false);
        loop {
            let timed = faults.iter().position(|f| matches!(f.when, When::After(_)));
            let due = match timed.map(|i| faults[i].when) {
                Some(When::After(ms)) => born + Duration::from_millis(ms),
                _ => born + Duration::from_secs(3600),
            };
            let what = tokio::select! {
                line = points.next_line() => {
                    // The pipe ends with the process.
                    let Some(line) = line.unwrap_or(None) else { break };
                    if let Some(json) = line.strip_prefix("told ") {
                        told = serde_json::from_str(json).ok();
                        continue;
                    }
                    if line == "commit" {
                        *self.saves.lock().unwrap() = Instant::now();
                    }
                    let turn = seen.entry(line.clone()).or_default();
                    *turn += 1;
                    let now = |when| matches!(when, When::At(point, n, _) if point == line && n == *turn);
                    let Some(i) = faults.iter().position(|fault| now(fault.when)) else { continue };
                    let fault = faults.remove(i);
                    if let When::At(_, _, later) = fault.when {
                        // The runtime cannot wait for less than a millisecond.
                        std::thread::sleep(Duration::from_micros(later));
                    }
                    self.note(format!("{who} is at {line} for the {turn}th time: {:?}", fault.what));
                    fault.what
                }
                () = sleep_until(due) => {
                    let Some(i) = timed else { continue };
                    let what = faults.remove(i).what;
                    self.note(format!("{who} is {:?} old: {what:?}", born.elapsed()));
                    what
                }
            };
            if matches!(what, What::Kill) {
                killed = true;
                faults.clear();
            }
            if !matches!(what, What::End | What::EndAll) || self.case().sends_to_table() {
                self.story.lock().unwrap().interrupted.push(who);
            }
            self.harm(what, who, &mut child, relay).await;
            *self.calm.lock().unwrap() = Instant::now();
        }
        // From now on its number can belong to another process.
        self.alive.lock().unwrap().remove(&who);
        let _ = child.wait().await;
        self.note(format!("{who} is gone: {told:?}"));
        match told {
            Some(told) => End::Told(told),
            None if killed => End::Killed,
            None => End::Gone,
        }
    }

    async fn harm(&self, what: What, who: usize, child: &mut Child, relay: Option<usize>) {
        let count = |change: fn(&mut Story)| change(&mut self.story.lock().unwrap());
        let Some(process) = child.id() else { return };
        let with_relay = |act: &dyn Fn(&Relay)| {
            if let Some(relay) = relay {
                act(&self.relays.lock().unwrap()[relay].1);
            }
        };
        match what {
            What::Kill => {
                count(|story| story.kills += 1);
                let _ = child.start_kill();
            }
            What::Freeze(ms) => {
                count(|story| story.freezes += 1);
                self.tools.signals.send("STOP", process);
                sleep(Duration::from_millis(ms)).await;
                self.tools.signals.send("CONT", process);
                let frozen = &mut self.story.lock().unwrap().frozen;
                *frozen.entry(who).or_default() += Duration::from_millis(ms);
            }
            What::End | What::EndAll => {
                count(|story| story.ends += 1);
                let name = format!("{}-{who}", self.case().name);
                let name = matches!(what, What::End).then_some(&*name);
                if name.is_none() {
                    self.tools.ended_all.fetch_add(1, Relaxed);
                }
                let ended = timeout(Duration::from_secs(5), self.db.end_connections(name)).await;
                if !matches!(ended, Ok(Ok(()))) {
                    self.note(format!("the connections could not be ended: {ended:?}"));
                }
            }
            What::Silence(ms) => {
                count(|story| story.silences += 1);
                with_relay(&|relay| relay.silence(true));
                sleep(Duration::from_millis(ms)).await;
                with_relay(&|relay| relay.silence(false));
            }
            What::Deaf => {
                count(|story| story.silences += 1);
                with_relay(&Relay::deafen);
            }
            What::Mute => {
                count(|story| story.silences += 1);
                with_relay(&Relay::mute);
            }
            What::Away(ms) => {
                count(|story| story.outages += 1);
                with_relay(&|relay| relay.away(true));
                sleep(Duration::from_millis(ms)).await;
                with_relay(&|relay| relay.away(false));
            }
        }
    }

    /// Writes down what everybody is doing, because they should be done by now.
    async fn look(&self) {
        let when = match self.completed.load(Relaxed) {
            true => "although the run is completed",
            false => "and the run is not completed",
        };
        let alive = self.alive.lock().unwrap().clone();
        for process in alive.values() {
            self.tools.signals.send("USR1", *process);
        }
        let look = self.db.look(self.case()).await;
        let mut text = look.unwrap_or_else(|e| format!("the database does not say: {e}"));
        for (who, process) in &alive {
            let sample = Command::new("sample")
                .args([&process.to_string(), "1", "-mayDie"])
                .output();
            let stacks = match sample.await {
                Ok(output) => String::from_utf8_lossy(&output.stdout).into_owned(),
                Err(e) => format!("there is no `sample` here: {e}"),
            };
            let _ = write!(text, "\n\nprocess {who}, number {process}:\n{stacks}");
        }
        let path = self.tools.folder.join(format!("{}.look", self.case().name));
        let _ = fs::write(&path, text);
        let who: Vec<_> = alive.keys().collect();
        let calm = self.calm.lock().unwrap().elapsed();
        self.wrong(format!(
            "{} s after the last harm the processes {who:?} still work, {when}. See the lines with `!` in \
             their logs, and {}",
            calm.as_secs(),
            path.display()
        ));
    }
}

/// The transactions that were left open and can hold up others. If the database does not say whether one has only begun, its process has to
/// have asked for that without an answer that it worked.
fn in_the_way(
    left: impl Iterator<Item = Left>,
    log_of: impl Fn(&str) -> io::Result<String>,
) -> Vec<String> {
    let mut only_begun = HashMap::<String, usize>::new();
    let is_in_the_way = |left: &Left| {
        if !left.may_have_only_begun {
            return true;
        }
        let log = || log_of(&left.by).unwrap_or_default();
        let count = only_begun.entry(left.by.clone());
        let count = count.or_insert_with(|| begun_without_an_answer(&log()));
        let has_more = *count == 0;
        *count = count.saturating_sub(1);
        has_more
    };
    left.filter(is_in_the_way)
        .map(|left| format!("left open: {}: {}", left.by, left.about))
        .collect()
}

/// The part of an address that names the server and its port.
pub fn server(url: &str) -> &str {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let rest = rest.split_once('@').map_or(rest, |(_, rest)| rest);
    rest.split(['/', '?']).next().unwrap_or(rest)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What was asked for last got no answer that it worked. So one transaction of this process can have only begun, and any other one has
    /// more in it.
    #[test]
    fn a_transaction_that_only_its_process_knows_is_looked_up_in_its_log() {
        let log = "71234.000100 17 > begin load[0] as 42\n71234.000200 17 < Ok(())\n71234.000300 18 > commit load[0] as 42\n\
                   71234.000400 19 > begin load[1] as 43\n71234.000500 20 > begin_with_savepoint load[2] as 44\n\
                   71234.000600 20 < Err(Error { kind: Io })\n71234.000700 21 > begin load[3] as 45\n71234.000800 21 < Ok(())\n";
        assert_eq!(begun_without_an_answer(log), 2);
        let left = |by: &str, may_have_only_begun| Left {
            by: by.into(),
            about: "open".into(),
            may_have_only_begun,
        };
        let log_of = |by: &str| match by {
            "c1-0" => Ok(log.to_owned()),
            "c1-1" => Ok(String::new()),
            _ => Err(io::ErrorKind::NotFound.into()),
        };
        let all = [
            left("c1-0", true),
            left("c1-0", false),
            left("c1-0", true),
            left("c1-0", true),
            left("c1-1", true),
        ];
        let found = in_the_way(all.into_iter(), log_of);
        assert_eq!(
            found,
            [
                "left open: c1-0: open",
                "left open: c1-0: open",
                "left open: c1-1: open"
            ]
        );
    }
}
