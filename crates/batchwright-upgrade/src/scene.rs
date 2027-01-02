//! One case: starts processes of both versions, hurts them, and starts others until the run is completed.

use crate::check::{Reference, check};
use crate::plan::{Dice, EVENTS, Harm, Life, Plan, What, When};
use crate::server::Server;
use crate::tools::{Home, Tools, is_overloaded};
use crate::work::{By, Call, Manner, Said, Told, Work};
use batchwright::Result;
use futures_util::future::join_all;
use std::collections::BTreeSet;
use std::process::Stdio;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep};

/// How long nothing may happen. The longest lease of a part that lost 4 owners is 16 seconds.
const LIMIT: Duration = Duration::from_secs(60);

/// How many processes a run may need. There are 9 at most to which something happens, and some others that are refused.
const MOST: usize = 60;

/// The parameter of the run.
const DAY: &str = "2027-01-01";

/// What happened in a case.
#[derive(Debug, Default)]
pub struct Story {
    /// All processes, in the order in which they were started.
    pub processes: Vec<Process>,
    /// After what points processes were killed.
    pub killed: Vec<String>,
    /// How many were frozen.
    pub frozen: u32,
    /// How many times all were asked to stop.
    pub stopped: u32,
    /// How often a part had to be freed because it had lost too many owners.
    pub unblocked: u32,
    /// How many starts were refused because of another parameter.
    pub refused: u32,
    /// How many starts failed because the server had too much to do.
    pub overloaded: u32,
    /// How many times the run was given up and begun anew.
    pub anew: u32,
    /// The first process that has worked on the last round of the run.
    pub round_from: usize,
    /// What is not as it should be.
    pub wrong: Vec<String>,
    /// Everything with the time, for a person to read.
    lines: Vec<String>,
}

impl Story {
    /// Everything that has happened, with the time.
    pub fn tell(&self) -> String {
        self.lines.join("\n")
    }
}

/// A process that was started.
#[derive(Debug)]
pub struct Process {
    /// What was to happen to it.
    pub life: Life,
    /// Everything that it has said.
    pub said: Vec<Said>,
    /// Whether it may have lost what it was doing.
    pub is_interrupted: bool,
}

struct Scene<'a, S> {
    tools: &'a Tools<S>,
    plan: &'a Plan,
    home: &'a Home,
    began: Instant,
    /// The next one of the lives in the plan.
    next: AtomicUsize,
    is_completed: AtomicBool,
    /// Whether the new version has brought the tables up to date. Before that it may refuse them (R6).
    is_up_to_date: AtomicBool,
    /// When somebody was heard of last.
    heard: Mutex<Instant>,
    story: Mutex<Story>,
}

/// How a process ended.
enum End {
    Told(Told),
    /// By us.
    Killed,
    /// Nobody knows why.
    Gone,
}

/// Plays a case. If something is wrong, its database stays, and a file with all that has happened.
pub async fn play<S: Server>(
    tools: &Tools<S>,
    reference: &Reference,
    plan: &Plan,
) -> Result<Story> {
    let home = tools.home(plan.made_by).await?;
    let scene = Scene::new(tools, plan, &home);
    let all = async {
        join_all((0..plan.beside).map(|_| scene.keep_going())).await;
        scene.start_again().await;
    };
    // Processes that are left are killed when `all` is dropped.
    let has_ended = tokio::select! {
        () = all => true,
        () = scene.watch() => false,
    };
    if has_ended {
        if scene.operator(By::New) == By::Old {
            // No process with the new version was needed.
            home.call(By::New, Call::Prepare).await?;
            scene.is_up_to_date.store(true, Relaxed);
        }
        scene.look(Some(reference)).await;
        let state = tools.state(&home).await?;
        let wrong = check(reference, &state, &scene.story.lock().unwrap());
        wrong.into_iter().for_each(|wrong| scene.wrong(wrong));
    }
    let mut story = scene.story.into_inner().unwrap();
    let database = home.place.database.clone();
    if story.wrong.is_empty() {
        let by = Dice::new(!plan.seed).version();
        if let Err(e) = tools.leave(home, plan.made_by, by).await {
            story.wrong.push(e.to_string());
        }
    }
    if !story.wrong.is_empty() {
        for number in 0..story.processes.len() {
            let log = std::fs::read_to_string(tools.log(plan.seed, number));
            let log = log.unwrap_or_default();
            story.lines.push(format!("\nthe log of {number}:\n{log}"));
        }
        let path = tools.folder.join(format!("{}.story", plan.seed));
        std::fs::write(&path, story.tell())?;
        let path = path.display();
        let stays = format!("its database is {database}, and what has happened is in {path}");
        story.wrong.push(stays);
        return Ok(story);
    }
    for number in 0..story.processes.len() {
        let _ = std::fs::remove_file(tools.log(plan.seed, number));
    }
    Ok(story)
}

/// A run that nobody disturbs, all with one version.
pub async fn undisturbed<S: Server>(tools: &Tools<S>, by: By) -> Result<Reference> {
    let home = tools.home(by).await?;
    // Nothing of this one is used but its number, for the names of the logs.
    let plan = Plan::new(u64::MAX - by as u64);
    let life = Life {
        by,
        prepares: true,
        is_renamed: true,
        is_alone: true,
        manner: Manner {
            threads: true,
            chunk: 5,
            at_once: 2,
            parts: 2,
            pause: 0,
        },
        pause: 0,
        stranger: None,
        anew: None,
        harm: None,
    };
    let scene = Scene::new(tools, &plan, &home);
    let end = scene.live(life, DAY).await;
    let state = tools.state(&home).await?;
    let look = home.look(by).await?.ok_or("there is no run")?;
    let mut story = scene.story.into_inner().unwrap();
    let Process { said, .. } = story.processes.swap_remove(0);
    let End::Told(Told::Completed { value, .. }) = end else {
        let last = said.last();
        return Err(format!("{by:?} cannot do the job: {last:?}").into());
    };
    let events = said
        .iter()
        .filter(|said| !matches!(said, Said::HeldUp | Said::Told(_)));
    let events = events.count() as u64;
    // A later version may call some functions more or less often.
    if by == By::Old && !(EVENTS * 9 / 10..=EVENTS * 11 / 10).contains(&events) {
        return Err(format!("a run has {events} events by now, and not {EVENTS}").into());
    }
    tools.leave(home, by, by).await?;
    Ok(Reference {
        value,
        state,
        look,
        said,
    })
}

impl<'a, S: Server> Scene<'a, S> {
    fn new(tools: &'a Tools<S>, plan: &'a Plan, home: &'a Home) -> Self {
        Scene {
            tools,
            plan,
            home,
            began: Instant::now(),
            next: AtomicUsize::new(0),
            is_completed: AtomicBool::new(false),
            is_up_to_date: AtomicBool::new(plan.made_by == By::New),
            heard: Mutex::new(Instant::now()),
            story: Mutex::default(),
        }
    }

    fn note(&self, line: String) {
        let at = self.began.elapsed().as_secs_f64();
        let line = format!("{at:8.4} {line}");
        self.story.lock().unwrap().lines.push(line);
    }

    fn wrong(&self, what: String) {
        self.note(what.clone());
        self.story.lock().unwrap().wrong.push(what);
    }

    /// Starts one process after another until the run is completed.
    async fn keep_going(&self) {
        while !self.is_completed.load(Relaxed) {
            let who = self.next.fetch_add(1, Relaxed);
            let life = self.plan.life(who);
            sleep(Duration::from_millis(life.pause)).await;
            if let Some(by) = life.stranger {
                self.stranger(by, who).await;
            }
            if let Some(by) = life.anew {
                self.anew(by, &life, who).await;
            }
            if self.is_completed.load(Relaxed) {
                return;
            }
            match self.live(life.clone(), DAY).await {
                End::Told(Told::Completed { .. }) => self.is_completed.store(true, Relaxed),
                End::Told(Told::Failed { kind, error }) => self.failed(&life, &kind, &error).await,
                End::Killed => {}
                End::Gone => self.wrong("a process ended without a word".into()),
            }
            self.look(None).await;
        }
    }

    /// A start may only fail for a reason.
    async fn failed(&self, life: &Life, kind: &str, error: &str) {
        let is_expected = {
            let story = self.story.lock().unwrap();
            let is_renamed = story.processes.iter().any(|one| one.life.is_renamed);
            match kind {
                "Stopped" => story.stopped > 0,
                "Running" => life.is_alone,
                // The run has begun the step under the new name, which this one does not know (R8).
                "Changed" => !life.is_renamed && is_renamed && error.contains("another version"),
                "GivenUp" => true,
                // 0.1.0 does not begin anew if it stood still in the middle of this, and the database has ended it.
                "Database" => {
                    life.by == By::Old
                        && error.starts_with("cannot prepare the tables")
                        && error.contains("idle-in-transaction timeout")
                }
                _ => false,
            }
        };
        if !is_expected && !self.is_overload(error) {
            let by = life.by;
            self.wrong(format!(
                "a start with the {by:?} version failed: {kind} {error}"
            ));
        }
        if kind == "GivenUp" {
            self.story.lock().unwrap().unblocked += 1;
            let by = self.operator(life.by.other());
            let unblocked = self.home.call(by, Call::Unblock).await;
            unblocked.unwrap_or_else(|e| self.wrong(e.to_string()));
        }
    }

    /// Whether a start failed only because the server has too much to do.
    fn is_overload(&self, error: &str) -> bool {
        let is_overload = is_overloaded(error);
        self.story.lock().unwrap().overloaded += u32::from(is_overload);
        is_overload
    }

    /// Comes back if something is wrong already, or if it takes too long.
    async fn watch(&self) {
        while self.story.lock().unwrap().wrong.is_empty() {
            sleep(Duration::from_millis(100)).await;
            let silent = self.heard.lock().unwrap().elapsed();
            let processes = self.story.lock().unwrap().processes.len();
            if silent > LIMIT || processes > MOST {
                self.wrong(format!(
                    "there is no end after {processes} processes, and the last one has said nothing for {silent:?}"
                ));
            }
        }
    }

    /// Somebody who operates the jobs with this version, if it can work with the tables already.
    fn operator(&self, by: By) -> By {
        match self.is_up_to_date.load(Relaxed) {
            true => by,
            false => By::Old,
        }
    }

    /// Both versions can look at the run at any time. Once it is completed, they see what is there after one that nobody has
    /// disturbed.
    async fn look(&self, reference: Option<&Reference>) {
        let newest = self.operator(By::New);
        for by in BTreeSet::from([By::Old, newest]) {
            match (self.home.look(by).await, reference) {
                (Ok(seen), Some(reference)) => {
                    let mut wrong = reference.compare(by, &seen.unwrap_or_default());
                    if by == By::New {
                        let closer = self.home.look_closer().await;
                        wrong.extend(closer.unwrap_or_else(|e| vec![e.to_string()]));
                    }
                    wrong.into_iter().for_each(|wrong| self.wrong(wrong));
                }
                (Ok(_), None) => {}
                (Err(e), _) => self.wrong(e.to_string()),
            }
        }
    }

    /// A start with another parameter is refused (R3). If nobody has begun the run yet, it would be the first one.
    async fn stranger(&self, by: By, who: usize) {
        if !matches!(self.home.look(By::Old).await, Ok(Some(look)) if look.has_begun) {
            return;
        }
        match self.live(self.plan.visitor(by, who), "another day").await {
            End::Told(Told::Failed { kind, .. }) if kind == "Changed" => {
                self.story.lock().unwrap().refused += 1;
            }
            End::Told(Told::Failed { error, .. }) if self.is_overload(&error) => {}
            End::Told(told) => self.wrong(format!("a stranger told {told:?}")),
            _ => self.wrong("a stranger ended without a word".into()),
        }
    }

    /// Somebody gives the run up, and begins it anew (R5). Nobody works on it meanwhile, or can begin to.
    async fn anew(&self, by: By, life: &Life, who: usize) {
        let by = self.operator(by);
        let is_open =
            matches!(self.home.look(By::Old).await, Ok(Some(look)) if look.state == "open");
        if !is_open {
            return;
        }
        let begun = async {
            self.home.call(by, Call::Abandon).await?;
            match self.live(self.plan.visitor(life.by, who), DAY).await {
                End::Told(Told::Failed { kind, .. }) if kind == "Abandoned" => {}
                End::Told(Told::Failed { error, .. }) if self.is_overload(&error) => {}
                _ => self.wrong("somebody works on a run that was given up".into()),
            }
            self.home.call(by, Call::Again).await?;
            // What the first round has written stays there, and would be in the way of the comparison.
            self.tools.empty(self.home).await
        };
        if let Err(e) = begun.await {
            self.wrong(e.to_string());
        }
        let mut story = self.story.lock().unwrap();
        story.anew += 1;
        story.round_from = story.processes.len();
    }

    /// A start of a completed run does nothing and returns the same (R2).
    async fn start_again(&self) {
        let who = self.next.load(Relaxed);
        let by = Dice::new(self.plan.seed).version();
        match self.live(self.plan.visitor(by, who), DAY).await {
            End::Told(Told::Completed { already: true, .. }) => {}
            End::Told(Told::Failed { error, .. }) if self.is_overload(&error) => {}
            End::Told(told) => self.wrong(format!("a start of the completed run told {told:?}")),
            _ => self.wrong("a start of the completed run ended without a word".into()),
        }
    }

    /// One process, from its start to its end.
    async fn live(&self, life: Life, day: &str) -> End {
        let work = Work {
            place: self.home.place.clone(),
            by: life.by,
            folder: self.tools.folder.clone(),
            day: day.into(),
            prepares: life.prepares,
            is_renamed: life.is_renamed,
            is_alone: life.is_alone,
            manner: life.manner,
        };
        let number = {
            let mut story = self.story.lock().unwrap();
            story.processes.push(Process {
                life: life.clone(),
                said: vec![],
                is_interrupted: false,
            });
            story.processes.len() - 1
        };
        let log = std::fs::File::create(self.tools.log(self.plan.seed, number));
        let mut child = Command::new(&self.tools.program)
            .arg("worker")
            .arg(serde_json::to_string(&work).expect("no odd keys"))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(log.expect("the folder is there"))
            .kill_on_drop(true)
            .spawn()
            .expect("the program is there");
        self.note(format!("{number} is process {:?}: {life:?}", child.id()));

        let mut lines = BufReader::new(child.stdout.take().expect("a pipe")).lines();
        let (mut harm, mut last) = (life.harm, String::from("its start"));
        let (mut count, mut named) = (0, 0);
        let (mut told, mut is_killed) = (None, false);
        loop {
            let is_now = |harm: &Harm| match harm.when {
                When::Start => true,
                When::After(times) => count >= times,
                When::At(_, times) => named >= times,
            };
            if let Some(Harm { when, later, what }) = harm.filter(is_now) {
                harm = None;
                match when {
                    When::Start => sleep(Duration::from_micros(later)).await,
                    // The runtime cannot wait for less than a millisecond.
                    _ => std::thread::sleep(Duration::from_micros(later)),
                }
                is_killed |= what == What::Kill;
                self.note(format!("{number} after `{last}`: {what:?}"));
                self.harm(what, number, &mut child, &last).await;
            }
            // The pipe ends with the process.
            let Some(line) = lines.next_line().await.unwrap_or(None) else {
                break;
            };
            *self.heard.lock().unwrap() = Instant::now();
            self.note(format!("{number} {line}"));
            let Some(said) = Said::read(&line) else {
                self.wrong(format!("process {number} says {line:?}"));
                continue;
            };
            if let Some(When::At(point, _)) = harm.map(|harm| harm.when) {
                named += u64::from(line.starts_with(point));
            }
            if life.by == By::New && said == Said::At("prepared".into()) {
                self.is_up_to_date.store(true, Relaxed);
            }
            match &said {
                Said::Told(its) => told = Some(its.clone()),
                Said::HeldUp => {}
                _ => (count, last) = (count + 1, line),
            }
            let mut story = self.story.lock().unwrap();
            let process = &mut story.processes[number];
            process.is_interrupted |= said == Said::HeldUp;
            process.said.push(said);
        }
        let _ = child.wait().await;
        self.note(format!("{number} is gone"));
        match told {
            Some(told) => End::Told(told),
            None if is_killed => End::Killed,
            None => End::Gone,
        }
    }

    async fn harm(&self, what: What, number: usize, child: &mut Child, last: &str) {
        let Some(process) = child.id() else { return };
        let count = |change: fn(&mut Story)| {
            let mut story = self.story.lock().unwrap();
            change(&mut story);
            story.processes[number].is_interrupted = true;
        };
        match what {
            What::Kill => {
                let _ = child.start_kill();
                count(|_| {});
                self.story.lock().unwrap().killed.push(last.into());
            }
            What::Freeze(ms) => {
                self.tools.signals.send("STOP", process);
                sleep(Duration::from_millis(ms)).await;
                self.tools.signals.send("CONT", process);
                count(|story| story.frozen += 1);
            }
            What::Stop(by) => {
                count(|story| story.stopped += 1);
                // Nobody can stop a run that is not there yet, or not open any more.
                let by = self.operator(by);
                if let Err(e) = self.home.call(by, Call::Stop).await {
                    self.note(e.to_string());
                }
            }
        }
    }
}
