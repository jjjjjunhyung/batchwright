//! What a start says at its end.

use crate::step::INSIDE;
use crate::steps::StepReport;
use crate::store::{Counts, Totals};
use crate::words::{counts, how_long, many, plain};
use std::fmt;
use std::time::Duration;

/// How a run ended.
///
/// It is in words as well, for a program that has nothing else to say at its end:
///
/// ```
/// # use batchwright::{Cx, Job, Result, list, memory::{Memory, MemoryTx}};
/// # async fn import(cx: Cx<MemoryTx>) -> Result<()> {
/// #     let orders = cx.step("load").read(list("orders", vec![1, 2, 3])).max_rejects(1);
/// #     let orders = orders.map(async |n| if n == 2 { Err("it is broken".into()) } else { Ok(n) });
/// #     orders.write(async |_, _| Ok(())).await?;
/// #     Ok(())
/// # }
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<()> {
/// # let store = Memory::new();
/// let report = Job::new("import-orders", "2026-12-27").run(&store, import).await?;
/// // run 1 is completed, in 4 ms: 3 read, 2 written, 1 set aside
/// //   load: 3 read, 2 written, 1 set aside, in 3 ms
/// println!("{report}");
/// # let text = report.to_string();
/// # assert!(text.starts_with("run 1 is completed, in ") && text.contains(": 3 read, 2 written, 1 set aside\n  load: 3 read, "), "{text}");
/// # Ok(()) }
/// ```
#[doc(alias("JobExecution", "summary"))]
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
#[must_use = "a run also completes with items that were set aside or are in doubt, so ask whether it `is_clean`"]
pub struct Report<T> {
    /// The number of the run, as it is in the tables.
    pub run: i64,
    /// What the job function returned.
    pub value: T,
    /// Whether the run was completed before this start, which then did nothing.
    pub already_completed: bool,
    /// The steps the program came to. If the run was completed before, the steps of the run without those inside of parts.
    pub steps: Vec<StepReport>,
    /// What was done in the whole run, over all its starts and by all processes: what its steps have read and written, and how many items
    /// were set aside or are in doubt anywhere.
    pub counts: Counts,
    /// How many steps of the run have no result, because the job has gone on [without](crate::Cx::go_on_without) them or somebody has
    /// [taken them out](crate::store::Store::drop_step). Their [`failure`](StepReport::failure) says why, unless another start was in them.
    pub left_out: u64,
    /// How long this start took.
    pub elapsed: Duration,
}

/// With more steps than this nobody reads all of them.
const LINES: usize = 20;

impl<T> Report<T> {
    pub(crate) fn new(run: i64, value: T, steps: Vec<StepReport>, totals: Totals) -> Self {
        let Totals { counts, left_out } = totals;
        Report {
            run,
            value,
            already_completed: false,
            steps,
            counts,
            left_out,
            elapsed: Duration::ZERO,
        }
    }

    /// Whether nothing was left out in the whole run: no item was set aside or is in doubt, and every step has a result. A run is also
    /// completed without that, if the job allows it, and somebody should look at it then. It does not matter which start has left it out.
    ///
    /// ```
    /// # use batchwright::{Cx, Job, Result, memory::{Memory, MemoryTx}};
    /// # async fn import(_: Cx<MemoryTx>) -> Result<()> { Ok(()) }
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<()> {
    /// # let store = Memory::new();
    /// let report = Job::new("import-orders", "2026-12-27").run(&store, import).await?;
    /// if !report.is_clean() {
    ///     eprintln!("{} items were set aside, and {} are in doubt", report.counts.rejected, report.counts.in_doubt);
    /// }
    /// # Ok(()) }
    /// ```
    ///
    /// [`RunInfo::is_clean`](crate::store::RunInfo::is_clean) says the same of a run that somebody looks at later.
    #[doc(alias("completed_with_skips", "is_success"))]
    pub fn is_clean(&self) -> bool {
        let Counts {
            rejected, in_doubt, ..
        } = self.counts;
        (rejected, in_doubt, self.left_out) == (0, 0, 0)
    }

    /// The step with this full name, if the program came to it. A step inside of a part is called `files[3] > load`. One that goes on under
    /// an [older name](crate::Step::formerly) has that.
    ///
    /// ```
    /// # use batchwright::{Cx, Job, Result, list, memory::{Memory, MemoryTx}};
    /// # async fn import(cx: Cx<MemoryTx>) -> Result<()> {
    /// #     cx.step("load").read(list("orders", vec![1, 2, 3])).write(async |_, _| Ok(())).await?;
    /// #     Ok(())
    /// # }
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<()> {
    /// # let store = Memory::new();
    /// let report = Job::new("import-orders", "2026-12-27").run(&store, import).await?;
    /// let load = report.step("load").ok_or("there is no such step")?;
    /// assert_eq!(load.counts.written, 3);
    /// # Ok(()) }
    /// ```
    pub fn step(&self, name: &str) -> Option<&StepReport> {
        self.steps.iter().find(|step| step.name == name)
    }
}

/// How the run ended, and a line for each step at the top and for each one without a result, 20 at most. What the job has returned is not in
/// it. The words can be others in the next version.
impl<T> fmt::Display for Report<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "run {} ", self.run)?;
        match self.already_completed {
            true => write!(f, "was completed before")?,
            false => write!(f, "is completed, in {}", how_long(self.elapsed))?,
        }
        let mut all = vec![counts(self.counts)];
        if self.left_out > 0 {
            all.push(many(self.left_out, "step") + " without a result");
        }
        all.retain(|text| !text.is_empty());
        if !all.is_empty() {
            write!(f, ": {}", all.join(", "))?;
        }
        let is_shown = |step: &&StepReport| !step.name.contains(INSIDE) || step.failure.is_some();
        let mut steps = self.steps.iter().filter(is_shown);
        for step in steps.by_ref().take(LINES) {
            write!(f, "\n  {}: {}", plain(&step.name), self.in_words(step))?;
        }
        match steps.count() {
            0 => Ok(()),
            more => write!(f, "\n  and {more} more"),
        }
    }
}

impl<T> Report<T> {
    fn in_words(&self, step: &StepReport) -> String {
        let became = match &step.failure {
            Some(failure) => format!("without a result: {}", plain(failure)),
            // The first line says it of all of them.
            None if self.already_completed => String::new(),
            None if step.already_done => "done before".into(),
            None => format!("in {}", how_long(step.elapsed)),
        };
        let mut all = vec![counts(step.counts), became];
        all.retain(|text| !text.is_empty());
        match all.is_empty() {
            true => "done".into(),
            false => all.join(", "),
        }
    }
}
