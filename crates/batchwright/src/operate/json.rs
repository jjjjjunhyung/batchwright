//! What an operator sees, for programs. The names of the fields are those of the tables and of [`store`](crate::store). None of them goes
//! away or means something else within 1.x (R40).

use crate::progress::Times;
use crate::store::{Counts, FileInfo, RejectInfo, RunInfo, StartInfo, StepInfo, WorkInfo};
use crate::words::{exactly_at, is_trick};
use serde_json::{Map, Value, json};
use std::fmt::Write;
use std::time::{Duration, SystemTime};

pub(super) type Object = Map<String, Value>;

/// An object in one line. Whatever a terminal could obey in it is written as a number, which means the same.
pub(super) fn line(object: Object) -> String {
    let text = Value::Object(object).to_string();
    let mut line = String::with_capacity(text.len() + 1);
    for c in text.chars() {
        match is_trick(c) {
            false => line.push(c),
            true => {
                for unit in c.encode_utf16(&mut [0; 2]) {
                    let _ = write!(line, "\\u{unit:04x}");
                }
            }
        }
    }
    line.push('\n');
    line
}

/// These fields behind the others.
fn with(mut object: Object, more: Value) -> Object {
    if let Value::Object(more) = more {
        object.extend(more);
    }
    object
}

fn object(fields: Value) -> Object {
    with(Object::new(), fields)
}

fn time(time: Option<SystemTime>) -> Value {
    time.map(exactly_at).into()
}

fn counts(counts: Counts) -> Value {
    let Counts {
        read,
        written,
        rejected,
        in_doubt,
    } = counts;
    json!({ "read": read, "written": written, "rejected": rejected, "in_doubt": in_doubt })
}

/// The number of a run or of a start as a text, because many programs cannot read one that is so large without changing it.
fn number(number: i64) -> Value {
    number.to_string().into()
}

pub(super) fn run(run: &RunInfo) -> Object {
    let its = object(json!({
        "run": number(run.run), "job": run.job, "key": run.key, "round": run.round, "state": run.state,
        "created_at": time(Some(run.created_at)), "ended_at": time(run.ended_at), "unblocked_at": time(run.unblocked_at),
        "at_work": run.at_work, "starts": run.starts,
    }));
    let its = with(its, counts(run.counts));
    let last = run.last_start.as_ref().map(start);
    with(
        its,
        json!({ "left_out": run.left_out, "params": run.params, "value": run.value, "last_start": last }),
    )
}

/// Without its steps.
fn start(start: &StartInfo) -> Object {
    object(json!({
        "start": number(start.start), "host": start.host, "began_at": time(Some(start.began_at)),
        "seen_at": time(Some(start.seen_at)), "ended_at": time(start.ended_at), "is_alive": start.is_alive, "ending": start.ending,
        "failure": start.failure,
    }))
}

/// A run with everything that is known of it.
pub(super) fn whole(its: &RunInfo, steps: &[StepInfo], starts: &[StartInfo]) -> Object {
    let steps: Vec<_> = steps.iter().map(step).collect();
    let history = starts.iter().map(|its| {
        let steps: Vec<_> = its.steps.iter().map(work).collect();
        with(start(its), json!({ "steps": steps }))
    });
    let history: Vec<_> = history.collect();
    with(run(its), json!({ "steps": steps, "history": history }))
}

fn step(step: &StepInfo) -> Object {
    let its = object(json!({
        "step": step.step, "parts": step.parts, "done": step.done, "owned": step.owned, "given_up": step.given_up,
        "failure": step.failure, "created_at": time(Some(step.created_at)), "saved_at": time(step.saved_at),
        "files": step.files.iter().map(file).collect::<Vec<_>>(),
    }));
    with(its, counts(step.counts))
}

fn file(file: &FileInfo) -> Value {
    json!({ "part": file.part, "name": file.name, "bytes": file.bytes, "whole": file.whole })
}

fn work(work: &WorkInfo) -> Object {
    let Times {
        read,
        work: works,
        write,
        save,
        wait,
        chunks,
        tries,
    } = work.times;
    let millis = |time: Duration| u64::try_from(time.as_millis()).unwrap_or(u64::MAX);
    let its = object(json!({
        "step": work.step, "began_at": time(Some(work.began_at)), "seen_at": time(Some(work.seen_at)), "ended_at": time(work.ended_at),
        "ending": work.ending, "failure": work.failure, "parts": work.parts,
    }));
    let times = json!({
        "chunks": chunks, "tries": tries, "read_ms": millis(read), "work_ms": millis(works), "write_ms": millis(write),
        "save_ms": millis(save), "wait_ms": millis(wait),
    });
    with(with(its, counts(work.counts)), times)
}

pub(super) fn reject(reject: &RejectInfo) -> Object {
    object(json!({
        "step": reject.step, "part": reject.part, "position": reject.position, "kind": reject.kind, "reason": reject.reason,
        "item": reject.item, "created_at": time(Some(reject.created_at)),
    }))
}

/// Something that is not well. There is no run if a job has never completed one.
pub(super) fn problem(problem: &str, job: &str, its: Option<&RunInfo>) -> Object {
    let its = its.map_or_else(|| object(json!({ "job": job })), run);
    with(object(json!({ "problem": problem })), Value::Object(its))
}
