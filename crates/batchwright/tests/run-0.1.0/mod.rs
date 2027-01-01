//! A run of which version 0.1.0 has done one half, and what comes of it with this one.

mod job;

use ::batchwright;
use batchwright::store::{Counts, RunQuery, Store};
use batchwright::{ErrorKind, Job, Result};
use batchwright_testkit::conformance::{Database, Tx};
use job::{Around, Day, Outcome, RUN, files, job, params};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// What the other half needs.
struct Here<'a, D> {
    db: &'a D,
    folder: PathBuf,
    sent: Mutex<Vec<(String, Vec<i64>, bool)>>,
}

impl<D: Database> Around for Here<'_, D> {
    type Tx = Tx<D>;

    async fn put(&self, tx: &mut Tx<D>, row: i64) -> Result<()> {
        self.db.put(tx, row).await
    }

    fn send(&self, step: &str, ids: Vec<i64>, again: bool) {
        if !ids.is_empty() {
            self.sent.lock().unwrap().push((step.into(), ids, again));
        }
    }

    async fn stop_here(&self, _: &str) {}

    fn folder(&self) -> PathBuf {
        self.folder.clone()
    }
}

fn four(counts: Counts) -> [u64; 4] {
    [
        counts.read,
        counts.written,
        counts.rejected,
        counts.in_doubt,
    ]
}

/// The database has the first half of the run, and its tables are up to date. `name` is for a folder that nobody else has.
pub async fn is_carried_on<D: Database>(db: &D, name: &str) {
    let store = db.process().await;
    let runs = store.runs(&RunQuery::new()).await.expect("no answer");
    let [run] = &runs[..] else {
        panic!("one run, and not {runs:?}");
    };
    assert_eq!((&*run.job, &*run.key, &*run.state), (RUN.0, RUN.1, "open"));
    let last = run.last_start.as_ref().expect("somebody has begun it");
    assert_eq!((last.is_alive, &last.ending), (false, &None));
    let steps = store.steps(run.run).await.expect("no answer");
    let steps: Vec<_> = steps
        .iter()
        .map(|step| (&*step.step, step.done, step.parts, four(step.counts)))
        .collect();
    let half = [
        ("day", 1, 1, [0; 4]),
        ("load", 1, 1, [9, 7, 2, 0]),
        ("loaded", 1, 1, [0; 4]),
        ("shapes", 1, 1, [6, 0, 6, 0]),
        ("windows", 1, 1, [3, 0, 3, 0]),
        ("offers", 1, 1, [4, 4, 0, 4]),
        ("files", 1, 8, [18, 15, 3, 0]),
        ("files[3] > last", 1, 1, [0; 4]),
        ("files[3] > rows", 0, 1, [3, 3, 0, 0]),
    ];
    assert_eq!(steps, half);

    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    files::write(&folder).expect("no files");
    let here = Here {
        db,
        folder,
        sent: Mutex::default(),
    };
    let (name, key) = RUN;
    let other = Job::new(name, key).params(&"others");
    let refused = other.run(&store, async |cx| job(cx, &here).await).await;
    let refused = refused.expect_err("the parameters are others");
    assert_eq!(refused.kind(), ErrorKind::Changed, "{refused:?}");

    for already in [false, true] {
        let start = Job::new(name, key).params(&params());
        let done = start.run(&store, async |cx| job(cx, &here).await).await;
        let report = done.expect("the run is not carried on");
        assert_eq!(report.already_completed, already);
        let Outcome {
            day,
            load,
            shapes,
            files,
        } = report.value;
        let date = "2027-01-01".into();
        assert_eq!(day, Day { date, number: 5 });
        assert_eq!(four(load), [9, 7, 2, 0]);
        assert_eq!(four(shapes), [6, 0, 6, 0]);
        assert_eq!(four(files), [52, 41, 5, 6]);
    }

    let orders = |add: i64| [1, 2, 3, 6, 7, 8, 9].map(|id| add + id);
    let mut rows = [orders(0), orders(1000), orders(2000)].concat();
    rows.extend((2900..=2900).chain(3001..=3007).chain(4001..=4003));
    rows.push(9000);
    assert_eq!(db.rows().await, rows);

    let mut sent = here.sent.into_inner().expect("nobody has it");
    sent.sort();
    let of = |step: &str, ids: &[i64], again| (step.to_owned(), ids.to_vec(), again);
    let right = [
        of("calls", &[3], true),
        of("calls", &[6, 7, 8], false),
        of("mails", &[7, 8], false),
        of("pushes", &[7, 8], false),
    ];
    assert_eq!(sent, right);

    let all = store.rejects(run.run, 0, 100).await.expect("no answer");
    // All rows of these two were set aside before. Where they are is the matter of other tests.
    let is_done = |step: &str| ["shapes", "windows"].contains(&step);
    let mut rejects: Vec<_> = all
        .into_iter()
        .filter(|one| !is_done(&one.step))
        .map(|one| (one.step, one.part, one.kind, one.position.to_string()))
        .collect();
    rejects.sort();
    let fourth = json!({ "line": 7, "next": { "byte": 92, "line": 8, "record": 5 } });
    let fifth = json!({ "line": 8, "next": { "byte": 98, "line": 9, "record": 6 } });
    let mail = |id: i64| json!(["2027-01-01", id]);
    let push = |id: i64| json!({ "$oid": format!("6a0fb3cf{id:016}") });
    let of = |step: &str, part, kind: &str, position: Value| {
        (step.to_owned(), part, kind.to_owned(), position.to_string())
    };
    let mut right = vec![
        of("files", 0, "read", fourth.clone()),
        of("files", 0, "work", fifth.clone()),
        of("files", 1, "read", fourth.clone()),
        of("files", 1, "work", fifth.clone()),
        of("files", 5, "send", "call 2".into()),
        of("load", 0, "read", fourth),
        of("load", 0, "work", fifth),
    ];
    right.extend((4..=6).map(|id| of("files", 4, "doubt", mail(id))));
    right.extend((4..=6).map(|id| of("files", 6, "doubt", push(id))));
    right.extend((5..=8).map(|id| of("offers", 0, "doubt", id.into())));
    right.sort();
    assert_eq!(rejects, right);
}
