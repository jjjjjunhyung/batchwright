//! What 0.1.0 has stored as JSON, letter by letter. A run that it has begun goes on with every later version, and its processes can
//! work beside those of a later one (R6). So each of these forms is read, and is written again in the same way.
//!
//! All of them are from the rows that 0.1.0 itself has written, when it did one half of a job for the tests of the crate. What 1.0.0 has
//! added comes at the end.

use ::batchwright;
use batchwright::store::{Counts, Save, StepId, Store, Take};
use batchwright::{
    Csv, Cx, Doubt, ErrorKind, Job, Piece, Reader, Result, Source, csv, files, fixed_width,
    json_array, json_lines, lines, pages,
};
use batchwright_testkit::sim::{Sim, SimTx};
use job::{Around, RUN, files as first_files, job, params};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;

#[path = "../../batchwright/tests/run-0.1.0/job.rs"]
mod job;

/// What 0.1.0 has left in MongoDB. What is JSON there is a text.
const DOCUMENTS: &str = include_str!("../../batchwright/tests/run-0.1.0/mongodb.json");

/// The same in PostgreSQL.
const ROWS: &str = include_str!("../../batchwright/tests/run-0.1.0/postgres.sql");

/// Each place in the tables that has JSON, and the text that is there. A step that is not split has one part.
const FORMS: &[(&str, &str)] = &[
    ("params", r#"{"year":2027,"shop":"the \"new\" one's café"}"#),
    // What a source says about itself: a file by its content or by its time, and pages by the name of their key.
    (
        "load[0] source",
        r#"{"csv":{"bytes":151,"fingerprint":"d04514e18b1e5c95"}}"#,
    ),
    (
        "shapes[0] source",
        r#"{"csv":{"bytes":143,"fingerprint":"abd64dcdfcb76f84"}}"#,
    ),
    (
        "windows[0] source",
        r#"{"csv":{"bytes":35,"fingerprint":"fb105452af8373d7"}}"#,
    ),
    (
        "files[0] source",
        r#"{"csv":{"bytes":151,"fingerprint":"d04514e18b1e5c95"}}"#,
    ),
    (
        "files[1] source",
        r#"{"csv":{"bytes":151,"time":"1790000000.123456789"}}"#,
    ),
    ("files[3] > rows[0] source", r#"{"key":"id"}"#),
    ("files[4] source", r#"{"key":"day, id"}"#),
    ("files[5] source", r#"{"key":"name"}"#),
    ("files[6] source", r#"{"key":"_id"}"#),
    ("offers[0] source", r#"{"key":"id"}"#),
    // Where reading goes on: in a file, and after a key that is a number, a text, two fields, or an id of MongoDB.
    (
        "load[0] position",
        r#"{"line":12,"next":{"byte":151,"line":13,"record":10}}"#,
    ),
    (
        "shapes[0] position",
        r#"{"line":12,"next":{"byte":142,"line":13,"record":7}}"#,
    ),
    (
        "windows[0] position",
        r#"{"line":5,"next":{"byte":36,"line":6,"record":3}}"#,
    ),
    (
        "files[0] position",
        r#"{"line":7,"next":{"byte":92,"line":8,"record":5}}"#,
    ),
    (
        "files[1] position",
        r#"{"line":7,"next":{"byte":92,"line":8,"record":5}}"#,
    ),
    ("files[3] > rows[0] position", "3003"),
    ("files[4] position", r#"["2027-01-01",3]"#),
    ("files[5] position", r#""call 2""#),
    (
        "files[6] position",
        r#"{"$oid":"6a0fb3cf0000000000000003"}"#,
    ),
    ("offers[0] position", "4"),
    // Items on their way out, and those behind the position with which everything was done.
    (
        "files[4] sending",
        r#"{"maybe":[["2027-01-01",4],["2027-01-01",5],["2027-01-01",6]]}"#,
    ),
    (
        "files[5] sending",
        r#"{"maybe":["call 3"],"settled":["call 4","call 5"]}"#,
    ),
    (
        "files[6] sending",
        r#"{"maybe":[{"$oid":"6a0fb3cf0000000000000004"},{"$oid":"6a0fb3cf0000000000000005"},{"$oid":"6a0fb3cf0000000000000006"}]}"#,
    ),
    // What a split gives to each part, and nothing for a step without one.
    ("day[0] input", "null"),
    ("load[0] input", "null"),
    ("loaded[0] input", "null"),
    ("shapes[0] input", "null"),
    ("windows[0] input", "null"),
    ("offers[0] input", "null"),
    ("files[0] input", r#"{"Orders":1000}"#),
    ("files[1] input", r#"{"OrdersByTime":2000}"#),
    ("files[2] input", r#"{"Row":{"id":2900}}"#),
    ("files[3] input", r#"{"Rows":{"first":3001,"last":3007}}"#),
    ("files[3] > last[0] input", "null"),
    ("files[3] > rows[0] input", "null"),
    ("files[4] input", r#""Mails""#),
    ("files[5] input", r#""Calls""#),
    ("files[6] input", r#""Pushes""#),
    ("files[7] input", r#"{"Rows":{"first":4001,"last":4003}}"#),
    // What a step has returned: an object, counts, nothing, and a number.
    ("day[0] output", r#"{"date":"2027-01-01","number":5}"#),
    (
        "loaded[0] output",
        r#"{"read":9,"written":7,"rejected":2,"in_doubt":0}"#,
    ),
    ("files[2] output", "null"),
    ("files[3] > last[0] output", "3007"),
    // The items that were set aside. The first two files have nothing else.
    (
        "shapes[0] work 1",
        r#"{"line":4,"next":{"byte":46,"line":5,"record":2}}"#,
    ),
    (
        "shapes[0] work 2",
        r#"{"line":6,"next":{"byte":61,"line":8,"record":3}}"#,
    ),
    (
        "shapes[0] work 3",
        r#"{"line":9,"next":{"byte":122,"line":10,"record":4}}"#,
    ),
    (
        "shapes[0] read 1",
        r#"{"line":10,"next":{"byte":134,"line":11,"record":5}}"#,
    ),
    (
        "shapes[0] read 2",
        r#"{"line":11,"next":{"byte":136,"line":12,"record":6}}"#,
    ),
    (
        "shapes[0] work 4",
        r#"{"line":12,"next":{"byte":142,"line":13,"record":7}}"#,
    ),
    (
        "windows[0] work 1",
        r#"{"line":1,"next":{"byte":9,"line":1,"record":1}}"#,
    ),
    (
        "windows[0] work 2",
        r#"{"line":3,"next":{"byte":27,"line":4,"record":2}}"#,
    ),
    (
        "windows[0] work 3",
        r#"{"line":5,"next":{"byte":36,"line":6,"record":3}}"#,
    ),
    (
        "load[0] read 1",
        r#"{"line":7,"next":{"byte":92,"line":8,"record":5}}"#,
    ),
    (
        "load[0] work 1",
        r#"{"line":8,"next":{"byte":98,"line":9,"record":6}}"#,
    ),
    (
        "files[0] read 1",
        r#"{"line":7,"next":{"byte":92,"line":8,"record":5}}"#,
    ),
    (
        "files[1] read 1",
        r#"{"line":7,"next":{"byte":92,"line":8,"record":5}}"#,
    ),
    ("files[5] send 1", r#""call 2""#),
    ("offers[0] doubt 1", "5"),
    ("offers[0] doubt 2", "6"),
    ("offers[0] doubt 3", "7"),
    ("offers[0] doubt 4", "8"),
];

/// The text that 0.1.0 has written there.
fn form(place: &str) -> &'static str {
    let mut all = FORMS.iter();
    let form = all.find(|(its, _)| *its == place);
    form.expect("0.1.0 has written nothing there").1
}

/// Where JSON is, and the texts.
#[derive(Default)]
struct Forms(BTreeMap<String, String>);

impl Forms {
    fn add(&mut self, place: String, text: Option<String>) {
        if let Some(text) = text {
            assert_eq!(self.0.insert(place, text), None);
        }
    }

    fn add_reject(&mut self, step: &str, part: i64, kind: &str, position: String) {
        let place = (1..).map(|n| format!("{step}[{part}] {kind} {n}"));
        let place = place.into_iter().find(|place| !self.0.contains_key(place));
        self.add(place.expect("there is another number"), Some(position));
    }

    fn assert_right(self) {
        let own = |(place, text): &(&str, &str)| (place.to_string(), text.to_string());
        let right: BTreeMap<_, _> = FORMS.iter().map(own).collect();
        assert_eq!(
            self.0.keys().collect::<Vec<_>>(),
            right.keys().collect::<Vec<_>>()
        );
        for (place, text) in &self.0 {
            assert_eq!(*text, right[place], "{place}");
        }
    }
}

#[test]
fn r6_these_are_the_forms_that_0_1_0_has_written() {
    let rows: BTreeMap<String, Vec<Value>> = serde_json::from_str(DOCUMENTS).unwrap();
    let text = |row: &Value, name: &str| row[name].as_str().map(String::from);
    let number = |row: &Value| {
        let number = row["part"]["$numberInt"].as_str().unwrap();
        number.parse::<i64>().unwrap()
    };
    let mut forms = Forms::default();
    forms.add("params".into(), text(&rows["batchwright_run"][0], "params"));
    for part in &rows["batchwright_part"] {
        let (step, number) = (text(part, "step").unwrap(), number(part));
        for column in ["input", "source", "position", "sending", "output"] {
            forms.add(format!("{step}[{number}] {column}"), text(part, column));
        }
    }
    for reject in &rows["batchwright_reject"] {
        let [step, kind, position] =
            ["step", "kind", "position"].map(|name| text(reject, name).unwrap());
        forms.add_reject(&step, number(reject), &kind, position);
    }
    forms.assert_right();
    for (place, text) in FORMS {
        // As a dump writes it.
        let text = match text.contains('\\') {
            true => format!("E'{}'", text.replace('\\', r"\\").replace('\'', "''")),
            false => format!("'{text}'"),
        };
        assert!(ROWS.contains(&text), "{place} is not {text}");
    }
}

/// A process with this version that comes as far as the one of 0.1.0.
struct Half {
    folder: PathBuf,
    /// The points to which it has not come.
    left: Mutex<BTreeSet<&'static str>>,
    is_there: Notify,
}

impl Around for Half {
    type Tx = SimTx;

    async fn put(&self, tx: &mut SimTx, row: i64) -> Result<()> {
        tx.insert("rows", row, "").await
    }

    fn send(&self, _: &str, _: Vec<i64>, _: bool) {}

    async fn stop_here(&self, point: &str) {
        let is_last = {
            let mut left = self.left.lock().unwrap();
            assert!(left.remove(point), "{point}");
            left.is_empty()
        };
        if is_last {
            self.is_there.notify_one();
        }
        std::future::pending().await
    }

    fn folder(&self) -> PathBuf {
        self.folder.clone()
    }
}

fn folder(name: &str) -> PathBuf {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    first_files::write(&folder).unwrap();
    folder
}

/// Otherwise a process of 0.1.0 could not go on with what one of this version has begun.
#[tokio::test(start_paused = true)]
async fn r6_this_version_writes_the_forms_of_0_1_0() {
    let sim = Sim::new(1);
    let half = Half {
        folder: folder("forms-half"),
        left: Mutex::new(["1006", "2006", "3004", "mails", "calls", "pushes"].into()),
        is_there: Notify::new(),
    };
    let start = Job::new(RUN.0, RUN.1).params(&params());
    let (process, half) = (sim.process("a"), &half);
    tokio::select! {
        ended = process.job(start, async |cx| job(cx, half).await) => panic!("it has not stopped: {ended:?}"),
        () = half.is_there.notified() => {}
    }
    let mut forms = Forms::default();
    let text = |value: &Value| value.to_string();
    forms.add("params".into(), sim.runs()[0].params.as_ref().map(text));
    for part in sim.parts() {
        let place = |column| format!("{}[{}] {column}", part.step, part.part);
        forms.add(place("input"), Some(text(&part.input)));
        for (column, value) in [
            ("source", &part.source),
            ("position", &part.position),
            ("sending", &part.sending),
            ("output", &part.output),
        ] {
            forms.add(place(column), value.as_ref().map(text));
        }
    }
    for one in sim.rejects() {
        forms.add_reject(&one.step, one.part.into(), one.kind, text(&one.position));
    }
    forms.assert_right();
}

/// Reading goes on after each of these positions, and the ones behind it have the same letters.
async fn goes_on_after_each<S: Source>(source: &S, positions: &[&str]) {
    for (n, position) in positions.iter().enumerate() {
        let after: S::Position = serde_json::from_str(position).unwrap();
        assert_eq!(serde_json::to_string(&after).unwrap(), *position);
        let mut reader = source.open(Some(after)).await.unwrap();
        let mut behind = vec![];
        while let Some((_, position)) = reader.next().await.unwrap() {
            behind.push(serde_json::to_value(position).unwrap().to_string());
        }
        assert_eq!(behind, positions[n + 1..], "after {position}");
    }
}

#[tokio::test]
async fn r26_reading_goes_on_after_a_position_of_0_1_0() {
    let folder = folder("forms-positions");
    type Row = (i64, String);
    let shapes = csv::<Row>(folder.join("shapes.csv"));
    let shapes = shapes.delimiter(b';').comment(b'#').skip_lines(2);
    let rows = ["work 1", "work 2", "work 3", "read 1", "read 2", "work 4"];
    let rows = rows.map(|row| form(&format!("shapes[0] {row}")));
    goes_on_after_each(&shapes, &rows).await;
    let windows = csv::<Row>(folder.join("windows.csv")).header(false);
    let rows = ["work 1", "work 2", "work 3"].map(|row| form(&format!("windows[0] {row}")));
    goes_on_after_each(&windows, &rows).await;
}

/// Items that are their own keys, all on one page.
fn keys<K>(name: &'static str, all: &[K]) -> impl Source<Item = K, Position = K> + use<K>
where
    K: Serialize + DeserializeOwned + PartialEq + Clone + Send + Sync + 'static,
{
    let all = all.to_vec();
    let fetch = move |after: Option<K>| {
        let last = all.iter().position(|key| Some(key) == after.as_ref());
        let page = all[last.map_or(0, |at| at + 1)..].to_vec();
        async move { Ok(page) }
    };
    pages(name, fetch, |key: &K| key.clone())
}

/// What the `ObjectId` of MongoDB looks like as JSON.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Oid {
    #[serde(rename = "$oid")]
    oid: String,
}

fn oid(id: u64) -> Oid {
    let oid = format!("6a0fb3cf{id:016}");
    Oid { oid }
}

#[tokio::test]
async fn r27_reading_goes_on_after_a_key_of_0_1_0() {
    let offers = [1, 2, 3, 4].map(|n| form(&format!("offers[0] doubt {n}")));
    let numbers = [&[form("offers[0] position")][..], &offers].concat();
    goes_on_after_each(&keys("id", &[4, 5, 6, 7, 8]), &numbers).await;
    let texts = [form("files[5] position"), r#""call 3""#];
    let calls = ["call 2".to_string(), "call 3".into()];
    goes_on_after_each(&keys("name", &calls), &texts).await;
    let pairs = [form("files[4] position"), r#"["2027-01-01",4]"#];
    goes_on_after_each(&keys("day, id", &[day(3), day(4)]), &pairs).await;
    let next = r#"{"$oid":"6a0fb3cf0000000000000004"}"#;
    let oids = [form("files[6] position"), next];
    goes_on_after_each(&keys("_id", &[oid(3), oid(4)]), &oids).await;
}

fn day(id: u64) -> (String, u64) {
    ("2027-01-01".into(), id)
}

const LEASE: Duration = Duration::from_secs(30);

/// A run with one step that has these parts, as a process of 0.1.0 has left it. Each of the parts for which there is something to save
/// has an owner that is dead.
async fn left(sim: &Sim, inputs: &[&str], saves: Vec<Save>) {
    let old = sim.process("0.1.0");
    let run = old.open("job", "1", &Value::Null, 7, LEASE, false).await;
    let at = StepId {
        run: run.unwrap().run,
        step: "step".into(),
    };
    let inputs: Vec<Value> = inputs.iter().map(|text| json(text)).collect();
    old.split(&at, 7, &inputs, None, &[], &[]).await.unwrap();
    for (owner, save) in (1..).zip(saves) {
        let taken = old.take(&at, 7, owner, LEASE, &[], &[]).await;
        let Take::Part(claim) = taken.unwrap() else {
            panic!("there is a part for each");
        };
        let tx = old.begin(&claim).await.unwrap();
        old.commit(tx, &claim, &save).await.unwrap();
    }
    old.kill();
}

fn json(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

/// What 0.1.0 has saved for a part of `files` that sends.
fn sending(part: i32) -> Vec<Save> {
    let form = |column| Some(json(form(&format!("files[{part}] {column}"))));
    vec![Save {
        seq: 1,
        source: form("source"),
        position: form("position"),
        sending: form("sending"),
        ..Save::default()
    }]
}

/// What has gone out: the key of each item, and whether it may have been sent before.
type Sent = Vec<(String, bool)>;

/// Goes on with the run, and sends what is left of these items.
async fn sends<K>(sim: &Sim, name: &'static str, all: [K; 8], doubt: Doubt) -> Sent
where
    K: Serialize + DeserializeOwned + PartialEq + Clone + Send + Sync + 'static,
{
    let sent = Mutex::new(vec![]);
    let work = async |cx: Cx<SimTx>| {
        let items = cx.step("step").read(keys(name, &all)).chunks(3);
        let send = async |items: &[K], again: bool| {
            let items = items.iter().map(|key| (json!(key).to_string(), again));
            sent.lock().unwrap().extend(items);
            Ok(())
        };
        Ok(items.send(doubt, send).await?)
    };
    let process = sim.process("b");
    drop(process.job(Job::new("job", "1"), work).await.unwrap());
    sent.into_inner().unwrap()
}

/// What was on its way out is recorded or goes out again, and what is settled does neither.
#[tokio::test(start_paused = true)]
async fn r22_a_note_of_0_1_0_is_read() {
    const ALL: [u64; 8] = [1, 2, 3, 4, 5, 6, 7, 8];
    let in_doubt = |sim: &Sim| {
        let all = sim.rejects().into_iter().filter(|one| one.kind == "doubt");
        all.map(|one| one.position.to_string()).collect::<Vec<_>>()
    };

    let sim = Sim::new(1);
    left(&sim, &["null"], sending(4)).await;
    let sent = sends(&sim, "day, id", ALL.map(day), Doubt::Record).await;
    let text = |id| json!(day(id)).to_string();
    assert_eq!(sent, [7, 8].map(|id| (text(id), false)));
    assert_eq!(in_doubt(&sim), [4, 5, 6].map(text));

    let sim = Sim::new(1);
    left(&sim, &["null"], sending(5)).await;
    let calls = ALL.map(|id| format!("call {id}"));
    let sent = sends(&sim, "name", calls, Doubt::Resend).await;
    let right = [(3, true), (6, false), (7, false), (8, false)];
    let right = right.map(|(id, again)| (format!("\"call {id}\""), again));
    assert_eq!(sent, right);
    assert_eq!(in_doubt(&sim), [""; 0]);

    let sim = Sim::new(1);
    left(&sim, &["null"], sending(6)).await;
    let sent = sends(&sim, "_id", ALL.map(oid), Doubt::Record).await;
    let text = |id| json!(oid(id)).to_string();
    assert_eq!(sent, [7, 8].map(|id| (text(id), false)));
    assert_eq!(in_doubt(&sim), [4, 5, 6].map(text));
}

/// A newer version has noted more about the items of the first part. Nobody here knows what that means, so no start sends any of them,
/// whether it is alone or not, and also if the job goes on without a step that has failed. The second part is done by the first start.
#[tokio::test(start_paused = true)]
async fn r6_a_note_of_a_newer_version_is_left_alone() {
    let sim = Sim::new(1);
    let mut newer = sending(4);
    newer[0].sending.as_mut().unwrap()["later"] = json!(1);
    left(&sim, &["0", "1"], newer).await;
    let sent = Mutex::new(vec![]);
    let work = async |cx: Cx<SimTx>| {
        let parts = cx.step("step").parts(async || Ok(vec![]));
        let each = parts.each(2, async |part, number: i64| {
            let items = part.read(keys("day, id", &[1, 2, 3, 4, 5, 6, 7, 8].map(day)));
            let send = async |items: &[(String, u64)], _| {
                sent.lock().unwrap().push((number, items.len()));
                Ok(())
            };
            items.send(Doubt::Resend, send).await?;
            Ok(())
        });
        if let Err(error) = each.await {
            cx.go_on_without(error).await?;
        }
        Ok(())
    };
    let start = async |name: &str| {
        let ended = sim.process(name).job(Job::new("job", "1"), work).await;
        let error = ended.expect_err("the first part cannot be done");
        assert_eq!(error.kind(), ErrorKind::Tables, "{error:?}");
        assert!(format!("{error:?}").contains("`later`"), "{error:?}");
    };
    start("b").await;
    tokio::join!(start("c"), start("d"));
    assert_eq!(*sent.lock().unwrap(), [(1, 8)]);
    let parts = sim.parts();
    assert_eq!((parts[0].done, parts[1].done), (false, true));
    assert_eq!((parts[0].seq, sim.rejects().len()), (1, 0));
}

/// The input of a part, in the words of the program.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
enum File {
    Orders(i64),
    OrdersByTime(i64),
    Row { id: i64 },
    Rows { first: i64, last: i64 },
    Mails,
    Calls,
    Pushes,
}

#[tokio::test(start_paused = true)]
async fn r10_the_inputs_of_0_1_0_are_read() {
    let sim = Sim::new(1);
    let inputs = [0, 1, 2, 3, 4, 5, 6, 7].map(|part| form(&format!("files[{part}] input")));
    left(&sim, &inputs, vec![]).await;
    let files = Mutex::new(BTreeMap::new());
    let work = async |cx: Cx<SimTx>| {
        let parts = cx.step("step").parts(async || Ok(vec![]));
        let each = parts.each(1, async |part, file: File| {
            files.lock().unwrap().insert(part.number(), file);
            Ok(part.tx(async |_| Ok(())).await?)
        });
        each.await?;
        Ok(())
    };
    let process = sim.process("b");
    drop(process.job(Job::new("job", "1"), work).await.unwrap());
    let files: Vec<_> = files.into_inner().unwrap().into_values().collect();
    let (first, last) = (3001, 3007);
    let right = [
        File::Orders(1000),
        File::OrdersByTime(2000),
        File::Row { id: 2900 },
        File::Rows { first, last },
        File::Mails,
        File::Calls,
        File::Pushes,
        File::Rows {
            first: 4001,
            last: 4003,
        },
    ];
    assert_eq!(files, right);
}

/// Comes to a step that is done, and returns what it has returned.
async fn returned<T: Serialize + DeserializeOwned>(output: &str) -> T {
    let sim = Sim::new(1);
    let save = Save {
        seq: 1,
        output: Some(json(output)),
        done: true,
        ..Save::default()
    };
    left(&sim, &["null"], vec![save]).await;
    let work = async |cx: Cx<SimTx>| {
        let again = async |_again| Err::<T, _>("it is done already".into());
        Ok(cx.step("step").run(again).await?)
    };
    let process = sim.process("b");
    process.job(Job::new("job", "1"), work).await.unwrap().value
}

#[tokio::test(start_paused = true)]
async fn r7_a_result_of_0_1_0_is_read() {
    let day: Value = returned(form("day[0] output")).await;
    assert_eq!(day, json!({ "date": "2027-01-01", "number": 5 }));
    returned::<()>(form("files[2] output")).await;
    assert_eq!(
        returned::<i64>(form("files[3] > last[0] output")).await,
        3007
    );
    let counts: Counts = returned(form("loaded[0] output")).await;
    let four = (
        counts.read,
        counts.written,
        counts.rejected,
        counts.in_doubt,
    );
    assert_eq!(four, (9, 7, 2, 0));
}

// ----- What 1.0.0 has added -----

/// How each of the rows of `orders.csv` is read unless something else is set.
const CSV: &str = r#"{"delimiter":",","quotes":true,"quote":"\"","escape":null,"comment":null,"header":true,"skip_lines":0,"trim":false,"flexible":false,"decode":false,"unpack":false}"#;

/// Checks what a source says about itself, and the position of each of its records.
async fn has_forms<S: Source>(source: &S, what: &str, settings: &str, positions: &[&str]) {
    assert_eq!(source.describe().await.unwrap().to_string(), what);
    assert_eq!(source.settings().to_string(), settings);
    let mut reader = source.open(None).await.unwrap();
    let first = reader.next().await.unwrap().unwrap().1;
    assert_eq!(serde_json::to_string(&first).unwrap(), positions[0]);
    goes_on_after_each(source, positions).await;
}

fn written(name: &str, text: &str) -> PathBuf {
    let path = folder("forms-files").join(name);
    fs::write(&path, text).unwrap();
    path
}

#[tokio::test]
async fn r6_each_format_of_files_keeps_its_forms() {
    type Row = (i64, String);
    let what = |bytes, fingerprint| {
        format!(r#"{{"file":{{"bytes":{bytes},"fingerprint":"{fingerprint}"}}}}"#)
    };

    let path = written("words.txt", "one\ntwo\r\nthree");
    let said = what(14, "bc08574ab6f1c1d6");
    let positions = [
        r#"{"line":1,"next":{"byte":4,"line":2}}"#,
        r#"{"line":2,"next":{"byte":9,"line":3}}"#,
        r#"{"line":3,"next":{"byte":14,"line":4}}"#,
    ];
    let settings = r#"{"format":"lines","skip_lines":0,"decode":false,"unpack":false}"#;
    has_forms(&lines(&path), &said, settings, &positions).await;
    let other = lines(&path).skip_lines(1).decode(|_| Ok(String::new()));
    let settings = r#"{"format":"lines","skip_lines":1,"decode":true,"unpack":false}"#;
    has_forms(&other, &said, settings, &positions[1..]).await;
    let packed = lines(&path).unpack(Ok);
    let settings = r#"{"format":"lines","skip_lines":0,"decode":false,"unpack":true}"#;
    has_forms(&packed, &said, settings, &positions).await;

    let path = written("rows.jsonl", "[1,\"a\"]\n\n[2,\"b\"]\n");
    let positions = [
        r#"{"line":1,"next":{"byte":8,"line":2}}"#,
        r#"{"line":3,"next":{"byte":17,"line":4}}"#,
    ];
    let settings = r#"{"format":"json_lines","skip_lines":0,"decode":false,"unpack":false}"#;
    has_forms(
        &json_lines::<Row>(&path),
        &what(17, "be958f26c1bee5f8"),
        settings,
        &positions,
    )
    .await;

    let path = written("rows.json", "[[1,\"a\"],\n [2,\"b\"] ]");
    let positions = [r#"{"element":0,"next":8}"#, r#"{"element":1,"next":18}"#];
    let settings = r#"{"format":"json_array","decode":false,"unpack":false}"#;
    has_forms(
        &json_array::<Row>(&path),
        &what(20, "a2caae851db8d404"),
        settings,
        &positions,
    )
    .await;

    let path = written("rows.txt", " 1a \n 2 b\n");
    let positions = [
        r#"{"line":1,"next":{"byte":5,"line":2}}"#,
        r#"{"line":2,"next":{"byte":10,"line":3}}"#,
    ];
    let settings = r#"{"format":"fixed_width","columns":[["id",2],["name",2]],"skip_lines":0,"decode":false,"unpack":false}"#;
    let source = fixed_width::<Row>(&path, [("id", 2), ("name", 2)]);
    has_forms(&source, &what(10, "4796678bc56bce00"), settings, &positions).await;
    let changed = SystemTime::UNIX_EPOCH + Duration::from_nanos(1_790_000_000_123_456_789);
    let file = fs::File::options().write(true).open(&path).unwrap();
    file.set_modified(changed).unwrap();
    let by_time = source.by_time().describe().await.unwrap().to_string();
    assert_eq!(
        by_time,
        r#"{"file":{"bytes":10,"time":"1790000000.123456789"}}"#
    );

    let paths = ["1,a\n", "2,b\n3,c\n"].into_iter().zip(["1.csv", "2.csv"]);
    let paths: Vec<_> = paths.map(|(text, name)| written(name, text)).collect();
    let source = files(&paths, |path| csv::<Row>(path).header(false));
    let what = r#"{"files":[{"csv":{"bytes":4,"fingerprint":"116c50f97ff9bc5d"}},{"csv":{"bytes":8,"fingerprint":"03da97357becf7d6"}}]}"#;
    let positions = [
        r#"{"file":0,"at":{"line":1,"next":{"byte":4,"line":2,"record":1}}}"#,
        r#"{"file":1,"at":{"line":1,"next":{"byte":4,"line":2,"record":1}}}"#,
        r#"{"file":1,"at":{"line":2,"next":{"byte":8,"line":3,"record":2}}}"#,
    ];
    let settings = CSV.replace(r#""header":true"#, r#""header":false"#);
    has_forms(&source, what, &settings, &positions).await;
}

/// Each setting of `csv` has a name of its own, and a byte is the letter with that number.
#[test]
fn r6_the_settings_of_csv_keep_their_forms() {
    type Rows = Csv<(i64, String)>;
    type Set = fn(Rows) -> Rows;
    let cases: [(Set, &str); 12] = [
        (|rows| rows, CSV),
        (|rows| rows.delimiter(b'\t'), r#""delimiter":"\t""#),
        (|rows| rows.delimiter(0xff), "\"delimiter\":\"\u{ff}\""),
        (|rows| rows.quotes(false), r#""quotes":false,"quote":null"#),
        (|rows| rows.quote(b'\''), r#""quote":"'""#),
        (|rows| rows.escape(b'\\'), r#""escape":"\\""#),
        (|rows| rows.comment(b'#'), r##""comment":"#""##),
        (|rows| rows.header(false), r#""header":false"#),
        (|rows| rows.skip_lines(3), r#""skip_lines":3"#),
        (|rows| rows.trim(), r#""trim":true"#),
        (|rows| rows.flexible(), r#""flexible":true"#),
        (
            |rows| rows.decode(|_| Ok(String::new())),
            r#""decode":true"#,
        ),
    ];
    for (set, part) in cases {
        let settings = set(csv("orders.csv")).settings().to_string();
        assert!(settings.contains(part), "{settings}");
        assert_eq!(settings.matches(':').count(), CSV.matches(':').count());
    }
    // These two change nothing about the rows.
    let other = csv::<(i64, String)>("orders.csv").by_time();
    assert_eq!(other.settings().to_string(), CSV);
}

/// A piece of a file is the input of its part. So it is stored before anything of it is read, and read by every later start.
#[tokio::test(start_paused = true)]
async fn r6_a_piece_of_a_file_keeps_its_form() {
    let path = written("pieces.csv", "id,name\n1,a\n2,b\n3,c\n");
    let source = csv::<(i64, String)>(&path);
    let what = r#"{"csv":{"bytes":20,"fingerprint":"1449066445e6cbcd"}}"#;
    let cuts = [
        "null",
        r#"{"byte":12,"line":3,"record":2}"#,
        r#"{"byte":16,"line":4,"record":3}"#,
        "null",
    ];
    let piece = |n: usize| {
        let (from, to) = (cuts[n], cuts[n + 1]);
        format!(r#"{{"source":{what},"settings":{CSV},"from":{from},"to":{to}}}"#)
    };
    let sim = Sim::new(1);
    let work = async |cx: Cx<SimTx>| {
        let parts = cx.step("step").parts(async || source.pieces(3).await);
        let each = parts.each(1, async |part, piece: Piece| {
            let rows = part.read(source.piece(&piece));
            Ok(rows.write(async |_, _| Ok(())).await.map(drop)?)
        });
        Ok(each.await.map(drop)?)
    };
    let process = sim.process("a");
    drop(process.job(Job::new("job", "1"), work).await.unwrap());
    let text = |value: &Option<Value>| value.as_ref().map(Value::to_string);
    for (n, part) in sim.parts().iter().enumerate() {
        assert_eq!(part.input.to_string(), piece(n));
        assert_eq!(text(&part.source).as_deref(), Some(what));
        assert_eq!(text(&part.settings).as_deref(), Some(CSV));
        let position = json!({ "line": n + 2, "next": json(&piece(n))["to"] });
        let last = r#"{"line":4,"next":{"byte":20,"line":5,"record":4}}"#;
        let position = if n == 2 {
            last.into()
        } else {
            position.to_string()
        };
        assert_eq!(text(&part.position), Some(position));

        let read: Piece = serde_json::from_str(&piece(n)).unwrap();
        assert_eq!(serde_json::to_string(&read).unwrap(), piece(n));
        let mut reader = source.piece(&read).open(None).await.unwrap();
        let (row, _) = reader.next().await.unwrap().unwrap();
        assert_eq!(row.unwrap().0, n as i64 + 1);
        assert!(reader.next().await.unwrap().is_none());
    }
    // The lines of other formats have no rows to count.
    let path = written("pieces.txt", "one\ntwo\n");
    let pieces = lines(&path).pieces(2).await.unwrap();
    let from = r#""from":{"byte":4,"line":2},"to":null}"#;
    let text = serde_json::to_string(&pieces[1]).unwrap();
    assert!(text.ends_with(from), "{text}");
    // What a later version knows more about a piece can change what belongs to it.
    let more = piece(0).replace("\"to\":", "\"step\":2,\"to\":");
    assert!(serde_json::from_str::<Piece>(&more).is_err());
}
