//! `mongodb::documents`, whose order the engine writes itself: R35 of docs/rules.md.
//!
//! `BATCHWRIGHT_MONGODB` is the address of a replica set in which the tests make databases of their own.

use batchwright::mongodb::{DocumentKey, Documents, Mongo, MongoTx, documents};
use batchwright::{Cx, Error, ErrorKind, Job, Part, Reader, Result, Source};
use batchwright_testkit::conformance::{new_name, server};
use futures_util::future::join;
use futures_util::{FutureExt, TryStreamExt};
use mongodb::bson::oid::ObjectId;
use mongodb::bson::spec::BinarySubtype;
use mongodb::bson::{Binary, Bson, DateTime, Decimal128, Document, Timestamp, doc};
use mongodb::options::{ClientOptions, Collation, CollationStrength, ServerApi, ServerApiVersion};
use mongodb::{Client, Collection, IndexModel};
use serde::Deserialize;
use serde_json::{Value, json};
use std::cell::Cell;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::time::timeout;

/// A database of its own, in which a test copies documents from one collection to another one.
struct Db {
    address: String,
    name: String,
    client: Client,
    store: Mongo,
    runs: AtomicU64,
}

/// Runs a test in a database of its own. Without a server it is skipped.
fn run(test: impl AsyncFnOnce(&Db)) {
    let Some(address) = server("BATCHWRIGHT_MONGODB") else {
        return;
    };
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    let runtime = runtime.worker_threads(2).enable_all().build().unwrap();
    runtime.block_on(async {
        let client = Client::with_uri_str(&address).await.expect("no server");
        let name = new_name();
        let store = Mongo::with_clients(client.clone(), client.clone(), &name);
        store.prepare().await.unwrap();
        let db = Db {
            address,
            name,
            client,
            store,
            runs: AtomicU64::new(0),
        };
        let own = db.client.database(&db.name);
        own.create_collection("copied").await.unwrap();
        let tested = timeout(Duration::from_secs(100), test(&db));
        let tested = AssertUnwindSafe(tested).catch_unwind().await;
        own.drop().await.unwrap();
        match tested {
            Ok(tested) => tested.expect("it did not come to its end"),
            Err(panic) => resume_unwind(panic),
        }
    });
}

/// A document of which only the number counts.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
struct N {
    n: i64,
}

impl Db {
    fn of<T: Send + Sync>(&self, name: &str) -> Collection<T> {
        self.client.database(&self.name).collection(name)
    }

    /// Makes a collection with these documents, in an order that says nothing.
    async fn put(&self, name: &str, all: impl IntoIterator<Item = Document>) {
        let mut all: Vec<_> = all.into_iter().collect();
        let count = all.len();
        for at in 0..count {
            all.swap(at, (at * 7919 + 13) % count);
        }
        self.of(name).insert_many(all).await.unwrap();
    }

    async fn all(&self, name: &str, filter: Document) -> Vec<Document> {
        let found = self.of::<Document>(name).find(filter).await.unwrap();
        found.try_collect().await.unwrap()
    }

    /// The numbers of all documents, in the order that the server gives them.
    async fn order(&self, name: &str, sort: Document) -> Vec<i64> {
        let found = self.of::<N>(name).find(doc! {}).sort(sort).await.unwrap();
        let found: Vec<N> = found.try_collect().await.unwrap();
        found.into_iter().map(|one| one.n).collect()
    }

    fn new_run(&self) -> String {
        format!("run {}", self.runs.fetch_add(1, Relaxed))
    }

    async fn copied(&self, run: &str) -> Vec<i64> {
        let copied = self.of::<N>("copied");
        let found = copied.find(doc! { "run": run }).sort(doc! { "at": 1 });
        let found: Vec<N> = found.await.unwrap().try_collect().await.unwrap();
        found.into_iter().map(|one| one.n).collect()
    }

    /// One start that copies the numbers, and dies with the chunk of this number if there is one.
    async fn copy<S: Source<Item = N>>(
        &self,
        run: &str,
        source: S,
        chunk: usize,
        dies: Option<u32>,
    ) -> Result<(), Error> {
        let (chunks, copied) = (Cell::new(0), self.of::<Document>("copied"));
        let work = async |cx: Cx<MongoTx>| {
            let write = async |tx: &mut MongoTx, all: &[N]| {
                chunks.set(chunks.get() + 1);
                if Some(chunks.get()) == dies {
                    return Err("it dies".into());
                }
                let there = copied
                    .count_documents(doc! { "run": run })
                    .session(&mut **tx)
                    .await?;
                let rows = (there as i64..).zip(all);
                let rows = rows.map(|(at, one)| doc! { "run": run, "at": at, "n": one.n });
                copied.insert_many(rows).session(&mut **tx).await?;
                Ok(())
            };
            cx.step("copy")
                .read(source)
                .chunks(chunk)
                .write(write)
                .await?;
            Ok(())
        };
        let job = Job::new("copy", run).patience(Duration::from_secs(10));
        job.run(&self.store, work).await.map(drop)
    }

    /// Ends three starts of a run with the same error, and returns it. Nothing but these numbers is copied.
    async fn always_fails(&self, source: Documents<N>, chunk: usize, copied: &[i64]) -> String {
        let run = self.new_run();
        let mut said: Option<String> = None;
        for start in 1..=3 {
            let error = self.copy(&run, source.clone(), chunk, None).await;
            let error = error.expect_err("it is no mistake");
            let text = format!("{error:?}");
            assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
            assert_eq!(*said.get_or_insert(text.clone()), text, "start {start}");
            assert_eq!(self.copied(&run).await, copied, "start {start}: {text}");
        }
        said.unwrap()
    }
}

/// One value of each type that can be a key, which grows with the number.
fn values(n: i64) -> Vec<Bson> {
    let bytes = (n as u32).to_be_bytes();
    let id = [&[0x6a, 0x0f][..], &bytes, &[0; 6]].concat();
    vec![
        Bson::Int32(n as i32),
        Bson::Int64((n - 30) * 4_000_000_000_000_001),
        Bson::Double(n as f64 / 7.0),
        format!("{}${n}", char::from(65 + n as u8)).into(),
        ObjectId::from_bytes(id.try_into().unwrap()).into(),
        DateTime::from_millis((n - 30) * 86_400_001).into(),
        Binary {
            subtype: BinarySubtype::Uuid,
            bytes: [&bytes[..], &[7; 12]].concat(),
        }
        .into(),
        format!("{n}.000000000000000000000000000001")
            .parse::<Decimal128>()
            .unwrap()
            .into(),
        Timestamp {
            time: 1 + n as u32,
            increment: 1,
        }
        .into(),
        // The order of its fields counts.
        doc! { "shop": n / 10, "day": { "of": [n % 10, "x"] } }.into(),
    ]
}

/// Each start dies somewhere, and the next one goes on behind what it has saved.
#[test]
fn r35_every_document_is_read_once_whatever_its_key_is() {
    run(async |db: &Db| {
        let all = (1..=60_i64).map(|n| {
            let mut one = doc! { "_id": n, "n": n, "half": n / 20, "in": { "side": 100 - n }, "is": n % 2 == 0 };
            for (at, value) in values(n).into_iter().enumerate() {
                one.insert(format!("k{at}"), value);
            }
            // Of every type, in every order.
            let all = values(n * 37 % 61);
            one.insert("any", all[n as usize % all.len()].clone());
            one
        });
        db.put("many", all).await;
        let mut keys: Vec<Vec<String>> = vec![vec![], vec!["_id".into()], vec!["in.side".into()]];
        keys.extend((0..values(1).len()).map(|at| vec![format!("k{at}")]));
        for two in [
            ["any", "_id"],
            ["half", "k4"],
            ["is", "k3"],
            ["half", "in.side"],
        ] {
            keys.push(two.map(String::from).to_vec());
        }
        keys.push(vec!["is".into(), "half".into(), "k5".into()]);
        for keys in keys {
            let sort: Document = match keys.is_empty() {
                true => doc! { "_id": 1 },
                false => keys
                    .iter()
                    .map(|key| (key.clone(), Bson::Int32(1)))
                    .collect(),
            };
            let right = db.order("many", sort).await;
            for (page, chunk) in [(1, 20), (7, 10), (59, 9), (60, 11), (1000, 13)] {
                let what = format!("{keys:?}, pages of {page}, chunks of {chunk}");
                let source = || {
                    let all = documents::<N>(db.of("many"), doc! {}).page(page);
                    keys.iter().fold(all, |all, key| all.key(key))
                };
                let run = db.new_run();
                let died = db.copy(&run, source(), chunk, Some(3)).await;
                died.expect_err("it dies");
                let end = db.copy(&run, source(), chunk, None).await;
                end.unwrap_or_else(|e| panic!("{what}: {e:?}"));
                assert_eq!(db.copied(&run).await, right, "{what}");
            }
        }
    });
}

/// An `_id` can have any type, and one collection all of them. `$gt` alone only finds those of the type of the last one.
#[test]
fn r35_the_ids_of_a_collection_can_have_many_types() {
    run(async |db: &Db| {
        let kinds = values(1).len() as i64;
        let ids = (1..=60_i64).map(|n| values(n)[(n % kinds) as usize].clone());
        let ids = ids.chain([Bson::MinKey, Bson::MaxKey, true.into(), false.into()]);
        let ids =
            ids.chain([f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.0, 1e300].map(Bson::from));
        let all = (1..).zip(ids).map(|(n, id)| doc! { "_id": id, "n": n });
        db.put("many", all.collect::<Vec<_>>()).await;
        let right = db.order("many", doc! { "_id": 1 }).await;
        assert_eq!(right.len(), 69);
        for page in [1, 2, 9, 1000] {
            let source = || documents(db.of("many"), doc! {}).page(page);
            let run = db.new_run();
            for dies in [2, 3, 2] {
                let died = db.copy(&run, source(), 7, Some(dies)).await;
                died.expect_err("it dies");
            }
            db.copy(&run, source(), 7, None).await.unwrap();
            assert_eq!(db.copied(&run).await, right, "pages of {page}");
        }
    });
}

/// Next to each other in a page, or on both sides of a border. 8 and 8.0 are the same for MongoDB, whatever their type is.
#[test]
fn r35_two_documents_with_the_same_key_end_every_start() {
    run(async |db: &Db| {
        let all = (1..=20_i64).map(|n| doc! { "_id": n, "n": n, "at": n as i32 });
        db.put(
            "twins",
            all.chain([doc! { "_id": 100, "n": 100_i64, "at": 8.0 }]),
        )
        .await;
        for page in 1..=9 {
            let source = documents(db.of("twins"), doc! {}).key("at").page(page);
            // A page that has both of them is not used at all.
            let pages_before = (8 - 1) / i64::from(page);
            let before: Vec<_> = (1..=pages_before * i64::from(page)).collect();
            let said = db.always_fails(source, 3, &before).await;
            assert!(said.contains("two rows have the same key `at`"), "{said}");
        }
        let source = documents(db.of("twins"), doc! {})
            .key("at")
            .key("_id")
            .page(3);
        let run = db.new_run();
        db.copy(&run, source, 3, None).await.unwrap();
        let right = db.order("twins", doc! { "at": 1, "_id": 1 }).await;
        assert_eq!(db.copied(&run).await, right);
        assert_eq!(right[7..9], [8, 100]);
    });
}

/// The collection takes capital letters for the same as small ones. So does the order, and the server says which keys are the same.
#[test]
fn r35_the_server_says_which_texts_are_the_same() {
    run(async |db: &Db| {
        let own = db.client.database(&db.name);
        let any_case = Collation::builder()
            .locale("en")
            .strength(CollationStrength::Secondary);
        let made = own.create_collection("words").collation(any_case.build());
        made.await.unwrap();
        let words = ["b", "C", "a", "D", "e", "F"];
        db.put(
            "words",
            (0..)
                .zip(words)
                .map(|(n, word)| doc! { "n": n, "word": word }),
        )
        .await;
        for page in 1..=7 {
            let source = || {
                documents::<N>(db.of("words"), doc! {})
                    .key("word")
                    .page(page)
            };
            let run = db.new_run();
            db.copy(&run, source(), 2, Some(2))
                .await
                .expect_err("it dies");
            db.copy(&run, source(), 2, None).await.unwrap();
            assert_eq!(db.copied(&run).await, [2, 0, 1, 3, 4, 5]);
        }
        db.put("words", [doc! { "n": 7_i64, "word": "c" }]).await;
        let source = documents(db.of("words"), doc! {}).key("word").page(2);
        let said = db.always_fails(source, 1, &[2, 0]).await;
        assert!(said.contains("two rows have the same key `word`"), "{said}");
    });
}

/// Nothing comes after nothing, and nobody knows what comes after a list. Both are found before the first document is used.
#[test]
fn r35_a_document_without_a_key_ends_every_start() {
    run(async |db: &Db| {
        let day = |n: i64| DateTime::from_millis(n * 86_400_000);
        let good =
            (1..=20_i64).map(|n| doc! { "_id": n, "n": n, "at": day(n), "of": { "shop": n } });
        db.put("gaps", good).await;
        for (gap, key) in [
            (doc! { "n": 30_i64 }, "at"),
            (doc! { "n": 30_i64, "at": null }, "at"),
            (doc! { "n": 30_i64, "at": [day(7), day(9)] }, "at"),
            (doc! { "n": 30_i64, "at": [] }, "at"),
            (doc! { "n": 30_i64, "at": day(30) }, "of.shop"),
            (doc! { "n": 30_i64, "of": {} }, "of.shop"),
            (doc! { "n": 30_i64, "of": 7 }, "of.shop"),
            (
                doc! { "n": 30_i64, "of": [{ "shop": 5 }, { "shop": 50 }] },
                "of.shop",
            ),
            (doc! { "_id": null, "n": 30_i64, "at": day(30) }, "_id"),
        ] {
            db.put("gaps", [gap.clone()]).await;
            let source = documents(db.of("gaps"), doc! {}).key(key).page(4);
            let said = db.always_fails(source, 3, &[]).await;
            assert!(
                said.contains("a document without a value in its key"),
                "{gap}: {said}"
            );
            assert!(said.contains(&format!("`{key}`")), "{said}");
            // The filter can leave it out.
            let source = documents(db.of("gaps"), doc! { "n": { "$lt": 30 } }).key(key);
            let run = db.new_run();
            db.copy(&run, source, 3, None).await.unwrap();
            assert_eq!(db.copied(&run).await, (1..=20).collect::<Vec<_>>());
            db.of::<Document>("gaps")
                .delete_one(doc! { "n": 30_i64 })
                .await
                .unwrap();
        }
    });
}

/// It gets a list as its key while the first pages are read. A list comes before every date, so no page behind a date has it.
#[test]
fn r35_a_document_that_gets_a_list_meanwhile_is_not_passed_over() {
    run(async |db: &Db| {
        let day = |n: i64| DateTime::from_millis(n * 86_400_000);
        db.put(
            "gaps",
            (1..=20_i64).map(|n| doc! { "_id": n, "n": n, "at": day(n) }),
        )
        .await;
        let source = documents::<N>(db.of("gaps"), doc! {}).key("at").page(4);
        let mut reader = source.open(None).await.unwrap();
        for n in 1..=4 {
            assert_eq!(reader.next().await.unwrap().unwrap().0.unwrap().n, n);
        }
        let list = doc! { "$set": { "at": [day(14), day(15)] } };
        db.of::<Document>("gaps")
            .update_one(doc! { "_id": 14_i64 }, list)
            .await
            .unwrap();
        let error = loop {
            match reader.next().await {
                Ok(next) => assert!(next.is_some(), "it was passed over"),
                Err(error) => break error.to_string(),
            }
        };
        assert!(error.contains("or with a list there (`at`)"), "{error}");
    });
}

/// What the collection is, and where reading goes on, are stored. Both keep their form, and no value of the filter is in them.
#[test]
fn r28_the_filter_and_the_keys_are_remembered() {
    run(async |db: &Db| {
        let filter = doc! { "mail": "kim@example.com", "amount": { "$gt": 7, "$in": [8, 9.5] }, "$or": [{ "a": 1 }, { "b": null }] };
        let source = || documents::<N>(db.of("orders"), filter.clone());
        let said = source().describe().await.unwrap();
        let expected: Value = json!({ "documents": {
            "collection": "orders",
            "filter": { "mail": "?", "amount": { "$gt": "?", "$in": "?" }, "$or": [{ "a": "?" }, { "b": "?" }] },
            "key": ["_id"],
            "bound": "b08cb4185962dcd9",
        } });
        assert_eq!(said, expected);
        // The key is the `_id` unless set, and the size of a page does not count.
        let same = source().key("_id").page(7).describe().await.unwrap();
        assert_eq!(same, expected);
        let other = |name: &str, value: Bson| {
            let mut filter = filter.clone();
            filter.insert(name, value);
            documents::<N>(db.of("orders"), filter)
        };
        let others = [
            source().key("at"),
            source().key("at").key("_id"),
            documents(db.of("others"), filter.clone()),
            other("mail", "lee@example.com".into()),
            other("amount", doc! { "$gt": 7, "$in": [8, 9.6] }.into()),
            other("amount", doc! { "$gt": 7_i64, "$in": [8, 9.5] }.into()),
            other("more", 1.into()),
        ];
        let mut seen = vec![expected.to_string()];
        for other in others {
            let said = other.describe().await.unwrap().to_string();
            assert!(!seen.contains(&said), "{said}");
            for text in [said.clone(), format!("{other:?}")] {
                assert!(!text.contains("example.com"), "{text}");
            }
            seen.push(said);
        }

        db.put(
            "orders",
            (1..=9_i64)
                .map(|n| doc! { "_id": n, "n": n, "half": (n / 2) as i32, "part": n as f64 / 2.0 }),
        )
        .await;
        let source = || {
            documents::<N>(db.of("orders"), doc! {})
                .key("half")
                .key("part")
                .key("_id")
        };
        let mut reader = source().open(None).await.unwrap();
        for _ in 1..=3 {
            reader.next().await.unwrap();
        }
        let (row, at) = reader.next().await.unwrap().unwrap();
        assert_eq!(row.unwrap().n, 4);
        let parts = [
            r#"{"$numberInt":"2"}"#,
            r#"{"$numberDouble":"2.0"}"#,
            r#"{"$numberLong":"4"}"#,
        ];
        assert_eq!(at.values(), parts);
        assert_eq!(json!(at), json!(parts));
        let at: DocumentKey = serde_json::from_value(json!(parts)).unwrap();
        let mut reader = source().open(Some(at)).await.unwrap();
        assert_eq!(reader.next().await.unwrap().unwrap().0.unwrap().n, 5);
    });
}

#[test]
fn r28_a_run_is_not_carried_on_with_another_filter() {
    run(async |db: &Db| {
        db.put(
            "numbers",
            (1..=20_i64).map(|n| doc! { "_id": n, "n": n, "back": 100 - n }),
        )
        .await;
        let over = |n: i64| documents(db.of("numbers"), doc! { "_id": { "$gt": n } }).page(4);
        let run = db.new_run();
        db.copy(&run, over(5), 3, Some(3))
            .await
            .expect_err("it dies");
        for other in [over(6), over(5).key("back")] {
            let error = db.copy(&run, other, 3, None).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
            assert_eq!(db.copied(&run).await, [6, 7, 8, 9, 10, 11]);
        }
        db.copy(&run, over(5).page(5), 3, None).await.unwrap();
        assert_eq!(db.copied(&run).await, (6..=20).collect::<Vec<_>>());
    });
}

/// 7 and 12 have no amount. Each is a bad record by itself, wherever it is in its page.
#[test]
fn r35_a_document_that_does_not_fit_the_type_is_one_bad_record() {
    #[derive(Deserialize)]
    struct Order {
        n: i64,
        #[allow(dead_code)]
        amount: i64,
    }
    run(async |db: &Db| {
        let all = (1..=15_i64).map(|n| match n {
            7 | 12 => doc! { "_id": n, "n": n, "amount": "a lot" },
            _ => doc! { "_id": n, "n": n, "amount": n },
        });
        db.put("orders", all.collect::<Vec<_>>()).await;
        let (run, copied) = (db.new_run(), db.of::<Document>("copied"));
        let job = Job::new("copy", &run).run(&db.store, async |cx: Cx<MongoTx>| {
            let orders = documents::<Order>(db.of("orders"), doc! {}).page(6);
            let orders = cx.step("copy").read(orders).chunks(4).max_rejects(2);
            let write = async |tx: &mut MongoTx, orders: &[Order]| {
                let rows = orders
                    .iter()
                    .map(|one| doc! { "run": &run, "at": one.n, "n": one.n });
                copied.insert_many(rows).session(&mut **tx).await?;
                Ok(())
            };
            Ok(orders.write(write).await?)
        });
        let counts = job.await.unwrap().value;
        assert_eq!((counts.read, counts.rejected), (15, 2));
        let right: Vec<_> = (1..=15).filter(|n| ![7, 12].contains(n)).collect();
        assert_eq!(db.copied(&run).await, right);
        let aside = db.all("batchwright_reject", doc! {}).await;
        let mut places: Vec<_> = aside
            .iter()
            .map(|one| one.get_str("position").unwrap())
            .collect();
        places.sort_unstable();
        let expected = [7, 12].map(|n| format!("[\"{{\\\"$numberLong\\\":\\\"{n}\\\"}}\"]"));
        let mut expected = expected.to_vec();
        expected.sort_unstable();
        assert_eq!(places, expected);
    });
}

/// Other processes write into the collection between any two pages. What is there all the time is read once.
#[test]
fn r35_documents_that_come_and_go_are_no_mistake() {
    run(async |db: &Db| {
        let busy = db.of::<Document>("busy");
        db.put(
            "busy",
            (1..=100_i64).map(|n| doc! { "_id": 2 * n, "n": 2 * n }),
        )
        .await;
        for page in [1, 3, 10] {
            let source = documents::<N>(db.of("busy"), doc! {}).page(page);
            let mut reader = source.open(None).await.unwrap();
            let (mut read, mut turn) = (vec![], 0_i64);
            while let Some((one, _)) = reader.next().await.unwrap() {
                read.push(one.unwrap().n);
                if read.len() % page as usize == 0 {
                    turn += 1;
                    let odd = (turn * 37 % 100) * 2 + 1;
                    let next = read.last().unwrap() | 1;
                    busy.delete_many(doc! { "n": { "$mod": [10, 1] } })
                        .await
                        .unwrap();
                    for n in [odd, next] {
                        let new = doc! { "$set": { "n": n } };
                        busy.update_one(doc! { "_id": n }, new)
                            .upsert(true)
                            .await
                            .unwrap();
                    }
                }
            }
            assert!(read.is_sorted_by(|a, b| a < b), "{read:?}");
            assert_eq!(
                read.iter().filter(|n| **n % 2 == 0).count(),
                100,
                "{read:?}"
            );
            busy.delete_many(doc! { "n": { "$mod": [2, 1] } })
                .await
                .unwrap();
        }
    });
}

/// 20,000 documents in pages of 1,000. Every page goes straight to its first one, by an index for one field or for two.
#[test]
fn r35_every_page_begins_with_a_look_into_the_index() {
    run(async |db: &Db| {
        let all = (1..=20_000_i64).map(|n| doc! { "_id": n, "n": n, "day": n % 20 });
        db.of("large").insert_many(all).await.unwrap();
        let index = IndexModel::builder()
            .keys(doc! { "day": 1, "_id": 1 })
            .build();
        db.of::<Document>("large")
            .create_index(index)
            .await
            .unwrap();
        let own = db.client.database(&db.name);
        for keys in [&["_id"][..], &["day", "_id"]] {
            own.run_command(doc! { "profile": 2 }).await.unwrap();
            let source = documents::<N>(db.of("large"), doc! { "n": { "$gt": 0 } });
            let source = keys.iter().fold(source, |all, key| all.key(*key));
            let mut reader = source.open(None).await.unwrap();
            let mut count = 0;
            while let Some((one, _)) = reader.next().await.unwrap() {
                one.unwrap();
                count += 1;
            }
            assert_eq!(count, 20_000);
            own.run_command(doc! { "profile": 0 }).await.unwrap();
            let pages = db
                .all("system.profile", doc! { "command.aggregate": "large" })
                .await;
            assert_eq!(pages.len(), 20);
            for page in pages {
                let looked_at = |what| {
                    page.get_i32(what)
                        .map_or_else(|_| page.get_i64(what).unwrap(), i64::from)
                };
                let (keys, documents) = (looked_at("keysExamined"), looked_at("docsExamined"));
                assert!(keys <= 1010 && documents <= 2010, "{keys} and {documents}");
            }
            db.of::<Document>("system.profile").drop().await.unwrap();
        }
    });
}

#[test]
fn r30_documents_that_cannot_be_read_are_refused() {
    run(async |db: &Db| {
        db.put("orders", [doc! { "_id": 1, "n": 1_i64 }]).await;
        for (source, kind, what) in [
            (
                documents(db.of("orders"), doc! {}).page(0),
                ErrorKind::Misuse,
                "`page(0)`",
            ),
            (
                documents(db.of("orders"), doc! { "$no": 1 }),
                ErrorKind::Function,
                "$no",
            ),
            (
                documents(db.of("orders"), doc! {}).key("at"),
                ErrorKind::Misuse,
                "(`at`)",
            ),
        ] {
            let end = db.copy(&db.new_run(), source, 3, None).await;
            let error = end.expect_err(what);
            let text = format!("{error:?}");
            assert_eq!(error.kind(), kind, "{text}");
            assert!(
                text.contains(what) && text.contains("step `copy`"),
                "{text}"
            );
        }
        // There is nothing to read, and that is no mistake.
        let run = db.new_run();
        db.copy(&run, documents(db.of("nothing"), doc! {}), 3, None)
            .await
            .unwrap();
        assert!(db.copied(&run).await.is_empty());
    });
}

/// Every part has its own filter, and two processes share them. One of them dies now and then. The server refuses every command that is
/// not in the stable API.
#[test]
fn r35_the_parts_of_a_step_read_documents_beside_each_other() {
    run(async |db: &Db| {
        db.put("orders", (1..=200_i64).map(|n| doc! { "_id": n, "n": n }))
            .await;
        let mut options = ClientOptions::parse(&db.address).await.unwrap();
        let api = ServerApi::builder().version(ServerApiVersion::V1);
        options.server_api = Some(api.strict(true).build());
        let strict = Client::with_options(options).unwrap().database(&db.name);
        let (run, chunks, copied) = (db.new_run(), AtomicU64::new(0), db.of::<Document>("copied"));
        let work = async |cx: Cx<MongoTx>| {
            let parts = cx.step("copy").parts(async || Ok((0..4).collect()));
            let each = async |part: Part<MongoTx>, number: i64| {
                let (from, to) = (50 * number, 50 * number + 50);
                let filter = doc! { "n": { "$gt": from, "$lte": to } };
                let orders = documents::<N>(strict.collection("orders"), filter).page(9);
                // The same chain as for any other source.
                let orders = part
                    .read(orders)
                    .chunks(7)
                    .ahead(20)
                    .compute(2, |one| Ok(one.n));
                let write = async |tx: &mut MongoTx, all: &[i64]| {
                    if chunks.fetch_add(1, Relaxed) % 11 == 10 {
                        return Err("it dies".into());
                    }
                    let rows = all.iter().map(|n| doc! { "run": &run, "at": n, "n": n });
                    copied.insert_many(rows).session(&mut **tx).await?;
                    Ok(())
                };
                let orders = orders.with_position().map(async |(n, _)| Ok(n));
                orders.write(write).await?;
                Ok(())
            };
            Ok(parts.each(3, each).await?)
        };
        for _ in 0..20 {
            let start = || Job::new("copy", &run).run(&db.store, work);
            if let (Ok(_), Ok(_)) = join(start(), start()).await {
                break;
            }
        }
        assert_eq!(db.copied(&run).await, (1..=200).collect::<Vec<_>>());
    });
}
