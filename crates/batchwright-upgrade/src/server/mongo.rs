//! Databases of MongoDB.

use super::{Part, Server, State};
use crate::old::program::REFUSED;
use crate::work::Place;
use batchwright::Result;
use futures_util::TryStreamExt;
use mongodb::bson::{Document, doc};
use mongodb::{Client, Collection, Database};

/// A server of MongoDB.
pub struct Mongodb {
    address: String,
    client: Client,
}

impl Mongodb {
    fn of(&self, place: &Place) -> Database {
        self.client.database(&place.database)
    }

    async fn all(&self, place: &Place, name: &str, filter: Document) -> Result<Vec<Document>> {
        let all: Collection<Document> = self.of(place).collection(name);
        Ok(all.find(filter).await?.try_collect().await?)
    }
}

fn text(document: &Document, name: &str) -> Option<String> {
    document.get_str(name).ok().map(Into::into)
}

impl Server for Mongodb {
    async fn connect(address: &str) -> Result<Self> {
        Ok(Mongodb {
            address: address.into(),
            client: Client::with_uri_str(address).await?,
        })
    }

    async fn make(&self, name: &str) -> Result<Place> {
        let place = Place {
            server: self.address.clone(),
            database: name.into(),
        };
        let database = self.of(&place);
        let made = database.create_collection("written");
        made.validator(doc! { "n": { "$ne": REFUSED } }).await?;
        Ok(place)
    }

    async fn end_all(&self, place: &Place) -> Result<()> {
        let admin = self.client.database("admin");
        let open = [
            doc! { "$currentOp": { "allUsers": true, "idleSessions": true } },
            doc! { "$match": { "appName": &place.database, "transaction": { "$exists": true } } },
            doc! { "$project": { "lsid": 1 } },
        ];
        let open: Vec<_> = admin.aggregate(open).await?.try_collect().await?;
        if !open.is_empty() {
            let end = doc! { "killAllSessionsByPattern": open };
            admin.run_command(end).await?;
        }
        Ok(())
    }

    async fn empty(&self, place: &Place) -> Result<()> {
        let written: Collection<Document> = self.of(place).collection("written");
        written.delete_many(doc! {}).await?;
        Ok(())
    }

    async fn remove(&self, place: &Place) -> Result<()> {
        Ok(self.of(place).drop().await?)
    }

    async fn state(&self, place: &Place) -> Result<State> {
        let mut state = State::default();
        let runs = self.all(place, "batchwright_run", doc! {}).await?;
        let last = runs.iter().max_by_key(|run| run.get_i32("round").ok());
        if let Some(last) = last {
            state.run = Some((last.get_str("state")?.into(), text(last, "value")));
        }
        let run = last.map_or(Ok(0), |last| last.get_i64("_id"))?;
        let all = async |name| self.all(place, name, doc! { "run": run }).await;
        for step in all("batchwright_step").await? {
            let (parts, renamed_to) = (
                step.get_i32("parts").unwrap_or(0),
                text(&step, "renamed_to"),
            );
            let has_failed = text(&step, "failure").is_some();
            let name = step.get_str("step")?.into();
            state.steps.push((name, parts, renamed_to, has_failed));
        }
        for part in all("batchwright_part").await? {
            let count = |name| part.get_i64(name);
            let counts = [
                count("read")?,
                count("written")?,
                count("rejected")?,
                count("in_doubt")?,
            ];
            state.parts.push(Part {
                step: part.get_str("step")?.into(),
                part: part.get_i32("part")?,
                input: part.get_str("input")?.into(),
                position: text(&part, "position"),
                sending: text(&part, "sending"),
                output: text(&part, "output"),
                done: part.get_bool("done")?,
                counts,
            });
        }
        for reject in all("batchwright_reject").await? {
            let text = |name| reject.get_str(name).map(String::from);
            let (step, part) = (text("step")?, reject.get_i32("part")?);
            state
                .rejects
                .push((step, part, text("position")?, text("kind")?));
        }
        for lease in all("batchwright_lease").await? {
            let (step, part) = (lease.get_str("step")?, lease.get_i32("part")?);
            let is_its = |its: &&Part| its.done && its.step == step && its.part == part;
            state.leases += state.parts.iter().filter(is_its).count() as u64;
        }
        for row in self.all(place, "written", doc! {}).await? {
            let (id, n) = (row.get_i64("id")?, row.get_i64("n")?);
            state.written.push((row.get_str("step")?.into(), id, n));
        }
        Ok(state)
    }

    async fn works(&self, place: &Place) -> Result<u64> {
        let works = self.all(place, "batchwright_work", doc! {}).await?;
        Ok(works.len() as u64)
    }
}
