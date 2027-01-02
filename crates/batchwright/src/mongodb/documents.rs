//! Reads the documents of a collection, in an order that the engine writes itself (R35).

use crate::error::Result;
use crate::source::ordered::{Fetched, Ordered, Query, no_page};
use crate::source::{Fingerprint, Reader, Record, Source};
use mongodb::Collection;
use mongodb::bson::{Bson, Document, doc};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fmt;
use std::marker::PhantomData;

/// Reads the documents of a collection that a filter finds, page after page. The engine writes the order and where each page begins, so
/// neither can be missing or wrong, as it can in a query for [`pages`](crate::pages).
///
/// ```no_run
/// # use batchwright::{Cx, Result};
/// use batchwright::mongodb::{MongoTx, documents};
/// use mongodb::{Collection, bson::doc};
///
/// #[derive(serde::Deserialize)]
/// struct Order { #[serde(rename = "_id")] id: i64, amount: i64 }
///
/// # async fn job(cx: Cx<MongoTx>, collection: Collection<Order>, day: &str) -> Result<()> {
/// let orders = documents(collection, doc! { "day": day });
/// cx.step("copy").read(orders).write(async |tx, orders| Ok(())).await?;
/// # Ok(()) }
/// ```
///
/// # The key
///
/// The documents are sorted by their `_id`, or by the fields that [`key`](Documents::key) names. All types that the values of a key have
/// are found, in the order of MongoDB. Two documents with the same key, one without a value there, or with a list, end every start with
/// an error before one of them is used.
///
/// The key needs an index. With one, each page goes straight to its first document, however many come before it. Without one, MongoDB
/// reads and sorts all that are left, for every page.
///
/// No page would show a document without a value in its key. So for any other key than the `_id`, MongoDB goes through all of them before
/// the first page and after the last one, which takes about a second for every million.
///
/// # The filter
///
/// A run remembers the collection, the fields and operators of the filter, the keys, and a fingerprint of all values. It is not
/// carried on with others (R28). A document that does not fit the type is a record that cannot be read, and is set aside up to the
/// [limit](crate::Reading::max_rejects).
///
/// # Documents that are written meanwhile
///
/// Each page shows the collection as it is at that moment. A document that appears behind the place where the job is by then is passed
/// over, and nobody notices. This also happens with an `ObjectId`: every program makes its own, so a later one can be smaller. So give
/// the filter an upper limit below which nothing can appear any more. It has to be the same in every start, so take it from the
/// parameters or the key of the run, and not from the clock:
///
/// ```no_run
/// # use batchwright::{Cx, Result};
/// # use batchwright::mongodb::{MongoTx, documents};
/// # use mongodb::{Collection, bson::{DateTime, Document, doc}};
/// # async fn job(cx: Cx<MongoTx>, collection: Collection<Document>, begin: DateTime, end: DateTime) -> Result<()> {
/// // Both are made of the key of the run, which is a day. The job begins an hour after its end.
/// let orders = documents(collection, doc! { "at": { "$gte": begin, "$lt": end } });
/// # cx.step("copy").read(orders).write(async |tx, orders| Ok(())).await?;
/// # Ok(()) }
/// ```
#[doc(alias("MongoPagingItemReader", "find", "keyset"))]
pub fn documents<T: Send + Sync>(collection: Collection<T>, filter: Document) -> Documents<T> {
    Documents {
        collection: collection.clone_with_type(),
        filter,
        keys: vec![],
        page: 1000,
        document: PhantomData,
    }
}

/// Made by [`documents`].
#[must_use = "nothing is read until a step gets it with `read`"]
pub struct Documents<T> {
    collection: Collection<Document>,
    filter: Document,
    /// Only the `_id` if there are none.
    keys: Vec<String>,
    page: u32,
    document: PhantomData<fn() -> T>,
}

impl<T> Documents<T> {
    /// The field that the documents are sorted by, instead of the `_id`. It can be inside of another one: `shop.name`.
    ///
    /// If it has the same value in several documents, name another one behind it, and so on: `.key("at").key("_id")`. The index then
    /// needs both, in this order.
    pub fn key(mut self, field: impl Into<String>) -> Self {
        self.keys.push(field.into());
        self
    }

    /// How many documents are fetched at once. 1000 unless set.
    ///
    /// It has nothing to do with the size of a [chunk](crate::Reading::chunks), and can be another one in every start.
    pub fn page(mut self, documents: u32) -> Self {
        self.page = documents;
        self
    }

    fn keys(&self) -> Vec<String> {
        match self.keys.is_empty() {
            true => vec!["_id".into()],
            false => self.keys.clone(),
        }
    }
}

impl<T> Clone for Documents<T> {
    fn clone(&self) -> Self {
        Documents {
            collection: self.collection.clone(),
            filter: self.filter.clone(),
            keys: self.keys.clone(),
            page: self.page,
            document: PhantomData,
        }
    }
}

/// Without the values in the filter, because these can be personal data.
impl<T> fmt::Debug for Documents<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Documents")
            .field("collection", &self.collection.name())
            .field("filter", &without_values(&self.filter).to_string())
            .field("keys", &self.keys())
            .field("page", &self.page)
            .finish_non_exhaustive()
    }
}

impl<T: DeserializeOwned + Send> Source for Documents<T> {
    type Item = T;
    type Position = DocumentKey;
    type Reader = DocumentsReader<T>;
    const EXACT: bool = true;
    const SURE: bool = true;

    async fn describe(&self) -> Result<Value> {
        if self.page == 0 {
            return Err(no_page().into());
        }
        let mut values = Fingerprint::default();
        let filter = with_types(&Bson::Document(self.filter.clone()))?;
        values.add_piece(filter.to_string().as_bytes());
        Ok(json!({ "documents": {
            "collection": self.collection.name(),
            "filter": without_values(&self.filter),
            "key": self.keys(),
            "bound": values.text(),
        } }))
    }

    async fn open(&self, after: Option<DocumentKey>) -> Result<DocumentsReader<T>> {
        let keys = self.keys();
        let find = Find {
            documents: self.collection.clone(),
            filter: self.filter.clone(),
            keys: keys.clone(),
        };
        let after = after.map(|DocumentKey(key)| key);
        Ok(DocumentsReader(Ordered::new(find, &keys, self.page, after)))
    }
}

/// The filter with its fields and operators, and a `?` for each value.
fn without_values(filter: &Document) -> Value {
    let fields = filter.iter();
    let fields = fields.map(|(name, value)| (name.clone(), without_value(value)));
    Value::Object(fields.collect())
}

fn without_value(value: &Bson) -> Value {
    match value {
        Bson::Document(inner) => without_values(inner),
        // As in `$and` and `$or`.
        Bson::Array(all) if all.iter().all(|one| matches!(one, Bson::Document(_))) => {
            all.iter().map(without_value).collect()
        }
        _ => "?".into(),
    }
}

/// Where reading goes on after a document of [`documents`]: the values of its keys as extended JSON, which also has their types.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DocumentKey(Vec<String>);

impl DocumentKey {
    /// The value of each key, in the order in which they were named.
    pub fn values(&self) -> &[String] {
        &self.0
    }
}

/// Extended JSON in its canonical form. By itself the driver writes a number without its type.
fn with_types(value: &Bson) -> serde_json::Result<Value> {
    Ok(match value {
        Bson::Int32(n) => json!({ "$numberInt": n.to_string() }),
        Bson::Int64(n) => json!({ "$numberLong": n.to_string() }),
        Bson::Double(n) => {
            let text = match n.is_infinite() {
                true if *n > 0.0 => "Infinity".into(),
                true => "-Infinity".into(),
                false => format!("{n:?}"),
            };
            json!({ "$numberDouble": text })
        }
        Bson::Array(all) => {
            let all = all.iter().map(with_types);
            Value::Array(all.collect::<Result<_, _>>()?)
        }
        Bson::Document(fields) => {
            let fields = fields.iter();
            let fields = fields.map(|(name, value)| Ok((name.clone(), with_types(value)?)));
            Value::Object(fields.collect::<serde_json::Result<_>>()?)
        }
        other => serde_json::to_value(other)?,
    })
}

/// Reads [`Documents`].
pub struct DocumentsReader<T>(Ordered<Find, T>);

impl<T> fmt::Debug for DocumentsReader<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DocumentsReader").finish_non_exhaustive()
    }
}

impl<T: DeserializeOwned + Send> Reader for DocumentsReader<T> {
    type Item = T;
    type Position = DocumentKey;

    async fn next(&mut self) -> Result<Option<Record<T, DocumentKey>>> {
        let next = self.0.next().await?;
        Ok(next.map(|(document, key)| (document, DocumentKey(key))))
    }
}

/// A document inside of the one that the query makes of it.
#[derive(Deserialize)]
struct Inside<T> {
    document: T,
}

/// The query for a page.
struct Find {
    documents: Collection<Document>,
    filter: Document,
    keys: Vec<String>,
}

impl Find {
    /// What is true of the documents after this key. `$gt` outside of `$expr` only finds values of the same type.
    fn behind(&self, key: &[String]) -> Result<Document> {
        let mut last = vec![];
        for (name, value) in self.keys.iter().zip(key) {
            let value: Bson = serde_json::from_str(value)?;
            last.push((format!("${name}"), doc! { "$literal": value }));
        }
        // The first one is greater, or it is the same and the second one is greater, and so on. Each of these is a place in the index.
        let ways = (0..last.len()).map(|n| {
            let (name, value) = &last[n];
            let before = last[..n].iter();
            let before = before.map(|(name, value)| doc! { "$eq": [name, value.clone()] });
            let mut all: Vec<_> = before.collect();
            all.push(doc! { "$gt": [name, value.clone()] });
            doc! { "$and": all }
        });
        Ok(doc! { "$expr": { "$or": ways.collect::<Vec<_>>() } })
    }
}

impl Find {
    fn pipeline(&self, key: Option<&[String]>, most: u32) -> Result<Vec<Document>> {
        let mut wanted = vec![self.filter.clone()];
        if let Some(key) = key {
            wanted.push(self.behind(key)?);
        }
        let ascending = |name: String| (name, Bson::Int32(1));
        let order: Document = self.keys.iter().cloned().map(ascending).collect();
        let keys = self.keys.iter().enumerate();
        let keys = keys.map(|(n, name)| (format!("k{n}"), Bson::String(format!("${name}"))));
        let keys: Document = keys.collect();
        let by_key: Document = keys.keys().map(|k| ascending(format!("key.{k}"))).collect();
        // Each document gets its key beside it, and that of the one before it, so that the server says which are the same. This is done
        // for one page, and not for the collection.
        let before = doc! { "$shift": { "output": "$key", "by": -1 } };
        Ok(vec![
            doc! { "$match": { "$and": wanted } },
            doc! { "$sort": order },
            doc! { "$limit": i64::from(most) },
            doc! { "$replaceRoot": { "newRoot": { "document": "$$ROOT", "key": keys } } },
            doc! { "$setWindowFields": { "sortBy": by_key.clone(), "output": { "before": before } } },
            doc! { "$sort": by_key },
            doc! { "$project": { "document": 1, "key": 1, "is_same": { "$eq": ["$key", "$before"] } } },
        ])
    }
}

impl<T: DeserializeOwned + Send> Query<T> for Find {
    const GAP: &'static str = "a document without a value in its key, or with a list there";

    async fn after(&mut self, key: Option<&[String]>, most: usize) -> Result<Vec<Fetched<T>>> {
        let most = u32::try_from(most)?;
        let found = self.documents.aggregate(self.pipeline(key, most)?);
        let mut found = found.batch_size(most).with_type::<Inside<T>>().await?;
        let mut all = vec![];
        // These are the same with both versions of `bson` that the driver can be built with.
        while found.advance().await? {
            let row = found.current();
            let (fields, is_same) = (row.get_document("key")?, row.get_bool("is_same")?);
            let key = (0..self.keys.len()).map(|n| match fields.get(format!("k{n}"))? {
                None => Ok(None),
                Some(value) => match Bson::try_from(value)? {
                    Bson::Null | Bson::Undefined | Bson::Array(_) => Ok(None),
                    value => Ok(Some(with_types(&value)?.to_string())),
                },
            });
            let key = key.collect::<Result<_>>()?;
            let item = found.deserialize_current();
            let item = item.map(|inside| inside.document).map_err(Into::into);
            all.push(Fetched { item, key, is_same });
        }
        Ok(all)
    }

    async fn has_gaps(&mut self) -> Result<bool> {
        let mut gaps = vec![];
        // An `_id` is never a list. Nothing and `null` come before all other values, so the first page shows them.
        for name in self.keys.iter().filter(|name| *name != "_id") {
            gaps.push(doc! { name: null });
            // A list on the way to the key makes one of it as well.
            let ends = name.match_indices('.').map(|(at, _)| at);
            for end in ends.chain([name.len()]) {
                gaps.push(doc! { &name[..end]: { "$type": "array" } });
            }
        }
        if gaps.is_empty() {
            return Ok(false);
        }
        let gaps = doc! { "$and": [self.filter.clone(), { "$or": gaps }] };
        let found = self.documents.find_one(gaps).projection(doc! { "_id": 1 });
        Ok(found.await?.is_some())
    }
}
