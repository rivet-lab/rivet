//! Pages by `_id`, and what the server and the views say that decides how they are read.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use futures_util::TryStreamExt as _;
use mongodb::Cursor;
use mongodb::action::Action as _;
use mongodb::bson::{Bson, Document, RawDocumentBuf, doc};
use xxhash_rust::xxh3::Xxh3;

use crate::error::{Result, codes};
use crate::scalar::to_i64;
use crate::source::mongo::broken_text::{Reader, readable};
use crate::source::mongo::document_text::Row;
use crate::source::mongo::errors::Mongo as _;
use crate::source::mongo::{
    DocumentText, Documents, FIRST_BATCH_DOCS, cdc, id_filter, id_to_string, id_types,
    server_limit, stored_id,
};

/// The wire version of MongoDB 7.0.
const WIRE_7_0: i32 = 21;

/// What a server says of itself.
#[derive(Debug, Clone, Copy)]
pub(super) struct Told {
    pub(super) mongos: bool,
    pub(super) before_7: bool,
}

impl Told {
    /// What a server that does not say may be.
    pub(super) const UNTOLD: Self = Self {
        mongos: true,
        before_7: true,
    };

    /// What `hello` tells.
    pub(super) fn of(hello: &Document) -> Self {
        let wire = hello.get_i32("maxWireVersion");
        Self {
            mongos: cdc::is_mongos(hello),
            before_7: wire.map_or(true, |wire| wire < WIRE_7_0),
        }
    }
}

/// What a relation and the views under it are built of.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Built {
    /// A view sets a field, which hides an `_id` built of it from a server before 7.0.
    pub(super) sets: bool,
    /// A view adds the documents of another source.
    pub(super) unites: bool,
    /// Texts are compared by a collation.
    pub(super) collated: bool,
}

impl Built {
    /// What a relation nobody may list can be.
    pub(super) const UNTOLD: Self = Self {
        sets: true,
        unites: true,
        collated: true,
    };

    /// Takes in one listed relation, and gives the names of the ones it reads.
    pub(super) fn take(&mut self, listed: &Document) -> Vec<String> {
        let Ok(options) = listed.get_document("options") else {
            return Vec::new();
        };
        self.collated |= options.contains_key("collation");
        let Ok(under) = options.get_str("viewOn") else {
            return Vec::new();
        };
        let mut reads = vec![under.to_string()];
        if let Some(stages) = options.get("pipeline") {
            self.look_through(stages, &mut reads);
        }
        reads
    }

    /// Looks for the stages that matter in `part` of a pipeline, however deep.
    fn look_through(&mut self, part: &Bson, reads: &mut Vec<String>) {
        for part in part.as_array().into_iter().flatten() {
            self.look_through(part, reads);
        }
        for (name, body) in part.as_document().into_iter().flatten() {
            self.sets |= ["$set", "$addFields"].contains(&name.as_str());
            if name == "$unionWith" {
                self.unites = true;
                let coll = body.as_document().map_or(Some(body), |b| b.get("coll"));
                reads.extend(coll.and_then(Bson::as_str).map(str::to_string));
            }
            self.look_through(body, reads);
        }
    }
}

/// The documents of one `_id` that were handed on before the page was known to end inside it, each by its hash and how many times.
#[derive(Debug, Default)]
pub(super) struct HandedOn(HashMap<u128, usize>);

impl HandedOn {
    /// The hash of a row, cell by cell.
    fn hash(row: &Row) -> u128 {
        let mut hash = Xxh3::new();
        for cell in row.cells() {
            hash.update(&cell.len().to_le_bytes());
            hash.update(cell.as_bytes());
        }
        hash.digest128()
    }

    /// Notes `row` as handed on.
    fn note(&mut self, row: &Row) {
        *self.0.entry(Self::hash(row)).or_default() += 1;
    }

    /// Takes `row` off, and tells whether it was there.
    fn take(&mut self, row: &Row) -> bool {
        let Entry::Occupied(mut one) = self.0.entry(Self::hash(row)) else {
            return false;
        };
        *one.get_mut() -= 1;
        if *one.get() == 0 {
            one.remove();
        }
        true
    }

    /// How many there are.
    fn len(&self) -> usize {
        self.0.values().sum()
    }
}

/// Where a read of whole `_id` groups ended.
#[derive(Debug, Default)]
pub(super) struct End {
    /// The `_id` of the last document read, none where it has none or there was no document.
    pub(super) last: Option<Bson>,
    /// How many documents of it were read.
    pub(super) taken: usize,
    /// The `_id` the next page starts with, where a document of it was seen.
    pub(super) next: Option<Bson>,
    /// Whether a document was read.
    pub(super) any: bool,
    /// Where documents of `last` are left: the ones of it that were handed on already.
    pub(super) inside: Option<HandedOn>,
}

/// How the documents of one collection are read by `_id`.
pub(super) struct Pages<'a> {
    pub(super) coll: mongodb::Collection<RawDocumentBuf>,
    pub(super) name: &'a str,
    pub(super) text: DocumentText,
    pub(super) typed: bool,
    /// The operator the cursor is compared by, and the sort order.
    pub(super) by: (&'static str, i32),
    pub(super) upper: Option<Bson>,
    pub(super) limit_s: u64,
    pub(super) no_cursor_timeout: bool,
}

impl Pages<'_> {
    /// Opens the documents `filter` leaves, the first `limit` by `_id` where there is one.
    async fn open(&self, filter: Document, limit: Option<usize>) -> Result<Cursor<RawDocumentBuf>> {
        let find = self.coll.find(filter);
        let mut find = match limit {
            None => find.batch_size(FIRST_BATCH_DOCS),
            Some(limit) => find.sort(doc! { "_id": self.by.1 }).limit(to_i64(limit)),
        };
        if self.no_cursor_timeout {
            find = find.no_cursor_timeout(true);
        }
        let find = find.optional(server_limit(self.limit_s), |read, t| read.max_time(t));
        find.await.within(self.limit_s)
    }

    /// The next document of `cursor`, as its `_id` and its row.
    async fn next(
        &self,
        cursor: &mut Cursor<RawDocumentBuf>,
    ) -> Result<Option<(Option<Bson>, Row)>> {
        let Some(raw) = cursor.try_next().await.within(self.limit_s)? else {
            return Ok(None);
        };
        let read_row = || Ok((stored_id(&raw)?, self.text.render(&raw)?));
        let (id, document) = readable(&raw, Reader::Collection(self.name), read_row())?;
        let row = Row {
            id: id_to_string(id.as_ref()),
            id_type: self.typed.then(|| id_types::type_alias(id.as_ref())),
            document,
        };
        Ok(Some((id, row)))
    }

    /// Reads every document after `after`, `limit` at most, and gives the last `_id`.
    pub(super) async fn all(
        &self,
        after: Option<&Bson>,
        limit: Option<usize>,
        out: &mut Documents<'_>,
    ) -> Result<Option<Bson>> {
        let filter = id_filter(self.by.0, after, self.upper.as_ref());
        let mut cursor = self.open(filter, limit).await?;
        let mut last = None;
        while let Some((id, row)) = self.next(&mut cursor).await? {
            last = id;
            out.take(row)?;
        }
        Ok(last)
    }

    /// Reads `left` documents after `after` and sees one more, which tells whether the page ends inside an `_id`. The documents of the last `_id` are kept back, one batch at most, so that a page that ends inside them hands none of them on; of a larger group what was handed on is noted. A document without an `_id` is handed on at once: no page can start after it.
    pub(super) async fn groups(
        &self,
        after: Option<&Bson>,
        left: usize,
        out: &mut Documents<'_>,
    ) -> Result<End> {
        let filter = id_filter(self.by.0, after, self.upper.as_ref());
        let limit = left.min(usize::MAX - 1) + 1;
        let mut cursor = self.open(filter, Some(limit)).await?;
        let (mut kept, mut handed) = (Vec::new(), HandedOn::default());
        let (mut end, mut read) = (End::default(), 0usize);
        while let Some((id, row)) = self.next(&mut cursor).await? {
            read += 1;
            let same = id.is_some() && id == end.last;
            if read > left {
                if same {
                    end.inside = Some(handed);
                    return Ok(end);
                }
                end.next = Some(id.unwrap_or(Bson::Null));
                break;
            }
            if !same {
                kept.drain(..).try_for_each(|row| out.take(row))?;
                handed = HandedOn::default();
            } else if kept.len() >= out.most {
                for row in kept.drain(..) {
                    handed.note(&row);
                    out.take(row)?;
                }
            }
            if id.is_some() {
                kept.push(row);
            } else {
                out.take(row)?;
            }
            (end.last, end.any) = (id, true);
        }
        end.taken = kept.len() + handed.len();
        kept.into_iter().try_for_each(|row| out.take(row))?;
        Ok(end)
    }

    /// Reads every document whose `_id` the server holds equal to `id` and hands on the ones `handed` lacks, refused where one of them is another value or one handed on is not among them, and counts them.
    pub(super) async fn group(
        &self,
        id: &Bson,
        mut handed: HandedOn,
        out: &mut Documents<'_>,
    ) -> Result<usize> {
        let mut cursor = self
            .open(doc! { "_id": { "$eq": id.clone() } }, None)
            .await?;
        let mut found = 0;
        while let Some((given, row)) = self.next(&mut cursor).await? {
            if given.as_ref() != Some(id) {
                return Err(split(self.name, id));
            }
            found += 1;
            if !handed.take(&row) {
                out.take(row)?;
            }
        }
        if found > 0 && handed.len() > 0 {
            return Err(changed(self.name, id));
        }
        Ok(found)
    }
}

/// The refusal of a page over `collection` that ends inside the documents of `id`, which two reads gave in two forms.
fn changed(collection: &str, id: &Bson) -> anyhow::Error {
    crate::error::coded(
        codes::SOURCE_KEYSET_KEY_UNORDERED,
        format!(
            "'{collection}' gives many documents with the `_id` {}, a page ends among them, and two \
             reads of them did not give the same ones: they were written meanwhile, or the view \
             computes a value anew for each read. Run again, or remove `page_size`, `resume` and \
             `parallel` to read it with a single cursor.",
            id.clone().into_relaxed_extjson()
        ),
    )
}

/// The refusal of pages over `collection`, which gives other values the server holds equal to `id`.
pub(super) fn split(collection: &str, id: &Bson) -> anyhow::Error {
    crate::error::coded(
        codes::SOURCE_KEYSET_KEY_UNORDERED,
        format!(
            "'{collection}' gives `_id` values that MongoDB holds equal to {} and that differ in \
             type or spelling: a page seeks past all of them, so some would be skipped. Remove \
             `page_size`, `resume` and `parallel` to read it with a single cursor, or give each \
             document of the view an `_id` of its own.",
            id.clone().into_relaxed_extjson()
        ),
    )
}
