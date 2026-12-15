//! The document count MongoDB's metadata gives for a collection, and the kinds of name whose metadata must not be read for it.

use futures_util::TryStreamExt;
use mongodb::bson::{Document, doc};

use super::{
    COMMAND_NOT_FOUND, COMMAND_NOT_SUPPORTED, COMMAND_NOT_SUPPORTED_ON_VIEW, MongoSession,
    UNAUTHORIZED, command_code,
};
use crate::error::{Result, codes};

/// What `listCollections` says a name is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CollectionKind {
    Collection,
    View,
    TimeSeries,
    Unknown,
}

impl CollectionKind {
    /// The kind a `listCollections` row names in its `type`; `Unknown` for a type this build does not list.
    pub(crate) fn of_listing(row: &Document) -> Self {
        match row.get_str("type") {
            Ok("collection") => Self::Collection,
            Ok("view") => Self::View,
            Ok("timeseries") => Self::TimeSeries,
            _ => Self::Unknown,
        }
    }
}

/// Why the metadata of a name gives no document count.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Withheld {
    NotGranted,
    IsView,
    IsTimeSeries,
    KindUnknown,
    Unsupported,
}

/// What the metadata of a name says about its document count.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CatalogCount {
    Known(i64),
    Withheld(Withheld),
}

const WITHHOLDING_CODES: [(i32, Withheld); 4] = [
    (UNAUTHORIZED, Withheld::NotGranted),
    (COMMAND_NOT_SUPPORTED_ON_VIEW, Withheld::IsView),
    (COMMAND_NOT_FOUND, Withheld::Unsupported),
    (COMMAND_NOT_SUPPORTED, Withheld::Unsupported),
];

/// The reason a server refusal of `$collStats` by `code` is a withheld count, or `None` when it is a failure.
fn withheld_by(code: i32) -> Option<Withheld> {
    let why = WITHHOLDING_CODES
        .iter()
        .find(|(known, _)| *known == code)
        .map(|(_, why)| *why)?;
    let stopped =
        matches!(why, Withheld::IsView) && seeded!("mongo-collstats-on-a-view-base", true, false);
    (!stopped).then_some(why)
}

/// The `count` a `$collStats` document carries, whichever integer width the server wrote.
fn count_of(stats: &Document) -> Option<i64> {
    stats
        .get_i64("count")
        .ok()
        .or_else(|| stats.get_i32("count").ok().map(i64::from))
}

impl MongoSession {
    /// The document count the metadata of `collection` (a `kind` the listing gave) holds, or why it holds none.
    pub(crate) fn catalog_count(
        &self,
        collection: &str,
        kind: CollectionKind,
    ) -> Result<CatalogCount> {
        match kind {
            CollectionKind::Collection => self.collstats_count(collection),
            CollectionKind::View if seeded!("mongo-collstats-on-a-view-base", true, false) => {
                self.collstats_count(collection)
            }
            CollectionKind::TimeSeries
                if seeded!("mongo-collstats-on-a-timeseries-base", true, false) =>
            {
                self.collstats_count(collection)
            }
            CollectionKind::View => Ok(CatalogCount::Withheld(Withheld::IsView)),
            CollectionKind::TimeSeries => Ok(CatalogCount::Withheld(Withheld::IsTimeSeries)),
            CollectionKind::Unknown => Ok(CatalogCount::Withheld(Withheld::KindUnknown)),
        }
    }

    /// The `$collStats` count of a plain `collection`, a withheld one when the server refuses it by a code that says so.
    fn collstats_count(&self, collection: &str) -> Result<CatalogCount> {
        let coll = self
            .client()
            .database(self.db())
            .collection::<Document>(collection);
        let answered = self.block_on(async move {
            let mut cursor = coll
                .aggregate(vec![doc! { "$collStats": { "count": {} } }])
                .await?;
            let mut parts = Vec::new();
            while let Some(part) = cursor.try_next().await? {
                parts.push(part);
            }
            Ok::<_, mongodb::error::Error>(parts)
        });
        let parts = match answered {
            Ok(parts) => parts,
            Err(e) => {
                return match command_code(&e).and_then(withheld_by) {
                    Some(why) => Ok(CatalogCount::Withheld(why)),
                    None => Err(crate::error::coded_over(
                        codes::SOURCE_QUERY_FAILED,
                        format!(
                            "mongodb: `$collStats` on `{}.{collection}` failed: {}",
                            self.db(),
                            e.kind
                        ),
                        &anyhow::Error::new(e),
                    )),
                };
            }
        };
        let mut total = 0i64;
        for part in &parts {
            let n = count_of(part).ok_or_else(|| {
                crate::error::coded(
                    codes::SOURCE_QUERY_FAILED,
                    format!("the $collStats reply for `{collection}` carries no count"),
                )
            })?;
            total = total.saturating_add(n);
        }
        Ok(CatalogCount::Known(total))
    }
}

#[cfg(test)]
mod tests {
    use super::super::fake_server::{FakeMongo, Stats};
    use super::*;
    use mongodb::bson::doc;

    fn session(fake: &FakeMongo) -> MongoSession {
        MongoSession::connect(&fake.url("shop"), None).expect("connect to the fake server")
    }

    fn counted(fake: &FakeMongo, kind: CollectionKind) -> Result<CatalogCount> {
        session(fake).catalog_count("t", kind)
    }

    /// The kind of a name is the `type` its listing row carries.
    #[test]
    fn a_listing_row_names_its_kind() {
        let kind = |t: &str| CollectionKind::of_listing(&doc! { "name": "t", "type": t });
        assert_eq!(kind("collection"), CollectionKind::Collection);
        assert_eq!(kind("view"), CollectionKind::View);
        assert_eq!(kind("timeseries"), CollectionKind::TimeSeries);
        assert_eq!(kind("next-year"), CollectionKind::Unknown);
        assert_eq!(
            CollectionKind::of_listing(&doc! { "name": "t" }),
            CollectionKind::Unknown
        );
    }

    /// Only a plain collection is asked `$collStats`; a view, a time series and an unknown kind are not asked at all.
    #[test]
    fn only_a_plain_collection_is_asked_for_its_stats() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        fake.shelf.lock().unwrap().stats = Stats::Counts(7);
        assert_eq!(
            counted(&fake, CollectionKind::Collection).unwrap(),
            CatalogCount::Known(7)
        );
        assert_eq!(fake.shelf.lock().unwrap().aggregates, 1);
        for (kind, why) in [
            (CollectionKind::View, Withheld::IsView),
            (CollectionKind::TimeSeries, Withheld::IsTimeSeries),
            (CollectionKind::Unknown, Withheld::KindUnknown),
        ] {
            assert_eq!(
                counted(&fake, kind).unwrap(),
                CatalogCount::Withheld(why),
                "{kind:?}"
            );
        }
        assert_eq!(
            fake.shelf.lock().unwrap().aggregates,
            1,
            "no `$collStats` for a kind whose metadata is no document count"
        );
    }

    /// A refusal of `$collStats` is read by the server's code: the four that say so are a withheld count.
    #[test]
    fn a_refused_collstats_is_read_by_its_code() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        for (code, why) in [
            (13, Withheld::NotGranted),
            (166, Withheld::IsView),
            (59, Withheld::Unsupported),
            (115, Withheld::Unsupported),
        ] {
            fake.shelf.lock().unwrap().stats = Stats::Refused(code);
            assert_eq!(
                counted(&fake, CollectionKind::Collection).unwrap(),
                CatalogCount::Withheld(why),
                "code {code}"
            );
        }
    }

    /// Any other failure of `$collStats` is a coded refusal that carries the server's words and none of the driver's raw reply.
    #[test]
    fn an_unexpected_collstats_failure_is_coded_and_prints_no_raw_reply() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        fake.shelf.lock().unwrap().stats = Stats::Refused(8000);
        let refused =
            counted(&fake, CollectionKind::Collection).expect_err("code 8000 is a failure");
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_SOURCE_QUERY_FAILED")
        );
        let said = format!("{refused:#}");
        assert!(said.contains("`$collStats` on `shop.t` failed"), "{said}");
        assert!(said.contains("refused with 8000"), "{said}");
        assert!(!said.contains("RawDocumentBuf"), "{said}");
    }

    /// A `$collStats` failure keeps the server's typed verdict: a transient code exits 2, a permanent one exits 1, both coded.
    #[test]
    fn a_collstats_failure_keeps_the_retry_class_of_its_server_code() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        for (code, exit) in [(189, 2), (11602, 2), (91, 2), (10107, 2), (8000, 1)] {
            fake.shelf.lock().unwrap().stats = Stats::Refused(code);
            let refused = counted(&fake, CollectionKind::Collection)
                .expect_err("a failure other than a withheld count");
            assert_eq!(
                crate::error::error_code(&refused),
                Some("RIVET_SOURCE_QUERY_FAILED"),
                "code {code}"
            );
            assert_eq!(crate::error::classify_exit(&refused), exit, "code {code}");
            assert!(
                !format!("{refused:#}").contains("RawDocumentBuf"),
                "code {code}"
            );
        }
    }

    /// A `$collStats` reply with no count is a coded failure, never a zero.
    #[test]
    fn a_collstats_reply_without_a_count_is_coded() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        fake.shelf.lock().unwrap().stats = Stats::NoCount;
        let refused = counted(&fake, CollectionKind::Collection).expect_err("no count");
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_SOURCE_QUERY_FAILED")
        );
    }

    /// `require_collection` reports the kind the listing gives.
    #[test]
    fn require_collection_reports_the_kind_the_listing_gives() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        assert_eq!(
            session(&fake).require_collection("t").unwrap(),
            CollectionKind::Collection
        );
        fake.shelf.lock().unwrap().time_series = true;
        assert_eq!(
            session(&fake).require_collection("t").unwrap(),
            CollectionKind::TimeSeries
        );
        fake.shelf.lock().unwrap().view = true;
        assert_eq!(
            session(&fake).require_collection("t").unwrap(),
            CollectionKind::View
        );
        fake.shelf.lock().unwrap().listing_denied = true;
        assert_eq!(
            session(&fake).require_collection("t").unwrap(),
            CollectionKind::Unknown
        );
    }
}
