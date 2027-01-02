//! Uploads sent in pieces: one that leaves nothing in the store unless it is closed, and the removal of those a dead run left.

use http::{Method, Request};
use opendal::raw::percent_encode_path;
use opendal::{Buffer, HttpTransporter, blocking};
use serde::Deserialize;

use crate::destination::{cloud, gcs};
use crate::error::retry::{is_transient_status, wait_before};
use crate::error::{Result, codes};
use anyhow::OrCode as _;

/// Bytes held back until they are handed to the store's writer.
const HELD_BYTES: usize = 262_144;

/// An object sent in pieces; dropped before [`Upload::close`] it is aborted, so the store keeps none of them.
pub(crate) struct Upload {
    writer: blocking::Writer,
    held: Vec<u8>,
    closed: bool,
}

impl Upload {
    /// The upload that goes through `writer`.
    pub(crate) fn new(writer: blocking::Writer) -> Self {
        Self {
            writer,
            held: Vec::new(),
            closed: false,
        }
    }

    /// Hand the store's writer what is held.
    fn send(&mut self) -> opendal::Result<()> {
        if self.held.is_empty() {
            return Ok(());
        }
        self.writer.write(std::mem::take(&mut self.held))
    }

    /// Send the rest and put the object under its name.
    pub(crate) fn close(&mut self) -> opendal::Result<()> {
        self.send()?;
        self.writer.close()?;
        self.closed = true;
        Ok(())
    }
}

impl std::io::Write for Upload {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.held.extend_from_slice(bytes);
        if self.held.len() >= HELD_BYTES {
            self.send()?;
        }
        Ok(bytes.len())
    }

    /// Keeps what is held: a store takes no piece that small.
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Drop for Upload {
    /// Take back the pieces of an object that was not closed.
    fn drop(&mut self) {
        if self.closed || seeded!("failed-upload-left-open", true, false) {
            return;
        }
        if let Err(e) = self.writer.abort() {
            log::warn!(target: "rivet::destination::cloud", "an upload that failed could not be aborted, so its pieces stay in the bucket until a lifecycle rule removes them: {e}");
        }
    }
}

/// The unfinished uploads of one bucket, asked over the XML API that S3 and GCS share.
pub(crate) struct Uploads {
    /// The bucket's URL, without a slash at its end.
    bucket: String,
    http: HttpTransporter,
    /// What the identity must be allowed to do, in the store's words.
    rights: &'static str,
}

/// One page of a listing of unfinished uploads.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Page {
    is_truncated: bool,
    next_key_marker: String,
    next_upload_id_marker: String,
    upload: Vec<Unfinished>,
}

/// An upload that was begun and neither completed nor aborted.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Unfinished {
    key: String,
    upload_id: String,
}

/// The code a store's XML error names.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Refusal {
    code: String,
}

impl Uploads {
    /// The uploads of the bucket at the URL `bucket`, asked through `http`, which signs.
    pub(crate) fn new(bucket: String, http: HttpTransporter, rights: &'static str) -> Self {
        Self {
            bucket,
            http,
            rights,
        }
    }

    /// The status and the body `method` of `url` is answered with; a passing failure is asked again.
    fn ask(&self, method: &Method, url: &str) -> Result<(u16, Buffer)> {
        let runtime = cloud::io_runtime()?;
        let mut attempt = 0;
        loop {
            let request = Request::builder()
                .method(method.clone())
                .uri(url)
                .body(Buffer::new())
                .or_code(&codes::DEST_REQUEST_FAILED)?;
            let answer = runtime.block_on(self.http.send(request));
            let passing = match &answer {
                Ok(said) => is_transient_status(said.status().as_u16()),
                Err(e) => e.is_temporary(),
            };
            if !passing || attempt >= gcs::LOAD_STORE_RETRIES {
                let (head, body) = answer.or_code(&codes::DEST_REQUEST_FAILED)?.into_parts();
                return Ok((head.status.as_u16(), body));
            }
            attempt += 1;
            wait_before(u32::try_from(attempt).unwrap_or(u32::MAX));
        }
    }

    /// The store's refusal of `what` as an error that names the rights it takes.
    fn refused(&self, what: &str, status: u16, body: &Buffer) -> anyhow::Error {
        let said: Refusal = crate::error::or_without(
            "reading the store's refusal",
            quick_xml::de::from_str(&String::from_utf8_lossy(&body.to_vec())),
        )
        .unwrap_or_default();
        crate::error::coded(
            codes::DEST_REQUEST_FAILED,
            format!(
                "the store answered {status} {} to {what}; it takes {}",
                said.code, self.rights
            ),
        )
    }

    /// Every unfinished upload whose key begins with `prefix`; none in a store without this API.
    fn list(&self, prefix: &str) -> Result<Vec<Unfinished>> {
        let mut found = Vec::new();
        let (mut key, mut id) = (String::new(), String::new());
        loop {
            let mut url = format!(
                "{}?uploads&prefix={}",
                self.bucket,
                percent_encode_path(prefix)
            );
            if !key.is_empty() {
                url.push_str(&format!(
                    "&key-marker={}&upload-id-marker={}",
                    percent_encode_path(&key),
                    percent_encode_path(&id)
                ));
            }
            let page: Page = match self.ask(&Method::GET, &url)? {
                (200, body) => quick_xml::de::from_str(&String::from_utf8_lossy(&body.to_vec()))
                    .or_code(&codes::DEST_REQUEST_FAILED)?,
                (404 | 405 | 501, _) => return Ok(found),
                (status, body) => {
                    return Err(self.refused("a listing of unfinished uploads", status, &body));
                }
            };
            found.extend(page.upload);
            let next = (page.next_key_marker, page.next_upload_id_marker);
            if !page.is_truncated || next.0.is_empty() || next == (key, id) {
                return Ok(found);
            }
            (key, id) = next;
        }
    }

    /// Abort every unfinished upload under `prefix` whose object name `owned` accepts; how many went.
    pub(crate) fn abort(&self, prefix: &str, owned: &dyn Fn(&str) -> bool) -> Result<usize> {
        let (mut gone, mut left) = (0, None);
        for Unfinished { key, upload_id } in self.list(prefix)? {
            if !owned(key.rsplit('/').next().unwrap_or(&key)) {
                continue;
            }
            let url = format!(
                "{}/{}?uploadId={}",
                self.bucket,
                percent_encode_path(&key),
                percent_encode_path(&upload_id)
            );
            match self.ask(&Method::DELETE, &url) {
                Ok((200 | 204 | 404, _)) => gone += 1,
                Ok((status, body)) => {
                    left = Some(self.refused("the abort of an unfinished upload", status, &body));
                }
                Err(e) => left = Some(e),
            }
        }
        left.map_or(Ok(gone), Err)
    }
}

#[cfg(test)]
mod tests {
    use crate::config::{DestinationConfig, DestinationType};
    use crate::destination::cloud::{CloudBackend, CloudDestination};
    use crate::destination::gcs::{GcsBackend, GcsStore, LOAD_STORE_RETRIES};
    use crate::destination::s3::S3Backend;
    use crate::destination::transport::transporter;
    use crate::destination::uploads::Uploads;
    use crate::destination::{Destination, create_destination};
    use crate::test_stub::http::{Stand, Unfinished};
    use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
    use std::io::Write as _;

    const PIECE: usize = 5 << 20;

    /// The prefix `run/` of the bucket `exports` on `stand`, reached without a signature.
    fn place(kind: DestinationType, stand: &Stand) -> DestinationConfig {
        DestinationConfig {
            destination_type: kind,
            bucket: Some("exports".into()),
            prefix: Some("run".into()),
            region: Some("eu-west-1".into()),
            allow_anonymous: true,
            oneshot_budget_mb: Some(0),
            endpoint: Some(stand.endpoint().into()),
            ..Default::default()
        }
    }

    /// The ids of the uploads `held` now.
    fn ids(held: &Unfinished) -> Vec<String> {
        let held = held.lock().unwrap();
        held.iter().map(|(_, id)| id.clone()).collect()
    }

    /// How many uploads were completed on `stand`.
    fn completed(stand: &Stand) -> usize {
        let seen = stand.seen().into_iter();
        seen.filter(|r| r.method == "POST" && r.query.starts_with("uploadId="))
            .count()
    }

    /// Write a part of three pieces to `stand` and say whether it was taken.
    fn written<B: CloudBackend>(kind: DestinationType, stand: &Stand) -> bool {
        let part = tempfile::NamedTempFile::new().unwrap();
        part.as_file()
            .set_len(u64::try_from(3 * PIECE).unwrap())
            .unwrap();
        CloudDestination::<B>::new_with_retries(&place(kind, stand), 0)
            .unwrap()
            .write(part.path(), "a.parquet")
            .is_ok()
    }

    /// A part whose piece the store refuses leaves no upload and no object, and a part it takes is completed once.
    #[test]
    fn a_failed_upload_is_aborted_and_a_whole_one_is_completed() {
        install_warn_capture();
        for kind in [DestinationType::S3, DestinationType::Gcs] {
            let write = |stand: &Stand| {
                if kind == DestinationType::S3 {
                    written::<S3Backend>(kind, stand)
                } else {
                    written::<GcsBackend>(kind, stand)
                }
            };
            let (stand, held) = Stand::uploads(&[], Some(2));
            assert!(!write(&stand), "{kind:?}: piece 2 was refused");
            assert_eq!(ids(&held), Vec::<String>::new(), "{kind:?}");
            assert_eq!(completed(&stand), 0, "{kind:?}");
            let aborts = stand.seen().iter().filter(|r| r.method == "DELETE").count();
            assert_eq!(aborts, 1, "{kind:?}: an upload was begun and aborted");

            let (stand, held) = Stand::uploads(&[], None);
            assert!(write(&stand), "{kind:?}");
            assert_eq!(ids(&held), Vec::<String>::new(), "{kind:?}");
            assert_eq!(completed(&stand), 1, "{kind:?}");
            let told = captured_warnings_mentioning("could not be aborted");
            assert_eq!(told, Vec::<String>::new(), "{kind:?}: nothing failed");
        }
    }

    /// An upload whose bytes all went well is no object until it is closed.
    #[test]
    fn a_dropped_upload_is_aborted_and_never_completed() {
        let (stand, held) = Stand::uploads(&[], None);
        let store = GcsStore::new(&place(DestinationType::Gcs, &stand)).unwrap();
        let mut upload = store.remote_writer("run/a", PIECE).unwrap();
        upload.write_all(&vec![1; 2 * PIECE + 1]).unwrap();
        assert_eq!(ids(&held), ["new-0"]);
        drop(upload);
        assert_eq!(ids(&held), Vec::<String>::new());
        assert_eq!(completed(&stand), 0);
    }

    const OPEN: &[(&str, &str)] = &[
        ("/exports/run/mine a+b.parquet", "1"),
        ("/exports/run/other.parquet", "2"),
        ("/exports/run/mine a+b.parquet", "3"),
        ("/exports/run/t/mine.parquet", "4"),
        ("/exports/elsewhere/mine.parquet", "5"),
    ];

    /// Of five uploads on several pages those under the prefix with an accepted name go, every one of them.
    #[test]
    fn only_owned_uploads_under_the_prefix_are_aborted() {
        for kind in [DestinationType::S3, DestinationType::Gcs] {
            let (stand, held) = Stand::uploads(OPEN, None);
            let dest = create_destination(&place(kind, &stand)).unwrap();
            let gone = dest.abort_unfinished_uploads(&|name| name.starts_with("mine"));
            assert_eq!(gone.unwrap(), 3, "{kind:?}");
            assert_eq!(ids(&held), ["2", "5"], "{kind:?}");
        }
    }

    /// A local folder and stdout have no unfinished upload to abort.
    #[test]
    fn a_store_without_uploads_aborts_none() {
        let dir = tempfile::tempdir().unwrap();
        for kind in [DestinationType::Local, DestinationType::Stdout] {
            let config = DestinationConfig {
                destination_type: kind,
                path: Some(dir.path().display().to_string()),
                ..Default::default()
            };
            let dest = create_destination(&config).unwrap();
            assert_eq!(dest.abort_unfinished_uploads(&|_| true).unwrap(), 0);
        }
    }

    /// A store that has no such API holds no such upload; one that refuses is an error that names the rights.
    #[test]
    fn a_refused_listing_names_the_rights_and_an_unknown_one_finds_nothing() {
        for (kind, right) in [
            (DestinationType::S3, "s3:ListBucketMultipartUploads"),
            (DestinationType::Gcs, "storage.multipartUploads.list"),
        ] {
            let asked = |status: u16| {
                let said = "<Error><Code>AccessDenied</Code></Error>";
                let stand = Stand::start(move |_, _| (status, said.into()));
                let dest = create_destination(&place(kind, &stand)).unwrap();
                dest.abort_unfinished_uploads(&|_| true)
            };
            assert_eq!(asked(404).unwrap(), 0, "{kind:?}");
            let refused = format!("{:#}", asked(403).unwrap_err());
            assert!(
                refused.contains("403 AccessDenied") && refused.contains(right),
                "{refused}"
            );
        }
    }

    /// An abort the store refuses is told, and the uploads after it still go.
    #[test]
    fn one_refused_abort_does_not_spare_the_others() {
        let stand = Stand::start(|request, _| match request.method.as_str() {
            "GET" => {
                let one = |key: &str| {
                    format!("<Upload><Key>run/{key}</Key><UploadId>u</UploadId></Upload>")
                };
                (200, format!("<L>{}{}</L>", one("a"), one("b")))
            }
            _ if request.path.ends_with("/a") => (403, String::new()),
            _ => (204, String::new()),
        });
        let dest = create_destination(&place(DestinationType::Gcs, &stand)).unwrap();
        assert!(dest.abort_unfinished_uploads(&|_| true).is_err());
        let asked = stand.seen();
        assert_eq!(
            asked.last().map(|r| r.path.as_str()),
            Some("/exports/run/b")
        );
    }

    /// What `run/` of the bucket on `stand` answers when every upload there is to be aborted.
    fn aborted_on(stand: &Stand) -> crate::error::Result<usize> {
        let http = transporter(&place(DestinationType::Gcs, stand), None).unwrap();
        Uploads::new(format!("{}/exports", stand.endpoint()), http, "").abort("run/", &|_| true)
    }

    /// A listing the store answers 503 once is asked again, and one it keeps refusing ends.
    #[test]
    fn a_passing_failure_is_asked_again_a_few_times() {
        for (failures, asked) in [(1, 2), (LOAD_STORE_RETRIES + 1, LOAD_STORE_RETRIES + 1)] {
            let stand = Stand::start(move |_, nth| match nth < failures {
                true => (503, String::new()),
                false => (200, "<L></L>".into()),
            });
            assert_eq!(aborted_on(&stand).is_ok(), failures == 1);
            assert_eq!(stand.seen().len(), asked);
        }
    }

    /// A listing ends at a page that is the last one by its own word, and at a page that leads to itself.
    #[test]
    fn a_listing_ends_at_its_last_page_and_never_turns_in_a_circle() {
        for (more, pages) in [(false, 1), (true, 2)] {
            let stand = Stand::start(move |_, nth| {
                let more = more && nth < 2;
                let said = format!(
                    "<L><IsTruncated>{more}</IsTruncated><NextKeyMarker>run/a</NextKeyMarker><NextUploadIdMarker>1</NextUploadIdMarker></L>"
                );
                (200, said)
            });
            assert_eq!(aborted_on(&stand).unwrap(), 0);
            assert_eq!(stand.seen().len(), pages, "more: {more}");
        }
    }
}
