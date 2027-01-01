//! A change stream whose connection is back in the pool once it is dropped: the driver closes the server's cursor in a task of its own, on a connection it takes for that.

use std::sync::{Arc, Condvar, Mutex};

use mongodb::change_stream::ChangeStream;
use mongodb::event::{EventHandler, cmap::CmapEvent};
use mongodb::options::ClientOptions;

use crate::source::mongo::CLOSE_WITHIN;

/// How often connections of a pool were taken and given back.
#[derive(Default, Clone, Copy)]
struct Turns {
    taken: u64,
    returned: u64,
}

/// The traffic of a client's connection pool, as the driver's events tell it.
#[derive(Default)]
pub(super) struct PoolTraffic {
    turns: Mutex<Turns>,
    given_back: Condvar,
}

impl PoolTraffic {
    /// Watch the pool a client of `opts` will have; `None` behind a load balancer, where a cursor keeps its own connection.
    pub(super) fn watched(opts: &mut ClientOptions) -> Option<Arc<Self>> {
        if opts.load_balanced == Some(true) {
            return None;
        }
        let traffic = Arc::new(Self::default());
        let told = Arc::clone(&traffic);
        opts.cmap_event_handler = Some(EventHandler::callback(move |event| told.note(&event)));
        Some(traffic)
    }

    /// Count a connection taken or given back.
    fn note(&self, event: &CmapEvent) {
        let mut turns = self.turns.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(event, CmapEvent::ConnectionCheckedOut(_)) {
            turns.taken += 1;
        } else if matches!(event, CmapEvent::ConnectionCheckedIn(_)) {
            turns.returned += 1;
            self.given_back.notify_all();
        }
    }

    /// The connections taken until now.
    fn taken(&self) -> u64 {
        self.turns.lock().unwrap_or_else(|e| e.into_inner()).taken
    }

    /// Wait until a connection taken after the first `taken` ones is back, no longer than [`CLOSE_WITHIN`].
    fn wait_for_one_after(&self, taken: u64) {
        let turns = self.turns.lock().unwrap_or_else(|e| e.into_inner());
        let waited = self
            .given_back
            .wait_timeout_while(turns, CLOSE_WITHIN, |turns| turns.returned <= taken);
        if waited.is_ok_and(|(_, late)| late.timed_out()) {
            log::debug!(target: "rivet::source::mongo",
                "mongodb: the server did not close a change stream's cursor within {CLOSE_WITHIN:?}");
        }
    }
}

/// Waits, when dropped after a stream, for the connection that closed its cursor.
struct Closing {
    traffic: Option<Arc<PoolTraffic>>,
    /// The connections taken before the cursor began to close; `None` with no cursor to close.
    before: Option<u64>,
}

impl Drop for Closing {
    fn drop(&mut self) {
        if let (Some(traffic), Some(before)) = (&self.traffic, self.before) {
            traffic.wait_for_one_after(before);
        }
    }
}

/// An open change stream; dropped, it is over at the server too, so the next command takes the connection it used.
pub(super) struct HeldStream<T: serde::de::DeserializeOwned> {
    /// Before `closing`: fields drop in order.
    pub(super) driver: ChangeStream<T>,
    closing: Closing,
}

impl<T: serde::de::DeserializeOwned> HeldStream<T> {
    /// Hold `driver`, a stream of the client whose pool `traffic` tells of.
    pub(super) fn new(driver: ChangeStream<T>, traffic: Option<Arc<PoolTraffic>>) -> Self {
        Self {
            driver,
            closing: Closing {
                traffic,
                before: None,
            },
        }
    }
}

impl<T: serde::de::DeserializeOwned> Drop for HeldStream<T> {
    fn drop(&mut self) {
        let waits = seeded!(
            "mongo-cdc-goes-on-before-its-cursor-closed",
            false,
            self.driver.is_alive()
        );
        let traffic = self.closing.traffic.as_ref().filter(|_| waits);
        self.closing.before = traffic.map(|traffic| traffic.taken());
    }
}

#[cfg(test)]
mod tests {
    use crate::source::mongo::MongoSession;
    use crate::source::mongo::fake_server::FakeMongo;

    #[test]
    fn a_dropped_stream_is_over_at_the_server_before_the_session_goes_on() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        fake.shelf.lock().unwrap().stream_cursor = 7;
        fake.shelf.lock().unwrap().kill_takes = std::time::Duration::from_millis(50);
        let session = MongoSession::connect(&fake.url("shop"), None).expect("connect");
        for closed in 1..=5 {
            let opened = session
                .block_on(async { session.client().database("shop").watch().await })
                .expect("a stream opens on the fake server");
            let since = std::time::Instant::now();
            drop(session.held(opened));
            assert_eq!(fake.shelf.lock().unwrap().cursors_killed, closed);
            assert!(since.elapsed() < crate::source::mongo::CLOSE_WITHIN);
        }
    }

    #[test]
    fn a_stream_the_server_closed_is_dropped_without_a_wait() {
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        let session = MongoSession::connect(&fake.url("shop"), None).expect("connect");
        let opened = session
            .block_on(async { session.client().database("shop").watch().await })
            .expect("a stream opens on the fake server");
        let since = std::time::Instant::now();
        drop(session.held(opened));
        assert!(since.elapsed() < crate::source::mongo::CLOSE_WITHIN);
        assert_eq!(fake.shelf.lock().unwrap().cursors_killed, 0);
    }
}
