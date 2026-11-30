//! Loopback stub listeners whose accept loops end, and whose sockets close, with the test thread that bound them.

use std::cell::RefCell;
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

/// A listener on a fresh loopback port whose accepts give up once the thread that bound it has ended.
pub(crate) struct Listener {
    inner: Arc<TcpListener>,
    ended: Arc<AtomicBool>,
}

/// The listeners one thread bound, woken and ended when that thread ends.
struct Bound(Vec<(Weak<TcpListener>, Arc<AtomicBool>)>);

impl Drop for Bound {
    fn drop(&mut self) {
        for (listener, ended) in self.0.drain(..) {
            let Some(open) = listener.upgrade() else {
                continue;
            };
            ended.store(true, Ordering::SeqCst);
            if let Ok(addr) = open.local_addr() {
                let _ = TcpStream::connect_timeout(&addr, Duration::from_secs(1));
            }
        }
    }
}

thread_local! {
    static BOUND: RefCell<Bound> = const { RefCell::new(Bound(Vec::new())) };
}

/// A listener on a free loopback port, ended with the calling thread.
pub(crate) fn bind() -> Listener {
    let inner = Arc::new(TcpListener::bind("127.0.0.1:0").expect("bind a loopback stub"));
    let ended = Arc::new(AtomicBool::new(false));
    BOUND.with(|bound| {
        bound
            .borrow_mut()
            .0
            .push((Arc::downgrade(&inner), Arc::clone(&ended)))
    });
    Listener { inner, ended }
}

impl Deref for Listener {
    type Target = TcpListener;

    fn deref(&self) -> &TcpListener {
        &self.inner
    }
}

impl Listener {
    /// One accepted connection, or `Interrupted` once the binding thread has ended.
    pub(crate) fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let got = self.inner.accept();
        if self.ended.load(Ordering::SeqCst) {
            return Err(io::ErrorKind::Interrupted.into());
        }
        got
    }

    /// The connections until the binding thread has ended.
    pub(crate) fn incoming(&self) -> impl Iterator<Item = io::Result<TcpStream>> + '_ {
        std::iter::from_fn(move || match self.accept() {
            Ok((stream, _)) => Some(Ok(stream)),
            Err(_) if self.ended.load(Ordering::SeqCst) => None,
            Err(e) => Some(Err(e)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    /// A stub bound by a thread that has ended serves no more: its accept loop returns and its port refuses.
    #[test]
    fn a_stub_ends_with_the_thread_that_bound_it() {
        let (done, finished) = mpsc::channel();
        let (bound, addr) = mpsc::channel();
        let binder = std::thread::spawn(move || {
            let listener = bind();
            let at = listener.local_addr().unwrap();
            std::thread::spawn(move || {
                for _ in listener.incoming() {}
                drop(listener);
                done.send(()).unwrap();
            });
            bound.send(at).unwrap();
        });
        let at = addr.recv().unwrap();
        binder.join().unwrap();
        finished
            .recv_timeout(Duration::from_secs(10))
            .expect("the accept loop ended with the thread that bound it");
        assert!(TcpStream::connect(at).is_err(), "the port is closed");
    }

    /// A stub whose thread still runs keeps serving.
    #[test]
    fn a_stub_serves_while_its_thread_runs() {
        let listener = bind();
        let at = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || listener.incoming().next().map(|c| c.is_ok()));
        TcpStream::connect(at).unwrap();
        assert_eq!(server.join().unwrap(), Some(true));
    }

    /// No file under src outside the seam names a socket type that binds, so every stub comes from `bind`.
    #[test]
    fn no_file_outside_the_seam_names_a_socket_that_binds() {
        fn files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    files(&path, out);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    out.push(path);
                }
            }
        }
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut all = Vec::new();
        files(&src, &mut all);
        let needles = ["TcpListener", "UdpSocket", "UnixListener"];
        let strays: Vec<String> = all
            .iter()
            .filter(|p| !p.ends_with("test_stub.rs"))
            .flat_map(|p| {
                std::fs::read_to_string(p)
                    .unwrap()
                    .lines()
                    .enumerate()
                    .filter(|(_, l)| needles.iter().any(|n| l.contains(n)))
                    .map(|(n, _)| format!("{}:{}", p.display(), n + 1))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(
            strays,
            Vec::<String>::new(),
            "bind through crate::test_stub::bind"
        );
    }
}
