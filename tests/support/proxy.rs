//! A TCP proxy in front of the test Valkey. It relays bytes, counts the
//! commands each connection sends (a streaming RESP parser, so a payload
//! holding `*` or `$` is never miscounted), and can be switched to stop
//! answering: from then on it swallows every reply Valkey sends. It can also
//! be killed (every open connection is cut and new ones are closed at once,
//! as an upstream that is gone) and revived, and switched half-open (the
//! connections open now stop answering, as a peer lost without a reset,
//! while new connections are relayed as usual). The half-open connections
//! can then be cut, and the next command of a given name can be answered
//! with a `WRONGTYPE` error reply instead of reaching Valkey.
//!
//! Round trips are counted here, per proxy, rather than read from the
//! server's global state (`INFO commandstats`), which other tests share.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

#[derive(Default)]
struct State {
    commands: Mutex<Vec<Vec<String>>>,
    stalled: AtomicBool,
    accepted: AtomicUsize,
    /// While set, a command of this name is held before it reaches Valkey.
    hold: Mutex<Option<String>>,
    /// `true` while held commands wait; `release` sets it `false`.
    holding: tokio::sync::watch::Sender<bool>,
    /// Commands caught by `hold` so far.
    held: AtomicUsize,
    /// While set, every new connection is closed at once.
    killed: AtomicBool,
    /// The relay tasks of the connections open now, by connection number,
    /// for `kill` and `cut_half_open`.
    relays: Mutex<Vec<(usize, tokio::task::AbortHandle)>>,
    /// The next command of this name is answered `-WRONGTYPE` by the proxy.
    refuse: Mutex<Option<String>>,
    /// Connections numbered below this swallow every reply (`half_open`).
    half_open_below: AtomicUsize,
}

pub struct Proxy {
    addr: SocketAddr,
    state: Arc<State>,
    task: JoinHandle<()>,
}

impl Proxy {
    /// A proxy on a fresh local port, relaying to `upstream` (`host:port`).
    pub async fn start(upstream: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        Self::serve(listener, upstream)
    }

    /// A proxy on a given local address, relaying to `upstream`.
    pub async fn start_on(addr: SocketAddr, upstream: &str) -> Self {
        let listener = TcpListener::bind(addr).await.expect("bind proxy");
        Self::serve(listener, upstream)
    }

    fn serve(listener: TcpListener, upstream: &str) -> Self {
        let addr = listener.local_addr().expect("proxy address");
        let state = Arc::new(State::default());
        let upstream = upstream.to_owned();
        let shared = Arc::clone(&state);
        let task = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let index = shared.accepted.fetch_add(1, Ordering::SeqCst);
                if shared.killed.load(Ordering::SeqCst) {
                    drop(client);
                    continue;
                }
                let task =
                    tokio::spawn(relay(client, upstream.clone(), Arc::clone(&shared), index));
                shared
                    .relays
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push((index, task.abort_handle()));
            }
        });
        Self { addr, state, task }
    }

    /// `host:port` to hand a `Cache` as `YADGAR_VALKEY_ADDR`.
    pub fn addr(&self) -> String {
        self.addr.to_string()
    }

    /// The names of every command sent through this proxy so far, upper case.
    pub fn commands(&self) -> Vec<String> {
        self.calls()
            .into_iter()
            .map(|mut c| c.swap_remove(0))
            .collect()
    }

    /// Every command sent through this proxy so far: the name in upper case,
    /// then each argument as sent (lossy UTF-8).
    pub fn calls(&self) -> Vec<Vec<String>> {
        self.state
            .commands
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Connections accepted so far.
    pub fn accepted(&self) -> usize {
        self.state.accepted.load(Ordering::SeqCst)
    }

    /// From now on, the next command named `name` (upper case) is held
    /// before it reaches Valkey, until [`Proxy::release`].
    pub fn hold(&self, name: &str) {
        *self
            .state
            .hold
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(name.to_owned());
        self.state.holding.send_replace(true);
    }

    /// Lets every held command through, and holds nothing more.
    pub fn release(&self) {
        *self
            .state
            .hold
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        self.state.holding.send_replace(false);
    }

    /// Commands caught by [`Proxy::hold`] so far.
    pub fn held(&self) -> usize {
        self.state.held.load(Ordering::SeqCst)
    }

    /// Waits until `n` commands have been caught by [`Proxy::hold`].
    pub async fn wait_held(&self, n: usize) {
        for _ in 0..200 {
            if self.held() >= n {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!("proxy: no held command after 1 s");
    }

    /// From now on, Valkey's replies are swallowed: every call stalls.
    pub fn stall(&self) {
        self.state.stalled.store(true, Ordering::SeqCst);
    }

    /// Cuts every open connection, and from now on closes each new one at
    /// once: the upstream is gone. Dials still count in [`Proxy::accepted`].
    pub fn kill(&self) {
        self.state.killed.store(true, Ordering::SeqCst);
        let relays = std::mem::take(
            &mut *self
                .state
                .relays
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        for (_, relay) in relays {
            relay.abort();
        }
    }

    /// Cuts the connections [`Proxy::half_open`] stopped; later ones stay.
    pub fn cut_half_open(&self) {
        let below = self.state.half_open_below.load(Ordering::SeqCst);
        self.state
            .relays
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(index, relay)| {
                if *index < below {
                    relay.abort();
                }
                *index >= below
            });
    }

    /// The next command named `name` (upper case) never reaches Valkey: the
    /// proxy answers it with a `WRONGTYPE` error reply. Send it alone, with
    /// no other command in flight, or the replies would be misordered.
    pub fn refuse_next(&self, name: &str) {
        *self
            .state
            .refuse
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(name.to_owned());
    }

    /// Undoes [`Proxy::kill`]: new connections are relayed again.
    pub fn revive(&self) {
        self.state.killed.store(false, Ordering::SeqCst);
    }

    /// The connections open now stop answering and are never closed, as a
    /// peer lost without a reset. Connections made later answer as usual.
    pub fn half_open(&self) {
        let open = self.state.accepted.load(Ordering::SeqCst);
        self.state.half_open_below.store(open, Ordering::SeqCst);
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn relay(client: TcpStream, upstream: String, state: Arc<State>, index: usize) {
    let Ok(server) = TcpStream::connect(&upstream).await else {
        return;
    };
    let (mut client_read, client_write) = client.into_split();
    let client_write = Arc::new(tokio::sync::Mutex::new(client_write));
    let (mut server_read, mut server_write) = server.into_split();
    let up_state = Arc::clone(&state);
    let up_write = Arc::clone(&client_write);
    let up = tokio::spawn(async move {
        let mut parser = Parser::default();
        let mut buf = vec![0u8; 16 * 1024];
        while let Ok(n @ 1..) = client_read.read(&mut buf).await {
            let names = parser.feed(&buf[..n]);
            let refused = {
                let mut refuse = up_state
                    .refuse
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                let hit = refuse
                    .as_ref()
                    .is_some_and(|r| names.iter().any(|c| c.first() == Some(r)));
                if hit {
                    *refuse = None;
                }
                hit
            };
            let caught = {
                let hold = up_state.hold.lock().unwrap_or_else(PoisonError::into_inner);
                hold.as_ref()
                    .is_some_and(|h| names.iter().any(|c| c.first() == Some(h)))
            };
            up_state
                .commands
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend(names);
            if caught {
                let mut rx = up_state.holding.subscribe();
                up_state.held.fetch_add(1, Ordering::SeqCst);
                let _ = rx.wait_for(|holding| !*holding).await;
            }
            if refused {
                let reply =
                    b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
                if up_write.lock().await.write_all(reply).await.is_err() {
                    return;
                }
                continue;
            }
            if server_write.write_all(&buf[..n]).await.is_err() {
                return;
            }
        }
    });
    // Aborting this task drops `up`'s handle without stopping it; this guard
    // stops it too, so `kill` closes both halves of the connection.
    let _up = AbortOnDrop(up.abort_handle());
    let mut buf = vec![0u8; 16 * 1024];
    while let Ok(n @ 1..) = server_read.read(&mut buf).await {
        if state.stalled.load(Ordering::SeqCst)
            || index < state.half_open_below.load(Ordering::SeqCst)
        {
            continue;
        }
        if client_write
            .lock()
            .await
            .write_all(&buf[..n])
            .await
            .is_err()
        {
            break;
        }
    }
    up.abort();
}

/// Aborts a task when dropped.
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A streaming parser for the RESP arrays of bulk strings a client sends.
#[derive(Default)]
struct Parser {
    buf: Vec<u8>,
}

impl Parser {
    /// Adds bytes; returns every command now complete, name first.
    fn feed(&mut self, bytes: &[u8]) -> Vec<Vec<String>> {
        self.buf.extend_from_slice(bytes);
        let mut names = Vec::new();
        while let Some((used, name)) = command(&self.buf) {
            names.push(name);
            self.buf.drain(..used);
        }
        names
    }
}

/// `<prefix><number>\r\n` at `at`: the number and the offset after the line.
fn line(buf: &[u8], at: usize, prefix: u8) -> Option<(usize, usize)> {
    if *buf.get(at)? != prefix {
        panic!("proxy: unexpected RESP byte {:?}", buf[at] as char);
    }
    let end = at + buf[at..].windows(2).position(|w| w == b"\r\n")?;
    let n = std::str::from_utf8(&buf[at + 1..end]).ok()?.parse().ok()?;
    Some((n, end + 2))
}

/// One complete command at the start of `buf`: its length, and its name
/// (upper case) followed by its arguments.
fn command(buf: &[u8]) -> Option<(usize, Vec<String>)> {
    let (count, mut at) = line(buf, 0, b'*')?;
    let mut parts = Vec::with_capacity(count);
    for _ in 0..count {
        let (len, start) = line(buf, at, b'$')?;
        let end = start + len;
        if buf.len() < end + 2 {
            return None;
        }
        parts.push(String::from_utf8_lossy(&buf[start..end]).into_owned());
        at = end + 2;
    }
    if let Some(name) = parts.first_mut() {
        *name = name.to_uppercase();
    }
    Some((at, parts))
}
