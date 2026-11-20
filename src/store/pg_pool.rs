//! A pool of open PostgreSQL connections.
//!
//! Opening a connection costs a network round trip, a handshake and
//! authentication, and the server starts a process for each one, so
//! connecting per query is slow and one shared connection makes threads take
//! turns. A pool keeps up to `max` connections open and lends them out:
//!
//! - `get` hands out an idle connection, opens a new one if fewer than `max`
//!   exist, or waits (up to a timeout) for one to be returned.
//! - The borrowed connection goes back automatically when the guard is
//!   dropped (RAII), unless it broke: then it is discarded and the next
//!   `get` opens a fresh one.
//! - New connections are opened *outside* the pool's lock, so one slow
//!   connect doesn't block threads that only want an idle connection.

use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use postgres::{Client, NoTls};

use super::StoreResult;

type Init = Box<dyn Fn(&mut Client) -> Result<(), postgres::Error> + Send + Sync>;

struct State {
    idle: Vec<Client>,
    /// Connections that exist: idle, lent out, or being opened.
    open: usize,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PoolStats {
    /// Connections opened over the pool's lifetime.
    pub opened: u64,
    /// Borrows served by an idle connection.
    pub reused: u64,
    /// Borrows that had to wait for a connection to be returned.
    pub waited: u64,
    /// Broken connections thrown away.
    pub discarded: u64,
}

pub struct PgPool {
    url: String,
    max: usize,
    timeout: Duration,
    /// Run on every new connection (e.g. `SET search_path`).
    init: Init,
    state: Mutex<State>,
    returned: Condvar,
    opened: AtomicU64,
    reused: AtomicU64,
    waited: AtomicU64,
    discarded: AtomicU64,
}

/// A borrowed connection; use it like a `postgres::Client`. Goes back to the
/// pool when dropped.
pub struct PooledClient<'a> {
    pool: &'a PgPool,
    client: Option<Client>,
}

impl PgPool {
    /// No connection is opened until the first `get`.
    pub fn new(
        url: &str,
        max: usize,
        timeout: Duration,
        init: impl Fn(&mut Client) -> Result<(), postgres::Error> + Send + Sync + 'static,
    ) -> Self {
        assert!(max > 0, "a pool needs room for at least one connection");
        PgPool {
            url: url.to_string(),
            max,
            timeout,
            init: Box::new(init),
            state: Mutex::new(State {
                idle: Vec::new(),
                open: 0,
            }),
            returned: Condvar::new(),
            opened: AtomicU64::new(0),
            reused: AtomicU64::new(0),
            waited: AtomicU64::new(0),
            discarded: AtomicU64::new(0),
        }
    }

    pub fn max(&self) -> usize {
        self.max
    }

    /// Connections that exist right now (idle + lent out).
    pub fn open(&self) -> usize {
        self.state.lock().unwrap().open
    }

    pub fn stats(&self) -> PoolStats {
        PoolStats {
            opened: self.opened.load(Ordering::Relaxed),
            reused: self.reused.load(Ordering::Relaxed),
            waited: self.waited.load(Ordering::Relaxed),
            discarded: self.discarded.load(Ordering::Relaxed),
        }
    }

    /// Borrows a connection, waiting up to the pool's timeout if all `max`
    /// are in use.
    pub fn get(&self) -> StoreResult<PooledClient<'_>> {
        let deadline = Instant::now() + self.timeout;
        let mut state = self.state.lock().unwrap();
        let mut counted_wait = false;
        loop {
            while let Some(client) = state.idle.pop() {
                if client.is_closed() {
                    state.open -= 1;
                    self.discarded.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                self.reused.fetch_add(1, Ordering::Relaxed);
                return Ok(PooledClient {
                    pool: self,
                    client: Some(client),
                });
            }
            if state.open < self.max {
                // Reserve the slot, then connect without holding the lock.
                state.open += 1;
                drop(state);
                return match self.connect() {
                    Ok(client) => Ok(PooledClient {
                        pool: self,
                        client: Some(client),
                    }),
                    Err(e) => {
                        self.state.lock().unwrap().open -= 1;
                        self.returned.notify_one();
                        Err(e)
                    }
                };
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(format!(
                    "no PostgreSQL connection free after {:?} (pool of {})",
                    self.timeout, self.max
                )
                .into());
            }
            if !counted_wait {
                self.waited.fetch_add(1, Ordering::Relaxed);
                counted_wait = true;
            }
            state = self.returned.wait_timeout(state, deadline - now).unwrap().0;
        }
    }

    fn connect(&self) -> StoreResult<Client> {
        let mut client = Client::connect(&self.url, NoTls)?;
        (self.init)(&mut client)?;
        self.opened.fetch_add(1, Ordering::Relaxed);
        Ok(client)
    }

    fn give_back(&self, client: Client) {
        let mut state = self.state.lock().unwrap();
        if client.is_closed() {
            state.open -= 1;
            self.discarded.fetch_add(1, Ordering::Relaxed);
        } else {
            state.idle.push(client);
        }
        drop(state);
        self.returned.notify_one();
    }
}

impl Deref for PooledClient<'_> {
    type Target = Client;
    fn deref(&self) -> &Client {
        self.client.as_ref().unwrap()
    }
}

impl DerefMut for PooledClient<'_> {
    fn deref_mut(&mut self) -> &mut Client {
        self.client.as_mut().unwrap()
    }
}

impl Drop for PooledClient<'_> {
    fn drop(&mut self) {
        if let Some(client) = self.client.take() {
            self.pool.give_back(client);
        }
    }
}
