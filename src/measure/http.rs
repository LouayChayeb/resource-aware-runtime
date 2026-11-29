//! A tiny HTTP/1.1 server built directly on `std::net`, used for
//! `GET /metrics` and for the `raed` job API.
//!
//! A fixed number of threads answer connections; each connection carries one
//! request and is closed after the answer (`Connection: close`). Limits keep
//! one client from taking the server:
//!
//! - a whole request must arrive within a deadline, so a client sending a
//!   byte now and then (a "slowloris") is cut off instead of holding a
//!   thread forever;
//! - while every thread is busy and a few connections already wait, new
//!   ones get an immediate 503 instead of piling up.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::exec::pool::MetricsHandle;

/// Content type Prometheus expects for its text format.
pub const PROMETHEUS_TEXT: &str = "text/plain; version=0.0.4; charset=utf-8";
/// Largest request body accepted.
const MAX_BODY: usize = 1 << 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub method: String,
    pub path: String,
    /// Header names as sent; look them up with `header`.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Request {
    /// The value of a header, ignoring the case of its name.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// Whether the body is declared as JSON (`Content-Type:
    /// application/json`, parameters such as `; charset=utf-8` allowed).
    pub fn is_json(&self) -> bool {
        self.header("content-type").is_some_and(|v| {
            v.split(';')
                .next()
                .is_some_and(|t| t.trim().eq_ignore_ascii_case("application/json"))
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    pub content_type: &'static str,
    pub body: String,
    /// Sent as `Retry-After: <seconds>`: when it is worth asking again.
    pub retry_after: Option<u32>,
}

impl Response {
    pub fn new(status: u16, content_type: &'static str, body: impl Into<String>) -> Self {
        Response {
            status,
            content_type,
            body: body.into(),
            retry_after: None,
        }
    }

    pub fn text(status: u16, body: impl Into<String>) -> Self {
        Response::new(status, "text/plain; charset=utf-8", body)
    }

    pub fn json(status: u16, value: &impl serde::Serialize) -> Self {
        Response::new(
            status,
            "application/json",
            serde_json::to_string_pretty(value).unwrap_or_default() + "\n",
        )
    }

    pub fn html(status: u16, body: impl Into<String>) -> Self {
        Response::new(status, "text/html; charset=utf-8", body)
    }

    /// Adds `Retry-After: <seconds>`.
    pub fn retry_after(mut self, seconds: u32) -> Self {
        self.retry_after = Some(seconds);
        self
    }

    pub fn not_found() -> Self {
        Response::text(404, "not found\n")
    }
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        409 => "Conflict",
        415 => "Unsupported Media Type",
        413 => "Payload Too Large",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Unknown",
    }
}

/// How many connections are answered at once, how many may wait, and how
/// long a client has to send its whole request.
#[derive(Debug, Clone, Copy)]
pub struct ServerLimits {
    pub threads: usize,
    /// Accepted connections waiting for a free thread; beyond that, 503.
    pub backlog: usize,
    /// From accepting the connection to having read the whole request.
    pub request_deadline: Duration,
}

impl Default for ServerLimits {
    fn default() -> Self {
        ServerLimits {
            threads: 8,
            backlog: 32,
            request_deadline: Duration::from_secs(5),
        }
    }
}

/// Serves requests on background threads until dropped.
pub struct HttpServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
}

impl HttpServer {
    /// Starts serving on `addr` (e.g. "127.0.0.1:9898", or port 0 for any
    /// free port) with the default limits. `handler` answers every request,
    /// from several threads at once.
    pub fn start(
        addr: &str,
        handler: impl Fn(&Request) -> Response + Send + Sync + 'static,
    ) -> io::Result<Self> {
        Self::start_with(addr, ServerLimits::default(), handler)
    }

    pub fn start_with(
        addr: &str,
        limits: ServerLimits,
        handler: impl Fn(&Request) -> Response + Send + Sync + 'static,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        // Non-blocking accept, so the thread can notice `stop` between
        // connections instead of waiting forever for the next one.
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?;
        let stop = Arc::new(AtomicBool::new(false));
        let handler = Arc::new(handler);
        // A bounded channel: `try_send` fails at once when it is full.
        let (to_workers, connections) = mpsc::sync_channel::<(TcpStream, Instant)>(limits.backlog);
        let connections = Arc::new(Mutex::new(connections));

        let mut threads = Vec::new();
        for i in 0..limits.threads.max(1) {
            let (connections, handler) = (Arc::clone(&connections), Arc::clone(&handler));
            threads.push(
                thread::Builder::new()
                    .name(format!("http-{i}"))
                    .spawn(move || {
                        loop {
                            // The lock is held only while waiting for a connection;
                            // it is released before the request is served.
                            let next = connections.lock().unwrap().recv();
                            let Ok((stream, accepted)) = next else {
                                return; // the accept thread is gone: shutting down
                            };
                            // A broken or slow client only affects its own request.
                            let _ = serve(stream, &*handler, accepted + limits.request_deadline);
                        }
                    })?,
            );
        }

        threads.push({
            let stop = Arc::clone(&stop);
            thread::Builder::new()
                .name("http-accept".into())
                .spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        match listener.accept() {
                            Ok((stream, _)) => {
                                match to_workers.try_send((stream, Instant::now())) {
                                    Ok(()) => {}
                                    Err(TrySendError::Full((stream, _))) => {
                                        let _ = refuse_busy(stream);
                                    }
                                    Err(TrySendError::Disconnected(_)) => return,
                                }
                            }
                            // Nothing waiting: sleep until a connection
                            // arrives (or 50 ms pass, to check `stop`).
                            // A fixed 10 ms sleep here made every request
                            // wait for the end of the nap: the median submit
                            // took 10.3 ms whatever else changed.
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                                wait_for_connection(&listener, 50)
                            }
                            Err(_) => thread::sleep(Duration::from_millis(10)),
                        }
                    }
                    // Dropping `to_workers` here ends the workers' loops.
                })?
        });

        Ok(HttpServer {
            addr,
            stop,
            threads,
        })
    }

    /// The address actually bound (useful with port 0).
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

/// Blocks until `listener` has a connection waiting or `timeout_ms` passed.
fn wait_for_connection(listener: &TcpListener, timeout_ms: i32) {
    use std::os::fd::AsRawFd;
    let mut fd = libc::pollfd {
        fd: listener.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: one valid pollfd for a socket we own; poll only reads/writes it.
    unsafe {
        libc::poll(&mut fd, 1, timeout_ms);
    }
}

/// Answers 503 at once, without reading the request: every thread is busy
/// and the backlog is full.
fn refuse_busy(mut stream: TcpStream) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_write_timeout(Some(Duration::from_millis(100)))?;
    write_response(
        &mut stream,
        &Response::text(503, "busy, try again\n").retry_after(1),
    )
}

/// Serves `GET /metrics` for a pool.
pub struct MetricsServer(HttpServer);

impl MetricsServer {
    pub fn start(addr: &str, metrics: MetricsHandle) -> io::Result<Self> {
        HttpServer::start(addr, move |req| metrics_route(req, &metrics)).map(MetricsServer)
    }

    pub fn addr(&self) -> SocketAddr {
        self.0.addr()
    }
}

/// Answers `GET /metrics`; anything else is 404 (or 405 for non-GET).
pub fn metrics_route(req: &Request, metrics: &MetricsHandle) -> Response {
    match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/metrics") => Response::new(200, PROMETHEUS_TEXT, metrics.render()),
        ("GET", _) => Response::text(404, "try /metrics\n"),
        _ => Response::text(405, "only GET\n"),
    }
}

/// Position just past the blank line that ends the headers.
fn header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n").map(|i| i + 4)
}

/// Reads into `chunk`, waiting at most until `deadline`. A timeout on each
/// read alone isn't enough: a client sending one byte just before every
/// timeout would never hit it.
fn read_before(stream: &mut TcpStream, chunk: &mut [u8], deadline: Instant) -> io::Result<usize> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(io::ErrorKind::TimedOut.into());
    }
    stream.set_read_timeout(Some(left))?;
    stream.read(chunk)
}

/// Reads one request (all of it before `deadline`), answers it.
fn serve(
    mut stream: TcpStream,
    handler: &impl Fn(&Request) -> Response,
    deadline: Instant,
) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    match read_request(&mut stream, deadline) {
        Ok(Incoming::Request(request)) => write_response(&mut stream, &handler(&request)),
        Ok(Incoming::TooLarge) => {
            write_response(&mut stream, &Response::text(413, "body too large\n"))
        }
        Ok(Incoming::Gone) => Ok(()),
        Err(e) if is_timeout(&e) => write_response(
            &mut stream,
            &Response::text(408, "the request took too long to arrive\n"),
        ),
        Err(e) => Err(e),
    }
}

fn is_timeout(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
    )
}

enum Incoming {
    Request(Request),
    /// `Content-Length` over `MAX_BODY`: answered 413 without reading it.
    TooLarge,
    /// The client closed the connection early, or sent over 64 KiB of
    /// headers.
    Gone,
}

fn read_request(stream: &mut TcpStream, deadline: Instant) -> io::Result<Incoming> {
    // Headers first: read until the blank line.
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let head_len = loop {
        if let Some(end) = header_end(&buf) {
            break end;
        }
        let n = read_before(stream, &mut chunk, deadline)?;
        if n == 0 || buf.len() > 64 * 1024 {
            return Ok(Incoming::Gone);
        }
        buf.extend_from_slice(&chunk[..n]);
    };

    // "GET /path HTTP/1.1", then "Name: value" lines.
    let head = String::from_utf8_lossy(&buf[..head_len]).into_owned();
    let mut lines = head.lines();
    let mut first = lines.next().unwrap_or("").split_whitespace();
    let method = first.next().unwrap_or("").to_string();
    let path = first.next().unwrap_or("").to_string();
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(name, value)| (name.trim().to_string(), value.trim().to_string()))
        .collect();
    let content_length: usize = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(0);

    if content_length > MAX_BODY {
        return Ok(Incoming::TooLarge);
    }
    // The body: whatever came with the headers, then the rest.
    let mut body = buf[head_len..].to_vec();
    while body.len() < content_length {
        let n = read_before(stream, &mut chunk, deadline)?;
        if n == 0 {
            return Ok(Incoming::Gone);
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(content_length);
    Ok(Incoming::Request(Request {
        method,
        path,
        headers,
        body,
    }))
}

fn write_response(stream: &mut TcpStream, response: &Response) -> io::Result<()> {
    let retry_after = response
        .retry_after
        .map(|s| format!("Retry-After: {s}\r\n"))
        .unwrap_or_default();
    // Formatted first, then sent with one write: `write!` straight to the
    // socket sends every piece as its own write (and often its own packet).
    let text = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\n{retry_after}\
         Connection: close\r\n\r\n{}",
        response.status,
        reason(response.status),
        response.content_type,
        response.body.len(),
        response.body
    );
    stream.write_all(text.as_bytes())?;
    stream.flush()
}

/// Sends a request and returns the status line and body. For tests,
/// examples and small clients.
pub fn request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: &str,
) -> io::Result<(String, String)> {
    let mut stream = TcpStream::connect(addr)?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    let (head, body) = response.split_once("\r\n\r\n").unwrap_or((&response, ""));
    let status = head.lines().next().unwrap_or("").to_string();
    Ok((status, body.to_string()))
}

pub fn get(addr: SocketAddr, path: &str) -> io::Result<(String, String)> {
    request(addr, "GET", path, "")
}

pub fn post(addr: SocketAddr, path: &str, body: &str) -> io::Result<(String, String)> {
    request(addr, "POST", path, body)
}
