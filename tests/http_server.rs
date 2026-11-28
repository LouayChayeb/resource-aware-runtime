//! The tiny HTTP server's limits: slow clients can't take it over.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use runtime::measure::http::{HttpServer, Response, ServerLimits, get};

fn hello(limits: ServerLimits) -> HttpServer {
    HttpServer::start_with("127.0.0.1:0", limits, |_| Response::text(200, "hi\n")).unwrap()
}

/// A connection that has sent part of a request and then stalls.
fn stalled(addr: SocketAddr) -> TcpStream {
    let mut s = TcpStream::connect(addr).unwrap();
    s.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n").unwrap();
    s
}

fn answer(mut s: TcpStream) -> String {
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    out
}

#[test]
fn a_stalled_client_does_not_block_other_requests() {
    let server = hello(ServerLimits::default());
    let _stalled = stalled(server.addr());
    thread::sleep(Duration::from_millis(50)); // let a thread pick it up
    let start = Instant::now();
    let (status, body) = get(server.addr(), "/").unwrap();
    assert_eq!(
        (status.as_str(), body.as_str()),
        ("HTTP/1.1 200 OK", "hi\n")
    );
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "answered in {:?}",
        start.elapsed()
    );
}

#[test]
fn a_client_trickling_its_request_is_cut_off_at_the_deadline() {
    let server = hello(ServerLimits {
        request_deadline: Duration::from_millis(300),
        ..ServerLimits::default()
    });
    let s = stalled(server.addr());
    let start = Instant::now();
    // One header byte every 100 ms: each read succeeds, so only a deadline
    // for the whole request ends it.
    let trickle = {
        let mut s = s.try_clone().unwrap();
        thread::spawn(move || {
            for _ in 0..30 {
                if s.write_all(b"X").is_err() {
                    return;
                }
                thread::sleep(Duration::from_millis(100));
            }
        })
    };
    let head = answer(s.try_clone().unwrap()); // the server answers, then closes
    let elapsed = start.elapsed();
    assert!(head.starts_with("HTTP/1.1 408 Request Timeout"), "{head}");
    assert!(
        elapsed >= Duration::from_millis(250) && elapsed < Duration::from_millis(1500),
        "cut off after {elapsed:?}"
    );
    drop(s);
    trickle.join().unwrap();
}

#[test]
fn when_every_thread_is_busy_and_the_backlog_is_full_new_connections_get_503() {
    let server = hello(ServerLimits {
        threads: 1,
        backlog: 1,
        request_deadline: Duration::from_secs(3),
    });
    let addr = server.addr();
    let busy = stalled(addr); // taken by the only thread
    thread::sleep(Duration::from_millis(100));
    let waiting = stalled(addr); // in the backlog
    thread::sleep(Duration::from_millis(100));

    let start = Instant::now();
    let refused = answer(stalled(addr));
    assert!(
        refused.starts_with("HTTP/1.1 503 Service Unavailable"),
        "{refused}"
    );
    assert!(refused.contains("Retry-After: 1\r\n"), "{refused}");
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "refused at once, not after the deadline: {:?}",
        start.elapsed()
    );

    // Finishing the stalled requests frees the server again.
    for mut s in [busy, waiting] {
        s.write_all(b"\r\n").unwrap();
        assert!(answer(s).starts_with("HTTP/1.1 200 OK"));
    }
    assert_eq!(get(addr, "/").unwrap().0, "HTTP/1.1 200 OK");
}

#[test]
fn a_body_over_the_limit_is_refused_without_reading_it() {
    let server = hello(ServerLimits::default());
    let mut s = TcpStream::connect(server.addr()).unwrap();
    s.write_all(b"POST / HTTP/1.1\r\nContent-Length: 999999999\r\n\r\n")
        .unwrap();
    assert!(answer(s).starts_with("HTTP/1.1 413 Payload Too Large"));
}
