//! A misbehaving program for testing process limits.
//!
//!   hog --reserve 1024   reserve 1 GiB of address space without touching it
//!   hog --mem 300        allocate and touch 300 MiB, then exit
//!   hog --spin-ms 5000   burn CPU for 5 seconds
//!   hog --sleep-ms 500   sleep, using no CPU
//!   hog --exit 3         exit with code 3
//!
//! Options can be combined and run in that order.

use std::hint::black_box;
use std::time::{Duration, Instant};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let value = |flag: &str| -> Option<u64> {
        let i = args.iter().position(|a| a == flag)?;
        Some(args.get(i + 1)?.parse().expect("expected a number"))
    };

    // A zeroed allocation this big comes straight from mmap: address space
    // only, no RAM until written. Kept alive until the end of main.
    let reserved = value("--reserve").map(|mib| black_box(vec![0u8; (mib as usize) << 20]));
    if let Some(r) = &reserved {
        println!("reserved {} MiB", r.len() >> 20);
    }
    if let Some(mib) = value("--mem") {
        let mut buffer = vec![0u8; (mib as usize) << 20];
        // Write one byte per page so the memory is really resident.
        for i in (0..buffer.len()).step_by(4096) {
            buffer[i] = 1;
        }
        black_box(&buffer);
        println!("allocated {mib} MiB");
    }
    if let Some(ms) = value("--spin-ms") {
        let start = Instant::now();
        let mut x = 0u64;
        while start.elapsed() < Duration::from_millis(ms) {
            x = black_box(x.wrapping_add(1));
        }
        println!("spun {ms} ms");
    }
    if let Some(ms) = value("--sleep-ms") {
        std::thread::sleep(Duration::from_millis(ms));
        println!("slept {ms} ms");
    }
    if let Some(code) = value("--exit") {
        std::process::exit(code as i32);
    }
}
