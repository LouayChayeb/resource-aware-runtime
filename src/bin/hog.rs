//! A misbehaving program for testing process limits.
//!
//!   hog --reserve 1024   reserve 1 GiB of address space without touching it
//!   hog --mem 300        allocate and touch 300 MiB, then exit
//!   hog --spin-ms 5000   burn CPU for 5 seconds
//!   hog --threads 2      ...on 2 cores at once (with --spin-ms)
//!   hog --sleep-ms 500   sleep, using no CPU
//!   hog --exit 3         exit with code 3
//!   hog --log F --tag T  append "start T <ns>" to F first and "end T <ns>" last
//!
//! Options can be combined and run in that order. Memory from --mem is held
//! until the program ends, so `--mem 500 --sleep-ms 2000` holds 500 MiB for
//! two seconds.

use std::hint::black_box;
use std::time::{Duration, Instant};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let value = |flag: &str| -> Option<u64> {
        let i = args.iter().position(|a| a == flag)?;
        Some(args.get(i + 1)?.parse().expect("expected a number"))
    };
    let text = |flag: &str| -> Option<&str> {
        let i = args.iter().position(|a| a == flag)?;
        args.get(i + 1).map(String::as_str)
    };
    // --log FILE --tag NAME: append "start NAME <ns>" now and "end NAME <ns>"
    // when done (one process, so a kill also stops the logging).
    let log = |what: &str| {
        if let (Some(file), Some(tag)) = (text("--log"), text("--tag")) {
            use std::io::Write;
            let ns = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(file)
                .expect("--log file");
            // One write per line, so lines from many processes don't mix.
            f.write_all(format!("{what} {tag} {ns}\n").as_bytes())
                .unwrap();
        }
    };
    log("start");

    // A zeroed allocation this big comes straight from mmap: address space
    // only, no RAM until written. Kept alive until the end of main.
    let reserved = value("--reserve").map(|mib| black_box(vec![0u8; (mib as usize) << 20]));
    if let Some(r) = &reserved {
        println!("reserved {} MiB", r.len() >> 20);
    }
    // Named `_held`, not `_`: a `_` binding would drop the memory at once.
    let _held = value("--mem").map(|mib| {
        let mut buffer = vec![0u8; (mib as usize) << 20];
        // Write one byte per page so the memory is really resident.
        for i in (0..buffer.len()).step_by(4096) {
            buffer[i] = 1;
        }
        println!("allocated {mib} MiB");
        black_box(buffer)
    });
    if let Some(ms) = value("--spin-ms") {
        let spin = move || {
            let start = Instant::now();
            let mut x = 0u64;
            while start.elapsed() < Duration::from_millis(ms) {
                x = black_box(x.wrapping_add(1));
            }
        };
        let threads = value("--threads").unwrap_or(1).max(1);
        let others: Vec<_> = (1..threads).map(|_| std::thread::spawn(spin)).collect();
        spin();
        for t in others {
            t.join().unwrap();
        }
        println!("spun {ms} ms on {threads} threads");
    }
    if let Some(ms) = value("--sleep-ms") {
        std::thread::sleep(Duration::from_millis(ms));
        println!("slept {ms} ms");
    }
    log("end");
    if let Some(code) = value("--exit") {
        std::process::exit(code as i32);
    }
}
