//! Concurrent durable-write benchmark. See docs/performance.md.

use std::{env, io, path::Path, sync::Barrier, thread, time::Instant};

use minidb::{MiniDB, Options, Result};

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let [directory, writers, operations] = args.as_slice() else {
        return Err(io::Error::other("usage: group_commit DIRECTORY WRITERS OPERATIONS").into());
    };
    let writers: usize = writers.to_string_lossy().parse()?;
    let operations: usize = operations.to_string_lossy().parse()?;
    if writers == 0 || operations == 0 || !operations.is_multiple_of(writers) {
        return Err(io::Error::other("OPERATIONS must be a positive multiple of WRITERS").into());
    }
    let directory = Path::new(directory);
    if directory.exists() {
        return Err(io::Error::other("DIRECTORY must be a fresh database path").into());
    }

    let db = MiniDB::open_with_flush_threshold(directory, Options::default(), usize::MAX)?;
    let per_writer = operations / writers;
    let ready = Barrier::new(writers + 1);
    let start = Barrier::new(writers + 1);
    let value = [0x5a; 512];
    let (wall, mut latencies) = thread::scope(|scope| -> Result<_> {
        let threads = (0..writers)
            .map(|writer| {
                let db = &db;
                let ready = &ready;
                let start = &start;
                scope.spawn(move || -> Result<_> {
                    let mut latencies = Vec::with_capacity(per_writer);
                    ready.wait();
                    start.wait();
                    for i in writer * per_writer..(writer + 1) * per_writer {
                        let key = (i as u64).to_le_bytes();
                        let call = Instant::now();
                        db.put(&key, &value)?;
                        latencies.push(call.elapsed().as_secs_f64() * 1e6);
                    }
                    Ok((Instant::now(), latencies))
                })
            })
            .collect::<Vec<_>>();

        let mut latencies = Vec::with_capacity(operations);
        ready.wait();
        let began = Instant::now();
        start.wait();
        let mut finished = began;
        for writer in threads {
            let (done, mut samples) = writer.join().expect("benchmark writer panicked")?;
            finished = finished.max(done);
            latencies.append(&mut samples);
        }
        Ok((finished.duration_since(began).as_secs_f64(), latencies))
    })?;

    for index in 0..operations {
        let key = (index as u64).to_le_bytes();
        if db.get(&key)?.as_deref() != Some(value.as_slice()) {
            return Err(io::Error::other("an acknowledged write was missing").into());
        }
    }
    db.close()?;

    latencies.sort_unstable_by(f64::total_cmp);
    let percentile = |percent: usize| latencies[(operations * percent).div_ceil(100) - 1];
    println!(
        "{writers}\t{operations}\t{:.3}\t{:.3}\t{:.3}",
        operations as f64 / wall,
        percentile(50),
        percentile(99),
    );
    Ok(())
}
