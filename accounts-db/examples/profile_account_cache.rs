//! Fixed-duration concurrent cache loads with periodic statistics reporting.
//! Usage: profile_account_cache WORKERS SECONDS hit|miss
//! Set PROFILE_CACHE_CPUS to a comma-separated CPU for each worker on Linux.
#![allow(clippy::arithmetic_side_effects)]

use {
    solana_account::AccountSharedData,
    solana_accounts_db::read_only_accounts_cache::ReadOnlyAccountsCache,
    solana_pubkey::Pubkey,
    std::{
        env, fs,
        hint::black_box,
        process::Command,
        sync::Barrier,
        thread,
        time::{Duration, Instant},
    },
};

fn pin_current_thread(cpu: usize) {
    let task = fs::read_link("/proc/thread-self").expect("read current thread ID");
    let output = Command::new("taskset")
        .args(["-pc", &cpu.to_string()])
        .arg(task.file_name().expect("thread ID"))
        .output()
        .expect("run taskset");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn main() {
    let mut args = env::args().skip(1);
    let workers = args
        .next()
        .expect("WORKERS")
        .parse::<usize>()
        .expect("worker count");
    let duration = Duration::from_secs(args.next().expect("SECONDS").parse().expect("duration"));
    let hits = match args.next().as_deref() {
        Some("hit") => true,
        Some("miss") => false,
        _ => panic!("expected hit or miss"),
    };
    assert!(workers > 0 && !duration.is_zero() && args.next().is_none());
    let cpus = env::var("PROFILE_CACHE_CPUS").ok().map(|cpus| {
        let cpus = cpus
            .split(',')
            .map(|cpu| cpu.parse::<usize>().expect("CPU number"))
            .collect::<Vec<_>>();
        assert_eq!(cpus.len(), workers, "one CPU per worker");
        cpus
    });

    let cache = ReadOnlyAccountsCache::new(usize::MAX, usize::MAX, 1, 1024);
    let keys = (0..workers)
        .map(|_| Pubkey::new_unique())
        .collect::<Vec<_>>();
    if hits {
        for key in &keys {
            cache.store(
                *key,
                0,
                AccountSharedData::new_with_data(1, vec![0; 32], &Pubkey::default()),
            );
        }
    }
    cache.get_and_reset_stats();
    let ready = Barrier::new(workers + 1);
    let start = Instant::now();
    let mut reported_hits = 0;
    let mut reported_misses = 0;
    let loads = thread::scope(|scope| {
        let handles = keys
            .iter()
            .enumerate()
            .map(|(worker, key)| {
                let cache = &cache;
                let ready = &ready;
                let cpus = cpus.as_ref();
                thread::Builder::new()
                    .name(format!("statsRead{worker:02}"))
                    .spawn_scoped(scope, move || {
                        if let Some(cpus) = cpus {
                            pin_current_thread(cpus[worker]);
                        }
                        // Register the worker before the measurement starts.
                        black_box(cache.load(key, |_| true));
                        ready.wait();
                        let deadline = Instant::now() + duration;
                        let mut loads = 1;
                        while Instant::now() < deadline {
                            for _ in 0..1024 {
                                black_box(cache.load(key, |_| true));
                            }
                            loads += 1024;
                        }
                        loads
                    })
                    .expect("spawn cache reader")
            })
            .collect::<Vec<_>>();
        ready.wait();
        while handles.iter().any(|handle| !handle.is_finished()) {
            thread::sleep(Duration::from_millis(100));
            let stats = cache.get_and_reset_stats();
            reported_hits += stats.hits;
            reported_misses += stats.misses;
        }
        handles
            .into_iter()
            .map(|handle| handle.join().expect("cache reader panicked"))
            .sum::<u64>()
    });
    let stats = cache.get_and_reset_stats();
    reported_hits += stats.hits;
    reported_misses += stats.misses;
    assert_eq!(reported_hits + reported_misses, loads);
    assert_eq!(reported_misses == 0, hits);
    println!(
        "workers={workers} hits={hits} seconds={:.3} loads={loads} loads_per_second={:.0} reported_hits={reported_hits} reported_misses={reported_misses}",
        start.elapsed().as_secs_f64(),
        loads as f64 / duration.as_secs_f64()
    );
}
