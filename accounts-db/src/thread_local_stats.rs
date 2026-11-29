use {
    std::{
        array,
        sync::{
            Mutex,
            atomic::{AtomicU64, Ordering},
        },
    },
    thread_local::ThreadLocal,
};

#[derive(Debug)]
pub(crate) struct ThreadLocalStats<const N: usize> {
    workers: ThreadLocal<WorkerStats<N>>,
    reported: Mutex<[u64; N]>,
}

// Isolate each worker's writes from other workers and the container's metadata.
#[repr(align(128))]
#[derive(Debug)]
struct WorkerStats<const N: usize>([AtomicU64; N]);

impl<const N: usize> Default for WorkerStats<N> {
    fn default() -> Self {
        Self(array::from_fn(|_| AtomicU64::new(0)))
    }
}

impl<const N: usize> Default for ThreadLocalStats<N> {
    fn default() -> Self {
        Self {
            workers: ThreadLocal::new(),
            reported: Mutex::new([0; N]),
        }
    }
}

impl<const N: usize> ThreadLocalStats<N> {
    #[inline]
    pub(crate) fn add(&self, index: usize, value: u64) {
        let counter = &self.workers.get_or_default().0[index];
        // Only the owning worker writes this counter. Reporters read cumulative
        // values, so reporting cannot race with an increment and lose updates.
        counter.store(
            counter.load(Ordering::Relaxed).wrapping_add(value),
            Ordering::Relaxed,
        );
    }

    pub(crate) fn get_and_reset(&self) -> [u64; N] {
        let mut reported = self.reported.lock().expect("stats reporter lock poisoned");
        let mut totals = [0u64; N];
        for worker in &self.workers {
            for (total, counter) in totals.iter_mut().zip(&worker.0) {
                *total = total.wrapping_add(counter.load(Ordering::Relaxed));
            }
        }
        let delta = array::from_fn(|index| totals[index].wrapping_sub(reported[index]));
        *reported = totals;
        delta
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::{
            sync::{Arc, Barrier},
            thread,
        },
    };

    #[test]
    fn test_reports_concurrent_workers_without_losing_updates() {
        const WORKERS: usize = 8;
        const UPDATES: u64 = 100_000;
        let stats = ThreadLocalStats::<2>::default();
        let barrier = Barrier::new(WORKERS + 1);
        let mut reported = [0; 2];
        thread::scope(|scope| {
            let workers = (0..WORKERS)
                .map(|_| {
                    scope.spawn(|| {
                        stats.add(0, 0);
                        barrier.wait();
                        for _ in 0..UPDATES {
                            stats.add(0, 1);
                            stats.add(1, 3);
                        }
                    })
                })
                .collect::<Vec<_>>();
            barrier.wait();
            while workers.iter().any(|worker| !worker.is_finished()) {
                for (total, delta) in reported.iter_mut().zip(stats.get_and_reset()) {
                    *total += delta;
                }
                thread::yield_now();
            }
        });
        for (total, delta) in reported.iter_mut().zip(stats.get_and_reset()) {
            *total += delta;
        }
        assert_eq!(
            reported,
            [WORKERS as u64 * UPDATES, WORKERS as u64 * UPDATES * 3]
        );
        assert_eq!(stats.get_and_reset(), [0; 2]);
        assert_eq!(stats.workers.iter().count(), WORKERS);
        assert!(
            stats
                .workers
                .iter()
                .all(|worker| (worker as *const _ as usize).is_multiple_of(128))
        );
    }

    #[test]
    fn test_retains_exited_workers_and_separates_instances() {
        let stats = Arc::new(ThreadLocalStats::<1>::default());
        for _ in 0..16 {
            let stats = Arc::clone(&stats);
            thread::spawn(move || stats.add(0, 5)).join().unwrap();
        }
        assert_eq!(stats.get_and_reset(), [80]);
        let other = ThreadLocalStats::<1>::default();
        other.add(0, 9);
        assert_eq!(stats.get_and_reset(), [0]);
        assert_eq!(other.get_and_reset(), [9]);
    }

    #[test]
    fn test_counter_wraparound() {
        let stats = ThreadLocalStats::<1>::default();
        stats.add(0, u64::MAX - 2);
        assert_eq!(stats.get_and_reset(), [u64::MAX - 2]);
        stats.add(0, 5);
        assert_eq!(stats.get_and_reset(), [5]);
    }
}
