//! How a suite of generated cases draws and runs them, and the variables of
//! the environment that steer it.

use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

/// How many times a failing case is shrunk unless
/// `TWINLEAF_TURMOIL_SHRINKS` says.
const SHRINKS: u32 = 64;

/// The seeds of the cases a run takes, those `TWINLEAF_TURMOIL_CASE` lists
/// with commas between when it is set, and otherwise 1 to
/// `TWINLEAF_TURMOIL_CASES`, or to `cases`.
pub(super) fn case_seeds(cases: u64) -> Vec<u64> {
    if let Ok(seeds) = std::env::var("TWINLEAF_TURMOIL_CASE") {
        return seeds
            .split(',')
            .map(|seed| seed.trim().parse().expect("a seed"))
            .collect();
    }
    let cases = std::env::var("TWINLEAF_TURMOIL_CASES")
        .map_or(cases, |cases| cases.parse().expect("a count"));
    (1..=cases).collect()
}

/// How many times a failing case is shrunk.
pub(super) fn shrinks() -> u32 {
    std::env::var("TWINLEAF_TURMOIL_SHRINKS")
        .map_or(SHRINKS, |shrinks| shrinks.parse().expect("a count"))
}

/// The generator of the case of `seed`, which draws the same case each
/// time.
pub(super) fn runner(seed: u64, shrinks: u32) -> TestRunner {
    let mut bytes = [0u8; 32];
    bytes[..8].copy_from_slice(&seed.to_le_bytes());
    let config = Config {
        cases: 1,
        failure_persistence: None,
        max_shrink_iters: shrinks,
        ..Config::default()
    };
    TestRunner::new_with_rng(config, TestRng::from_seed(RngAlgorithm::ChaCha, &bytes))
}

/// Runs `case` with each of `seeds` until one fails, or with all of them
/// if `all`, and returns the seeds that failed in order, each with its
/// failure. Cases run on one thread per core, or as many as
/// `TWINLEAF_TURMOIL_THREADS` says, each with a simulation of its own.
pub(super) fn on_threads(
    seeds: &[u64],
    all: bool,
    case: impl Fn(u64) -> Option<String> + Sync,
) -> Vec<(u64, String)> {
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    let threads = std::env::var("TWINLEAF_TURMOIL_THREADS")
        .map_or(cores, |threads| threads.parse().expect("a count"));
    let failed = Mutex::new(Vec::new());
    let (next, stop) = (AtomicUsize::new(0), AtomicBool::new(false));
    std::thread::scope(|scope| {
        for _ in 0..threads.min(seeds.len()) {
            scope.spawn(|| {
                while !stop.load(Ordering::SeqCst) {
                    let Some(&seed) = seeds.get(next.fetch_add(1, Ordering::SeqCst)) else {
                        break;
                    };
                    if let Some(failure) = case(seed) {
                        crate::chan::lock(&failed).push((seed, failure));
                        stop.store(!all, Ordering::SeqCst);
                    }
                }
            });
        }
    });
    let mut failed = failed.into_inner().expect("the failures");
    failed.sort();
    failed
}
