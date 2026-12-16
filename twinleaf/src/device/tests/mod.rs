#[cfg(not(turmoil))]
mod bench;
#[cfg(not(turmoil))]
pub(crate) mod fixtures;
/// The tests that run over the system's sockets.
#[cfg(all(sockets, not(turmoil), not(shuttle)))]
mod sockets;
mod tables;

use std::sync::Mutex;

/// Held by each test that sets the variables a proxy is found or started by,
/// such as `TWINLEAF_PROXY`, `TWINLEAF_TIO` and `TWINLEAF_RUNTIME_DIR`. Every
/// test in the process shares them.
pub(crate) static ENVIRONMENT: Mutex<()> = Mutex::new(());
