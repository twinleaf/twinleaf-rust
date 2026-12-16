/// The tests of proxies and layouts served in this process, which a turmoil build leaves out.
#[cfg(not(turmoil))]
mod bench;
pub(crate) mod fixtures;
#[cfg(all(test, turmoil))]
mod turmoil;

use super::{answers_on_retry, named_by, Proxy, LOOPBACK_CONNECT_TIMEOUT};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A proxy can be shared between threads.
const _: fn() = || {
    fn shareable<T: Send + Sync>() {}
    shareable::<Proxy>();
};

/// `TWINLEAF_PROXY` names a proxy, and an empty variable names none.
#[test]
fn the_variable_names_a_proxy_unless_it_is_empty() {
    let url = "tcp://127.0.0.1:2".to_string();
    assert_eq!(named_by(Some(url.clone())), Some(url));
    assert_eq!(named_by(Some(String::new())), None);
    assert_eq!(named_by(None), None);
}

/// A connect the machine stalls past the first try is given longer on a
/// second, which a running proxy then answers.
#[tokio::test(start_paused = true)]
async fn a_connect_that_times_out_once_answers_on_its_second_try() {
    let tries = AtomicUsize::new(0);
    let started = tokio::time::Instant::now();

    let answered = answers_on_retry(|| {
        let stalled = tries.fetch_add(1, Ordering::Relaxed) == 0;
        async move {
            if stalled {
                std::future::pending::<()>().await;
            }
            io::Result::Ok(())
        }
    })
    .await;

    assert!(answered);
    assert_eq!(tries.into_inner(), 2);
    assert_eq!(started.elapsed(), LOOPBACK_CONNECT_TIMEOUT);
}

#[tokio::test(start_paused = true)]
async fn a_refused_connect_is_not_tried_again() {
    let tries = AtomicUsize::new(0);

    let answered = answers_on_retry(|| {
        tries.fetch_add(1, Ordering::Relaxed);
        async { io::Result::<()>::Err(io::ErrorKind::ConnectionRefused.into()) }
    })
    .await;

    assert!(!answered);
    assert_eq!(tries.into_inner(), 1);
}
