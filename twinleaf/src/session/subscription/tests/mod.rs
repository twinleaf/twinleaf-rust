#[cfg(all(test, shuttle))]
mod shuttle;

use crate::proto::DeviceRoute;
use crate::session::subscription::{End, RecvError, Scope, Sink};
use std::time::{Duration, Instant};

/// Each way to receive gives the next entry, a blocking one inside a runtime
/// too, where tokio's own would panic. A passed deadline sheds nothing, and
/// goes ahead of what is queued, so a full queue holds no reader past it.
#[tokio::test]
async fn each_way_to_receive_gives_the_next_entry() {
    let (mut sink, items) = Sink::new(4, Scope::point(DeviceRoute::root()));
    assert!((1..=5).all(|item| sink.lane.send(item)));
    let wait = Duration::from_secs(5);
    assert_eq!(items.recv_deadline(Instant::now()), Err(RecvError::Timeout));
    assert_eq!(items.recv(), Ok(1));
    assert_eq!(items.recv_timeout(wait), Ok(2));
    assert_eq!(items.recv_deadline(Instant::now() + wait), Ok(3));
    assert_eq!(items.recv_async().await, Ok(4));
    assert_eq!(items.try_recv(), Ok(None));
    assert_eq!(items.recv_timeout(Duration::ZERO), Err(RecvError::Timeout));
    let ends = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        sink.lane.end(End::Stopped);
    });
    assert_eq!(items.recv(), Err(RecvError::Lagged(1)));
    assert_eq!(items.recv(), Err(RecvError::Stopped));
    ends.join().unwrap();
}

/// A reader of a latest-value lane that fell behind skips to the newest item
/// and is not told it lagged. The lane holds an end of its own queue, and
/// still says when the reader is gone.
#[test]
fn a_latest_value_reader_skips_to_the_newest_item() {
    let (mut sink, items) = Sink::latest(Scope::point(DeviceRoute::root()));
    for newest in [5, 6] {
        assert!((1..=newest).all(|item| sink.lane.send(item)));
        assert_eq!(items.recv(), Ok(newest));
        assert_eq!(items.try_recv(), Ok(None));
    }
    drop(items);
    assert!(!sink.lane.send(7));
}
