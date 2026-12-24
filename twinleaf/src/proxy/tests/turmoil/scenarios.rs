//! Scenarios of a device, the proxy and an app, each run with every seed.

use super::*;

/// The device behind a hub, which never sends its metadata, goes quiet
/// while the proxy waits to ask for it again, and the link stays up. The
/// proxy goes on idling for the next 60 s. No task spins, as
/// [`polls`] fails a run in which one does, and the
/// hosts' tasks are polled fewer times than those 60 s have ticks of 1 ms,
/// so none wakes on every tick.
#[test]
fn a_hub_child_lost_while_its_metadata_is_retried_leaves_the_proxy_idle() {
    const IDLE: Duration = Duration::from_secs(60);
    each_seed(|seed| {
        let world = Arc::new(World::default());
        world.withheld.store(true, Ordering::SeqCst);
        world.child.store(true, Ordering::SeqCst);
        let mut sim = simulation(&world, seed);
        let app = world.clone();
        sim.client("app", async move {
            let connection = open(&app).await?;
            let child = connection.device(child());
            let presence = child.presence_updates();
            let _metadata = child.metadata_updates();
            wait_for(&presence, Duration::from_secs(10), alive).await;
            sleep(Duration::from_secs(5)).await;
            app.silence_child(true);
            wait_for(&presence, Duration::from_secs(10), lost).await;
            app.reach(1);
            sleep(IDLE).await;
            drop(connection);
            Ok(())
        });
        step_until(&mut sim, &world, 1);
        let before = polls();
        run_to_end(&mut sim, seed);
        let polls = polls() - before;
        let ticks = IDLE.as_millis() as u64;
        assert!(
            polls < ticks,
            "the tasks were polled {polls} times in {ticks} ticks"
        );
    });
}

/// An app that stops reading while its device announces more settings than
/// the proxy queues for it hears each change in order or how many it missed
/// in their place, then the settings as of the last, on the same connection.
#[test]
fn an_app_behind_on_announcements_hears_how_many_it_missed() {
    const BURST: u16 = 24_000;
    each_seed(|seed| {
        let world = Arc::new(World::default());
        let mut sim = simulation(&world, seed);
        sim.set_max_message_latency(Duration::from_millis(1));
        let opening = world.clone();
        sim.client("app", async move {
            let connection = open(&opening).await?;
            let device = connection.device(DeviceRoute::root());
            let (changes, settings) = (device.setting_changes(), device.settings_updates());
            let first = loop {
                let read = timeout(Duration::from_secs(20), settings.recv_async()).await;
                if let Some(version) = read.expect("the settings are read in time")?.version() {
                    break version;
                }
            };
            let last = first + u32::from(BURST);
            let stall = async {
                ::turmoil::hold("app", "proxy");
                (opening.device).ask(
                    DeviceRoute::root(),
                    "test.burst",
                    &u32::from(BURST).to_le_bytes(),
                );
                sleep(Duration::from_millis(1500)).await;
                ::turmoil::release("app", "proxy");
            };
            let heard = async {
                let (mut next, mut missed) = (first + 1, 0);
                while next <= last {
                    match changes.recv_async().await {
                        Ok(change) if change.seq == Some(next) => next += 1,
                        Ok(change) if change.seq.is_some_and(|seq| seq <= first) => {}
                        Ok(change) => panic!("{:?} heard where {next} was due", change.seq),
                        Err(RecvError::Lagged(skipped)) => {
                            next += skipped as u32;
                            missed += skipped;
                        }
                        Err(ended) => return Err(ended),
                    }
                }
                Ok(missed)
            };
            let ((), missed) = tokio::join!(stall, heard);
            assert!(missed? > 0, "the app never fell behind");
            let caught_up = async {
                while settings.recv_async().await?.version() != Some(last) {}
                Ok::<_, RecvError>(())
            };
            timeout(Duration::from_secs(5), caught_up)
                .await
                .expect("the settings catch up")?;
            Ok(())
        });
        sim.run().expect("the scenario");
    });
}

/// Once the proxy follows a device's settings and a write of a setting
/// returns, a receiver of the settings opened before it holds the commit the
/// device announced ahead of the reply, without waiting for it. Each write
/// moves the setting and a view in one commit.
#[test]
fn a_write_returns_once_the_settings_hold_its_commit() {
    const WRITES: u16 = 200;
    each_seed(|seed| {
        let world = Arc::new(World::default());
        let mut sim = simulation(&world, seed);
        let opening = world.clone();
        sim.client("app", async move {
            let connection = open(&opening).await?;
            let device = connection.device(DeviceRoute::root());
            let settings = device.settings_updates();
            let mut held = loop {
                let read = timeout(Duration::from_secs(20), settings.recv_async()).await;
                let read = read.expect("the settings are read in time")?;
                if read.version().is_some() {
                    break read;
                }
            };
            let mut stale = Vec::new();
            for write in 0..WRITES {
                let current = f32::from(write % 100 + 1).to_le_bytes();
                let power = (f32::from_le_bytes(current).powi(2) * 20.0 / 1000.0).to_le_bytes();
                let written = device.submit("load.current", &current).await?;
                assert_eq!(written, current);
                while let Some(read) = settings.try_recv()? {
                    held = read;
                }
                let shown = (held.get("load.current"), held.get("load.power"));
                if shown != (Some(&current[..]), Some(&power[..])) {
                    stale.push(write);
                }
            }
            assert!(
                stale.is_empty(),
                "{} of {WRITES} writes returned ahead of their commit: {stale:?}",
                stale.len()
            );
            Ok(())
        });
        sim.run().expect("the scenario");
    });
}

/// The proxy answers an app's calls while its device sends packets faster than
/// the proxy handles them. The device sends one each millisecond besides its
/// heartbeats and replies, and the work of each takes the proxy a millisecond.
#[test]
fn a_call_is_answered_while_the_device_sends_more_than_the_proxy_handles() {
    const OVERLOAD: Duration = Duration::from_secs(2);
    each_seed(|seed| {
        let world = Arc::new(World::default());
        world.rate.store(1000, Ordering::SeqCst);
        let mut sim = simulation(&world, seed);
        sim.set_max_message_latency(Duration::from_millis(1));
        let opening = world.clone();
        sim.client("app", async move {
            let connection = open(&opening).await?;
            let device = connection.device(DeviceRoute::root());
            packets_take(Duration::from_millis(1));
            let began = Instant::now();
            while began.elapsed() < OVERLOAD {
                device.submit("dev.name", &[]).await?;
            }
            Ok(())
        });
        run_to_end(&mut sim, seed);
    });
}
