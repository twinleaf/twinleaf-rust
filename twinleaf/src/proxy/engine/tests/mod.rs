//! The engine between simulated devices and its clients, in virtual time and with no network.
//!
//! A run is a list of [`Step`]s. Clients come, watch, call and leave, devices change settings,
//! change their table and restart, and the link loses, repeats, delays and refuses. Whenever the
//! engine did something, each client takes what is queued for it, and the [`World`] holds it
//! against what the devices are and what came up the link. At the end the link is mended.
//!
//! 1. A client hears each packet that its mounts show, once and in order, right after what the
//!    packet changes. One that left is told nothing.
//! 2. Metadata is told as soon as it is whole, never of an older session, and is gone once the
//!    link forgets the device. A sample is read by the records of the session that took it.
//! 3. Presence is what the device and its link said last, with the moment and the cause of a
//!    loss. The routes told are those heard.
//! 4. An announced setting is told once, ahead of its packet and under the table it belongs to.
//! 5. A table is one its device had. The settings under it are every value the device keeps, as of
//!    the end of a commit, and never go back.
//! 6. A call has one answer. One that sets a value comes after the settings that hold it, or fails
//!    as unknown when its time is up, the device connects again or its last watch ends.
//! 7. Nothing is asked for that no one watches, of a device not heard yet, or twice at once.
//! 8. What failed is asked again on a backoff, neither sooner nor later. A table loads again only
//!    for a reason.
//! 9. Once the link is mended, a client holds what the devices hold.

use super::*;
use proptest::prelude::*;
use proptest::test_runner::RngSeed;
use world::{Fault, Step, World, NAMES, PLACES, ROUTES};

mod world;

/// Runs `steps` on a layout of `seed` over a link that takes `latency` milliseconds, and returns
/// which of the cases that the laws are about came up.
fn run(seed: u64, latency: u64, steps: &[Step]) -> BTreeSet<&'static str> {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_all().start_paused(true).build().unwrap();
    runtime.block_on(async {
        let mut world = World::new(seed, latency);
        for step in steps {
            world.take(step).await;
        }
        world.finish().await
    })
}

/// Any steps, after a client came and watches one of the devices.
fn steps() -> impl Strategy<Value = Vec<Step>> {
    use {Fault::*, LinkStatus::*, Step::*};
    let at = || prop::sample::select(&ROUTES[..]);
    let device = || prop::sample::select(&ROUTES[..3]);
    let name = || prop::sample::select(&NAMES[..]);
    let millis = || prop_oneof![1..100u64, 100..5000u64];
    let status = vec![SensorDisconnected, FailedToConnect, Stopped, Unknown(9)];
    let status = prop::option::of(prop::sample::select(status));
    let fault = prop::sample::select(vec![Loss, Twice, GiveUp, Blank, Without]);
    let step = prop_oneof![
        1 => (0..PLACES.len()).prop_map(Open),
        1 => (0..3usize).prop_map(Close),
        5 => (0..3usize, at(), any::<bool>()).prop_map(|(nth, at, table)| Watch(nth, at, table)),
        2 => (0..3usize, 0..6usize).prop_map(|(nth, watch)| Unwatch(nth, watch)),
        9 => (device(), name(), prop::option::weighted(0.7, 0..3usize))
            .prop_map(|(at, name, by)| Ask(at, name, by)),
        3 => (at(), status, millis(), any::<bool>()).prop_map(|(at, status, millis, back)| {
            // A link that is down says when it is back.
            Cut(at, status, millis, back || at == "/" && status.is_some())
        }),
        1 => (1..5000u64).prop_map(Late),
        4 => (fault, 1..8usize).prop_map(|(fault, count)| Fail(fault, count)),
        1 => at().prop_map(Stray),
        9 => millis().prop_map(Wait),
    ];
    let first = (0..PLACES.len(), device(), any::<bool>());
    (first, prop::collection::vec(step, 1..40)).prop_map(|((place, at, table), mut steps)| {
        steps.splice(0..0, [Open(place), Watch(0, at, table)]);
        steps
    })
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 100,
        rng_seed: RngSeed::Fixed(1),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn whatever_happens_every_client_is_told_what_the_devices_say(
        seed in 1..1000u64,
        latency in 1..20u64,
        steps in steps(),
    ) {
        run(seed, latency, &steps);
    }
}

/// Each case that the laws are about comes up in a run of its own, after a client came and has the
/// table of a device.
#[test]
fn each_case_that_the_laws_are_about_comes_up() {
    use {Fault::*, LinkStatus::*, Step::*};
    const AT: &str = "/1";
    let client = |name| Ask(AT, name, Some(0));
    let device = |name| Ask(AT, name, None);
    let [one, two] = [device("test.amplitude"), device("load.current")];
    let [unlock, lock, watch] = [
        device("dev.priv"),
        device("dev.priv.lock"),
        Watch(0, AT, false),
    ];
    let deep = |table| Watch(0, "/1/0", table);
    let [stop, fail] = [Stopped, FailedToConnect].map(|of| Cut(AT, Some(of), 1, true));
    let [miss, vain] = [Fail(Loss, 1), Fail(GiveUp, 1)];
    let cut = |millis| Cut(AT, None, millis, false);
    let [reboot, read] = [device("dev.reboot"), client("rpc.hash")];
    let below = Cut(AT, Some(SensorDisconnected), 1, false);
    let silent = Cut("/1/0", None, 4000, false);
    let table = Watch(0, AT, true);
    let runs = [
        // An announcement is missed, by which a commit is cut short.
        vec![Fail(Loss, 2), two, one],
        vec![Fail(Loss, 2), client("load.current")],
        // The read of the settings that it takes is given up on. Nothing is announced after, or a
        // client asks before the next read, or a value of it comes in the middle of the next.
        vec![miss, two, vain],
        vec![cut(3100), Wait(3400), miss, one, vain, Wait(200), read],
        vec![miss, one, Wait(107), Late(67), vain, Wait(2), Late(9), two],
        // A table is watched ahead of its settings.
        vec![unlock, Wait(38), table],
        // The hash of another table is lost, and a read of the settings shows it.
        vec![Fail(Loss, 9), unlock, Wait(5), Fail(Loss, 0)],
        vec![watch, unlock, cut(1), lock, Wait(2)],
        // Another table is announced while the settings are read, of a table that a client had and
        // of one that loads for the first time.
        vec![watch, unlock, Wait(40), lock],
        vec![
            deep(false),
            Ask("/1/0", "dev.priv", None),
            deep(true),
            Wait(75),
            Ask("/1/0", "dev.priv.lock", None),
        ],
        // A client comes while a device below is lost, and one while the link is.
        vec![below, Wait(2), Open(0)],
        vec![Ask("/", "dev.reboot", None), Wait(2), Open(0)],
        // The link loses a device that was never heard, and one that is lost.
        vec![Watch(0, "/2", false), Cut("/2", Some(Stopped), 1, false)],
        vec![fail, stop],
        // Metadata fails twice in a row, and a refusal of it comes too late to count.
        vec![Wait(110), Fail(Blank, 2), watch, stop],
        vec![
            Wait(110),
            Fail(Without, 1),
            watch,
            stop,
            Late(50),
            Wait(3),
            stop,
        ],
        // A table is watched again soon, loads again as it failed, and as its session is over.
        vec![silent, Wait(2900), Unwatch(0, 0), Wait(300), table],
        vec![unlock, client("load.current"), vain],
        vec![Fail(Loss, 3), reboot, unlock],
        // A reply does not wait for the count of a session that is over, as the device or its link
        // tells.
        vec![one, cut(3450), reboot, Wait(3460), Stray(AT), read],
        vec![
            one,
            Wait(80),
            Ask("/", "dev.reboot", None),
            Wait(21),
            client("dev.reboot"),
        ],
        // One that is held goes with the settings, or fails as its device connects again, as its
        // last watch ends or as its time is up.
        vec![unlock, client("load.current"), two],
        vec![unlock, client("dev.reboot")],
        vec![client("dev.priv"), cut(600), Unwatch(0, 0)],
        vec![client("dev.priv"), cut(2000)],
    ];
    let mut met = BTreeSet::new();
    for steps in &runs {
        let first = [Open(0), table, Wait(100)];
        met.extend(run(1, 1, &[&first[..], steps, &[Wait(4000)]].concat()));
    }
    assert_eq!(met.len(), 17, "only these came up: {met:?}");
}
