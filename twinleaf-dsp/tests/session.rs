//! Changing a spec while it runs: every change is a change to its text.

use twinleaf_dsp::run::{Emitted, RunError, RunOptions};
use twinleaf_dsp::session::{Session, SetError};

mod common;
use common::*;

const SPEC: &str = "\
# A filter with three knobs.
source a = /0/field @rate(500) @channels(x, y, z) @unit(nT)

param line : Hz = 60        [45 .. 65]   # the mains
param window = 10s
param edge : Hz = 40

out clean = a | notch(line) | lowpass(edge) | highpass(1 / window)
";

fn open() -> Session {
    Session::open(SPEC.to_owned(), RunOptions::default(), "the device").unwrap()
}

#[test]
fn setting_a_param_rewrites_its_literal_and_nothing_else() {
    let mut session = open();
    assert_eq!(session.revision(), 1);
    session.set_param("line", 55.0).unwrap();
    assert_eq!(session.source(), SPEC.replace("= 60 ", "= 55 "));
    assert_eq!(session.params()[0].value, 55.0);
    assert_eq!(session.revision(), 2);

    // A unit written on the number stays on it.
    session.set_param("window", 2.5).unwrap();
    assert!(session.source().contains("param window = 2.5s\n"));
    assert_eq!(session.params()[1].value, 2.5);
    assert_eq!(session.params()[1].unit.symbol(), "s");

    // Setting a param to what it already is changes nothing.
    session.set_param("line", 55.0).unwrap();
    assert_eq!(session.revision(), 3);
}

#[test]
fn a_value_the_spec_cannot_take_is_refused_and_changes_nothing() {
    let mut session = open();
    assert_eq!(
        session.set_param("line", 70.0),
        Err(SetError::OutOfRange {
            name: "line".into(),
            value: 70.0,
            low: 45.0,
            high: 65.0,
        })
    );
    assert_eq!(
        session.set_param("gain", 2.0),
        Err(SetError::Unknown("gain".into()))
    );
    assert!(matches!(
        session.set_param("edge", f64::NAN),
        Err(SetError::NotANumber { .. })
    ));
    // `edge` has no range of its own, but the signal it filters has a
    // Nyquist frequency, and the checker holds it to that.
    let refused = session.set_param("edge", 300.0).unwrap_err();
    assert_eq!(
        refused.to_string(),
        "`edge` cannot be 300: `f` of `lowpass` reaches the Nyquist frequency of its signal"
    );
    assert_eq!(session.source(), SPEC);
    assert_eq!(session.revision(), 1);
    // The message of a range error is the one a run gives for `--set`.
    assert_eq!(
        session.set_param("line", 70.0).unwrap_err().to_string(),
        "`line` cannot be 70: its range is 45 to 65"
    );
}

#[test]
fn a_spec_that_does_not_check_is_not_taken() {
    let mut session = open();
    let broken = SPEC.replace("lowpass(edge)", "lowpas(edge)");
    let diagnostics = session.replace(broken).unwrap_err();
    assert_eq!(diagnostics[0].code, Some("E0203"));
    assert_eq!(session.source(), SPEC);

    let wider = SPEC.replace("[45 .. 65]", "[40 .. 70]");
    session.replace(wider.clone()).unwrap();
    assert_eq!(session.source(), wider);
    session.set_param("line", 70.0).unwrap();
    assert_eq!(session.waiting_for(), ["/0/field"]);
    assert!(!session.is_running());
}

/// A gradiometer whose sources say everything of their streams.
const STATED: &str = "\
source a = /0/field @rate(1000) @channels(x, y, z) @unit(nT)
source b = /1/field @rate(500) @channels(x, y, z) @unit(nT)
param gain = 2
let fr = align(a | decimate(2), b)
out gradient = (fr.a - fr.b) * gain
";

/// The same, with each source leaving its stream to say it.
const NAMED: &str = "\
source a = /0/field
source b = /1/field
param gain = 2
let fr = align(a | decimate(2), b)
out gradient = (fr.a - fr.b) * gain
";

fn two_sensors(name: &str) -> Vec<twinleaf::data::SampleBatch> {
    batches(&record(
        name,
        &[
            Sensor::new("/0", FAST, first_sensor(2000, 1.0, 0.01)),
            Sensor::new("/1", SLOW, second_sensor(1000, 0.01)),
        ],
    ))
}

/// Everything a session makes of `batches`.
fn run(session: &mut Session, batches: &[twinleaf::data::SampleBatch]) -> Vec<Emitted> {
    let mut emitted = Vec::new();
    for batch in batches {
        session.offer(batch).unwrap();
        session.deliver().unwrap();
        emitted.extend(session.drain());
    }
    emitted
}

#[test]
fn a_source_takes_from_its_stream_what_it_does_not_state() {
    let batches = two_sensors("session-named");
    let mut stated = Session::open(STATED.to_owned(), RunOptions::default(), "the device").unwrap();
    let mut named = Session::open(NAMED.to_owned(), RunOptions::default(), "the device").unwrap();

    // Nothing has been seen, so nothing can be said of the text's streams.
    // It is taken all the same, and held.
    assert!(named.is_held());
    assert!(!named.is_running());
    assert_eq!(named.waiting_for(), ["/0/field", "/1/field"]);
    assert_eq!(named.params()[0].name, "gain");
    assert_eq!(named.revision(), 1);

    let expected = run(&mut stated, &batches);
    let made = run(&mut named, &batches);
    assert!(!named.is_held());
    assert!(named.is_running());
    assert!(named.waiting_for().is_empty());
    // It was checked against what the sensors said, and runs as the text
    // that states all of it runs, from the same sample on.
    let frames: usize = made.iter().map(|emitted| emitted.block.frames).sum();
    assert!(frames > 800, "{frames}");
    assert_eq!(made.len(), expected.len());
    for (made, expected) in made.iter().zip(&expected) {
        assert_eq!(made.block.first, expected.block.first);
        assert_eq!(made.block.data, expected.block.data);
        assert_eq!(made.block.channels, expected.block.channels);
    }
    let units: Vec<&str> = made[0]
        .block
        .channels
        .iter()
        .map(|channel| channel.unit.symbol())
        .collect();
    assert_eq!(units, ["nT", "nT", "nT"]);
}

#[test]
fn a_stream_that_never_appears_holds_the_text_and_says_which() {
    let batches = two_sensors("session-missing");
    let text = NAMED.replace("/1/field", "/1/feild");
    let mut session = Session::open(text, RunOptions::default(), "the device").unwrap();
    let made = run(&mut session, &batches);
    assert!(made.is_empty());
    assert!(session.is_held());
    assert_eq!(session.waiting_for(), ["/1/feild"]);

    // Its params are there to set while it waits, and setting one is still
    // a change of the text.
    session.set_param("gain", 3.0).unwrap();
    assert!(session.source().contains("param gain = 3\n"));
    assert!(session.is_held());

    // The text that names the stream there is runs on the next batch.
    session
        .replace(session.source().replace("/1/feild", "/1/field"))
        .unwrap();
    assert!(!session.is_held());
    let made = run(&mut session, &batches[..40]);
    assert!(session.is_running());
    assert!(!made.is_empty());
}

#[test]
fn a_running_graph_refuses_a_stream_that_is_not_there() {
    let batches = two_sensors("session-refuse");
    let mut session = Session::open(NAMED.to_owned(), RunOptions::default(), "the device").unwrap();
    run(&mut session, &batches[..40]);
    assert!(session.is_running());
    let revision = session.revision();

    let refused = session
        .replace(NAMED.replace("/1/field", "/1/aux"))
        .unwrap_err();
    assert_eq!(refused[0].code, Some("E0304"));
    assert_eq!(refused[0].message, "there is no stream `/1/aux` here");
    assert_eq!(session.source(), NAMED);
    assert_eq!(session.revision(), revision);
    assert!(session.is_running());

    // A text that reads what is there is taken.
    let one = "source a = /0/field/x\nout x = a * 2\n";
    session.replace(one.to_owned()).unwrap();
    assert_eq!(session.source(), one);
    // Two sensors have a `field`, so its name alone does not say which.
    let refused = session
        .replace("source a = field.x\nout x = a * 2\n".to_owned())
        .unwrap_err();
    assert_eq!(refused[0].code, Some("E0305"));
}

#[test]
fn what_is_wrong_once_a_stream_is_seen_is_said_then() {
    let batches = two_sensors("session-wrong");
    // Whether `a` has a channel `w` cannot be told until `a` is seen.
    let text = "source a = /0/field\nout w = a.w\n";
    let mut session = Session::open(text.to_owned(), RunOptions::default(), "the device").unwrap();
    assert!(session.is_held());
    let first = batches
        .iter()
        .position(|batch| batch.stream_key().route.to_string() == "/0")
        .unwrap();
    let Err(RunError::Spec(diagnostics)) = session.offer(&batches[first]) else {
        panic!("a text that does not check against its stream was not refused");
    };
    assert_eq!(diagnostics.len(), 1);
    assert_eq!(diagnostics[0].code, Some("E0420"));
    // It is said once. The text stays held until it is replaced.
    for batch in &batches[first + 1..first + 20] {
        session.offer(batch).unwrap();
    }
    assert!(session.is_held());
    assert!(!session.is_running());
    session
        .replace("source a = /0/field\nout w = a.x\n".to_owned())
        .unwrap();
    let made = run(&mut session, &batches[first + 20..first + 30]);
    assert!(!made.is_empty());
}

#[test]
fn a_stream_that_changes_rate_is_followed_where_the_rate_is_not_stated() {
    // One sensor, set to half its rate part way through.
    let fast = batches(&record(
        "session-fast",
        &[Sensor::new("/0", FAST, first_sensor(400, 1.0, 0.0))],
    ));
    let slow = batches(&record(
        "session-slow",
        &[Sensor::new("/0", SLOW, first_sensor(400, 1.0, 0.0))],
    ));
    let text = "source a = field\nout twice = a * 2\n";
    let mut session = Session::open(text.to_owned(), RunOptions::default(), "the device").unwrap();
    let made = run(&mut session, &fast);
    assert!(!made.is_empty());
    assert_eq!(session.outputs()[0].domain.rate, f64::from(FAST));
    let revision = session.revision();

    // The text says nothing of the rate, so it is checked against the new
    // one and carries on at it.
    let made = run(&mut session, &slow);
    assert!(!made.is_empty());
    assert!(session.is_running());
    assert_eq!(session.outputs()[0].domain.rate, f64::from(SLOW));
    assert_eq!(session.revision(), revision + 1);

    // A text that states the rate is held to it, as it always was.
    let stated = "source a = /0/field @rate(1000) @channels(x, y, z)\nout twice = a * 2\n";
    let mut session =
        Session::open(stated.to_owned(), RunOptions::default(), "the device").unwrap();
    run(&mut session, &fast);
    let Err(RunError::Spec(diagnostics)) = session.offer(&slow[0]) else {
        panic!("a rate other than the one stated was taken");
    };
    assert_eq!(diagnostics[0].code, Some("E0501"));
}
