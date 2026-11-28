//! Sources typed by the streams there are to read. A device or a recording
//! says what those are, and a source then needs only to name one.

use twinleaf_dsp::lang::streams::{Column, Stream, Streams};
use twinleaf_dsp::lang::{self, Analysis, Library};
use twinleaf_dsp::Unit;

fn stream(route: &[u8], name: &str, rate: f64, columns: &[(&str, &str)]) -> Stream {
    Stream {
        route: route.to_vec(),
        name: name.to_owned(),
        rate,
        columns: columns
            .iter()
            .map(|(name, unit)| Column {
                name: (*name).to_owned(),
                unit: (*unit).to_owned(),
            })
            .collect(),
    }
}

/// One sensor at `/0`, with a vector field and a slower auxiliary stream.
fn sensor() -> Streams {
    [
        stream(
            &[0],
            "field",
            1000.0,
            &[("x", "nT"), ("y", "nT"), ("z", "nT")],
        ),
        stream(&[0], "aux", 100.0, &[("triangle", "V"), ("square", "")]),
    ]
    .into_iter()
    .collect()
}

fn check(text: &str, streams: Option<&Streams>) -> (Analysis, Vec<&'static str>) {
    let analysis = lang::analyze_in(text, &Library::standard(), streams);
    let codes = analysis.diagnostics.iter().filter_map(|d| d.code).collect();
    (analysis, codes)
}

/// The channels of the program's first source, each with its unit, and the
/// source's path and rate.
fn first_source(analysis: &Analysis) -> (String, f64, Vec<(String, String)>) {
    let program = &analysis.program;
    let source = &program.sources[0];
    let channels = program.nodes[source.node]
        .ty
        .channels
        .iter()
        .map(|channel| (channel.name.clone(), channel.unit.symbol().to_owned()))
        .collect();
    (
        source.path.to_string(),
        program.rate_of(source.node),
        channels,
    )
}

fn named(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(name, unit)| ((*name).to_owned(), (*unit).to_owned()))
        .collect()
}

#[test]
fn a_source_named_for_a_column_is_that_one_channel() {
    let streams = sensor();
    let (analysis, codes) = check("source a = aux.triangle\nout y = a\n", Some(&streams));
    assert!(codes.is_empty(), "{:?}", analysis.diagnostics);
    assert_eq!(
        first_source(&analysis),
        (
            "/0/aux/triangle".to_owned(),
            100.0,
            named(&[("triangle", "V")])
        )
    );
}

#[test]
fn a_source_named_for_a_stream_is_every_column_of_it() {
    let streams = sensor();
    let (analysis, codes) = check("source a = aux\nout y = a\n", Some(&streams));
    assert!(codes.is_empty(), "{:?}", analysis.diagnostics);
    // In the stream's own order, each in its own unit, and none where the
    // device gives none.
    assert_eq!(
        first_source(&analysis),
        (
            "/0/aux".to_owned(),
            100.0,
            named(&[("triangle", "V"), ("square", "")])
        )
    );

    // What follows is checked against those types. A filter above the
    // stream's Nyquist limit is refused, as it is for a rate that is stated.
    let (_, codes) = check("source a = aux\nout y = a | lowpass(80)\n", Some(&streams));
    assert_eq!(codes, ["E0414"]);
}

#[test]
fn a_path_needs_no_attributes_where_the_stream_is_known() {
    let streams = sensor();
    let (analysis, codes) = check("source a = /0/field\nout y = a\n", Some(&streams));
    assert!(codes.is_empty(), "{:?}", analysis.diagnostics);
    assert_eq!(
        first_source(&analysis),
        (
            "/0/field".to_owned(),
            1000.0,
            named(&[("x", "nT"), ("y", "nT"), ("z", "nT")])
        )
    );

    let (analysis, codes) = check("source a = /0/field/y\nout y = a\n", Some(&streams));
    assert!(codes.is_empty(), "{:?}", analysis.diagnostics);
    assert_eq!(first_source(&analysis).2, named(&[("y", "nT")]));
}

#[test]
fn what_a_source_states_stands_and_the_stream_says_the_rest() {
    let streams = sensor();
    // Some of the columns, in the order written.
    let (analysis, codes) = check(
        "source a = field @channels(z, x)\nout y = a\n",
        Some(&streams),
    );
    assert!(codes.is_empty(), "{:?}", analysis.diagnostics);
    assert_eq!(
        first_source(&analysis).2,
        named(&[("z", "nT"), ("x", "nT")])
    );

    // A unit of the source's own.
    let (analysis, codes) = check("source a = aux @unit(mV)\nout y = a\n", Some(&streams));
    assert!(codes.is_empty(), "{:?}", analysis.diagnostics);
    assert_eq!(
        first_source(&analysis).2,
        named(&[("triangle", "mV"), ("square", "mV")])
    );
    assert_eq!(
        analysis.program.nodes[analysis.program.sources[0].node]
            .ty
            .channels
            .get(0)
            .map(|channel| channel.unit.clone()),
        Some(Unit::new("mV"))
    );

    // A source that states everything is as it was, whatever is known.
    let (analysis, codes) = check(
        "source a = /3/other @rate(250) @channels(p, q) @unit(Pa)\nout y = a\n",
        Some(&streams),
    );
    assert!(codes.is_empty(), "{:?}", analysis.diagnostics);
    assert_eq!(
        first_source(&analysis),
        (
            "/3/other".to_owned(),
            250.0,
            named(&[("p", "Pa"), ("q", "Pa")])
        )
    );
}

#[test]
fn a_column_may_have_dots_in_its_name() {
    let streams: Streams = [stream(
        &[0],
        "vector",
        500.0,
        &[("sync.vco.x", "Hz"), ("sync.vco.y", "Hz")],
    )]
    .into_iter()
    .collect();
    let (analysis, codes) = check("source a = vector.sync.vco.y\nout y = a\n", Some(&streams));
    assert!(codes.is_empty(), "{:?}", analysis.diagnostics);
    assert_eq!(
        first_source(&analysis),
        (
            "/0/vector/sync.vco.y".to_owned(),
            500.0,
            named(&[("sync.vco.y", "Hz")])
        )
    );
}

#[test]
fn a_device_at_the_root_is_named_the_same_way() {
    let streams: Streams = [stream(&[], "field", 200.0, &[("x", "nT")])]
        .into_iter()
        .collect();
    let (analysis, codes) = check("source a = field\nout y = a\n", Some(&streams));
    assert!(codes.is_empty(), "{:?}", analysis.diagnostics);
    assert_eq!(first_source(&analysis).0, "/field");
}

#[test]
fn a_stream_that_is_not_there_is_said_with_what_is() {
    let streams = sensor();
    let (analysis, codes) = check("source a = axu\nout y = a\n", Some(&streams));
    assert_eq!(codes, ["E0304"]);
    let error = &analysis.diagnostics[0];
    assert_eq!(error.message, "there is no stream `axu` here");
    assert_eq!(error.span.text("source a = axu\nout y = a\n"), "axu");
    let rendered = lang::diag::render_all(
        &analysis.diagnostics,
        "spec.tsl",
        "source a = axu\nout y = a\n",
    );
    assert!(
        rendered.contains("the streams here are `field`, `aux`"),
        "{rendered}"
    );

    // By its path too, where the device is there and the stream is not.
    let (_, codes) = check("source a = /0/axu\nout y = a\n", Some(&streams));
    assert_eq!(codes, ["E0304"]);

    // Nothing seen yet is a different thing to say than a name that is
    // wrong, though it is the same code.
    let nothing = Streams::new();
    let (analysis, codes) = check("source a = aux\nout y = a\n", Some(&nothing));
    assert_eq!(codes, ["E0304"]);
    let rendered = lang::diag::render_all(
        &analysis.diagnostics,
        "spec.tsl",
        "source a = aux\nout y = a\n",
    );
    assert!(
        rendered.contains("no stream has been seen yet"),
        "{rendered}"
    );
}

#[test]
fn a_column_that_is_not_there_is_said_with_what_is() {
    let streams = sensor();
    let text = "source a = aux.triangel\nout y = a\n";
    let (analysis, codes) = check(text, Some(&streams));
    assert_eq!(codes, ["E0420"]);
    assert_eq!(
        analysis.diagnostics[0].message,
        "`/0/aux` has no column `triangel`"
    );
    let rendered = lang::diag::render_all(&analysis.diagnostics, "spec.tsl", text);
    assert!(rendered.contains("it has: triangle, square"), "{rendered}");

    let (_, codes) = check(
        "source a = field @channels(x, w)\nout y = a\n",
        Some(&streams),
    );
    assert_eq!(codes, ["E0420"]);
}

#[test]
fn a_name_two_devices_share_takes_a_path() {
    let streams: Streams = [
        stream(&[0], "field", 1000.0, &[("x", "nT")]),
        stream(&[1], "field", 500.0, &[("x", "nT")]),
        stream(&[1], "therm", 10.0, &[("t", "K")]),
    ]
    .into_iter()
    .collect();
    let text = "source a = field\nout y = a\n";
    let (analysis, codes) = check(text, Some(&streams));
    assert_eq!(codes, ["E0305"]);
    let rendered = lang::diag::render_all(&analysis.diagnostics, "spec.tsl", text);
    assert!(
        rendered.contains("name the device by the stream's path: `/0/field` or `/1/field`"),
        "{rendered}"
    );

    // The path says which, and a name only one device has needs none.
    let (analysis, codes) = check(
        "source a = /0/field\nsource b = /1/field\nsource t = therm\n\
         out y = align(a | decimate(2), b)\nout k = t\n",
        Some(&streams),
    );
    assert!(codes.is_empty(), "{:?}", analysis.diagnostics);
    let paths: Vec<String> = analysis
        .program
        .sources
        .iter()
        .map(|source| source.path.to_string())
        .collect();
    assert_eq!(paths, ["/0/field", "/1/field", "/1/therm"]);
}

#[test]
fn with_no_device_to_ask_a_named_source_says_what_to_do() {
    let text = "source a = aux.triangle\nout y = a\n";
    let (analysis, codes) = check(text, None);
    assert_eq!(codes, ["E0301"]);
    let rendered = lang::diag::render_all(&analysis.diagnostics, "spec.tsl", text);
    assert!(
        rendered.contains("there is no device here to ask"),
        "{rendered}"
    );
    assert!(
        rendered.contains("source a = /0/aux/triangle @rate(1000)"),
        "{rendered}"
    );

    // A path with nothing stated is as it always was.
    let (_, codes) = check("source a = /0/field\nout y = a\n", None);
    assert_eq!(codes, ["E0301"]);
}

#[test]
fn two_sources_of_one_stream_share_its_time() {
    let streams = sensor();
    let (analysis, codes) = check(
        "source x = field.x\nsource z = field.z\nout d = align(x, z)\n",
        Some(&streams),
    );
    assert!(codes.is_empty(), "{:?}", analysis.diagnostics);
    let program = &analysis.program;
    assert_eq!(
        program.nodes[program.sources[0].node].ty.domain,
        program.nodes[program.sources[1].node].ty.domain
    );
}

#[test]
fn what_is_wrong_with_a_stream_is_rendered_as_checked_in() {
    let streams: Streams = [
        stream(
            &[0],
            "field",
            1000.0,
            &[("x", "nT"), ("y", "nT"), ("z", "nT")],
        ),
        stream(
            &[1],
            "field",
            500.0,
            &[("x", "nT"), ("y", "nT"), ("z", "nT")],
        ),
        stream(&[1], "therm", 10.0, &[("t", "K")]),
    ]
    .into_iter()
    .collect();
    let text = "\
source a = field
source m = magnet
source k = therm.kelvin
source p = /0/pressure
source c = therm.t @channels(t)
out y = a
out z = m
out w = k
out v = p
out u = c
";
    let (analysis, codes) = check(text, Some(&streams));
    assert_eq!(codes, ["E0305", "E0304", "E0420", "E0304", "E0302"]);
    let rendered = lang::diag::render_all(&analysis.diagnostics, "streams.tsl", text);
    let snapshot =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/snapshots/streams.stderr");
    if std::env::var_os("DSP_BLESS").is_some() {
        std::fs::write(&snapshot, &rendered).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(&snapshot).ok().as_deref(),
        Some(rendered.as_str()),
        "run with DSP_BLESS=1 to accept"
    );
}

mod common;

/// The example's gradiometer, with each source leaving its stream to say
/// what it is.
const GRADIOMETER: &str = "\
source a = /0/field
source b = /1/field

param line : Hz = 60        [45 .. 65]
param lo   : Hz = 1         [0.1 .. 10]
param hi   : Hz = 40        [10 .. 200]

let fr = align(a | decimate(2), b)
let clean = fr | notch(line, q = 30) | bandpass(lo, hi, order = 4)

out gradient : nT = clean.a - clean.b
";

#[cfg(feature = "cli")]
#[test]
fn the_command_asks_the_recording_what_its_streams_are() {
    use common::*;
    use std::fs;
    use std::path::Path;

    let log = record(
        "streams-command",
        &[
            Sensor::new("/0", FAST, first_sensor(2400, 1.0, 0.01)),
            Sensor::new("/1", SLOW, second_sensor(1200, 0.01)),
        ],
    );
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let spec = directory.join("streams-gradiometer.tsl");
    fs::write(&spec, GRADIOMETER).unwrap();
    let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/gradiometer.tsl");
    let (spec, example, log) = (
        spec.to_str().unwrap(),
        example.to_str().unwrap(),
        log.to_str().unwrap(),
    );

    // On its own the spec has nothing to go on. Against the recording it
    // checks, and says what each source turned out to be.
    let (code, _, stderr) = command(&["check", spec]);
    assert_eq!(code, 1);
    assert!(stderr.starts_with("error[E0301]"), "{stderr}");
    let (code, stdout, stderr) = command(&["check", spec, "--log", log]);
    assert_eq!((code, stderr.as_str()), (0, ""));
    assert!(
        stdout.contains("  source a          /0/field  3 ch (x, y, z), nT, 1 kHz\n"),
        "{stdout}"
    );
    assert!(
        stdout.contains("  source b          /1/field  3 ch (x, y, z), nT, 500 Hz\n"),
        "{stdout}"
    );
    assert_eq!(command(&["check", spec, "--log", "absent.tio"]).0, 2);
    let (code, stdout, _) = command(&["graph", spec, "--log", log, "--dot"]);
    assert_eq!(code, 0);
    assert!(stdout.contains("/1/field"), "{stdout}");

    // Run over the recording, it makes what the example makes, which states
    // of each source what this one leaves to the recording.
    let named = directory.join("streams-named.csv");
    let stated = directory.join("streams-stated.csv");
    let (code, stdout, stderr) =
        command(&["run", spec, "--log", log, "--csv", named.to_str().unwrap()]);
    assert_eq!((code, stderr.as_str()), (0, ""));
    assert!(
        stdout.starts_with("  out    gradient   1142 samples at 500 Hz -> "),
        "{stdout}"
    );
    let (code, _, _) = command(&[
        "run",
        example,
        "--log",
        log,
        "--csv",
        stated.to_str().unwrap(),
    ]);
    assert_eq!(code, 0);
    assert_eq!(
        fs::read_to_string(&named).unwrap(),
        fs::read_to_string(&stated).unwrap()
    );

    // A stream the recording does not have is said before anything runs.
    let wrong = directory.join("streams-wrong.tsl");
    fs::write(&wrong, GRADIOMETER.replace("/1/field", "/1/vector")).unwrap();
    let (code, _, stderr) = command(&["run", wrong.to_str().unwrap(), "--log", log]);
    assert_eq!(code, 1);
    assert!(
        stderr.starts_with("error[E0304]: there is no stream `/1/vector` here"),
        "{stderr}"
    );
    assert!(
        stderr.contains("the streams here are `/0/field`, `/1/field`"),
        "{stderr}"
    );
}

#[test]
fn an_editor_is_told_of_a_named_source_as_of_any_other() {
    use twinleaf_dsp::lang::outline::{outline, outline_in};

    let streams = sensor();
    let text = "source a = aux.triangle\nout y = a | lowpass(10)\n";
    let told = outline_in(text, Some(&streams));
    assert!(told.ok, "{:?}", told.problems);
    // The stream is coloured as a path is, as one stretch.
    let paths: Vec<&str> = told
        .marks
        .iter()
        .filter(|mark| mark.class == "path")
        .map(|mark| &text[mark.range.start..mark.range.end])
        .collect();
    assert_eq!(paths, ["aux.triangle"]);
    // The node is drawn as the stream it turned out to be.
    let source = told
        .nodes
        .iter()
        .find(|node| node.kind == "source")
        .unwrap();
    assert_eq!(source.title, "/0/aux/triangle");
    assert_eq!(source.name.as_deref(), Some("a"));
    assert_eq!(source.rate, 100.0);
    assert_eq!(source.channels, ["triangle"]);

    // With nothing to ask there is a problem at the stream, and no graph.
    let alone = outline(text);
    assert!(!alone.ok);
    assert_eq!(alone.problems[0].code, Some("E0301"));
    assert_eq!(
        &text[alone.problems[0].range.start..alone.problems[0].range.end],
        "aux.triangle"
    );
}

/// `text` with an offered definition put in, as a text view would do it,
/// and the name it then selects.
fn inserted(text: &str, insert: &twinleaf_dsp::lang::outline::Insert) -> (String, String) {
    let units: Vec<u16> = text.encode_utf16().collect();
    let mut after = units[..insert.at].to_vec();
    after.extend(insert.text.encode_utf16());
    after.extend_from_slice(&units[insert.at..]);
    let name = String::from_utf16(&after[insert.name.start..insert.name.end]).unwrap();
    (String::from_utf16(&after).unwrap(), name)
}

/// Every definition the outline of `text` offers, each put into it.
fn every_offer(text: &str, streams: &Streams) -> Vec<(String, String)> {
    let told = twinleaf_dsp::lang::outline::outline_in(text, Some(streams));
    told.streams
        .iter()
        .flat_map(|stream| {
            std::iter::once(&stream.all).chain(stream.columns.iter().map(|column| &column.one))
        })
        .map(|insert| inserted(text, insert))
        .collect()
}

#[test]
fn every_stream_is_offered_with_a_source_that_reads_it() {
    use twinleaf_dsp::lang::outline::outline_in;

    let streams = sensor();
    // A comment with a letter that is two bytes and one unit of a text
    // view's count, ahead of where anything goes.
    let text = "# µ\nsource a = field  # the field\nparam gain = 2\nout y = a * gain\n";
    let told = outline_in(text, Some(&streams));
    // Each stream as it is named, where it is, and what it is in words,
    // with its columns and their units.
    type Offered<'a> = (&'a str, &'a str, &'a str, Vec<(&'a str, &'a str)>);
    let offered: Vec<Offered> = told
        .streams
        .iter()
        .map(|stream| {
            (
                stream.stream.as_str(),
                stream.route.as_str(),
                stream.signal.as_str(),
                stream
                    .columns
                    .iter()
                    .map(|column| (column.name.as_str(), column.unit.as_str()))
                    .collect(),
            )
        })
        .collect();
    assert_eq!(
        offered,
        [
            (
                "field",
                "/0",
                "1 kHz · 3 ch · nT",
                vec![("x", "nT"), ("y", "nT"), ("z", "nT")]
            ),
            (
                "aux",
                "/0",
                "100 Hz · 2 ch",
                vec![("triangle", "V"), ("square", "")]
            ),
        ]
    );

    // Each goes under the last source, after what else is on its line, and
    // is named for what it reads. A name that is taken is counted up.
    let (with_aux, name) = inserted(text, &told.streams[1].all);
    assert_eq!(
        with_aux,
        "# µ\nsource a = field  # the field\nsource aux = aux\nparam gain = 2\nout y = a * gain\n"
    );
    assert_eq!(name, "aux");
    let (with_y, name) = inserted(text, &told.streams[0].columns[1].one);
    assert_eq!(
        with_y,
        "# µ\nsource a = field  # the field\nsource y2 = field.y\nparam gain = 2\nout y = a * gain\n"
    );
    assert_eq!(name, "y2");

    // Whichever is taken, the text still checks, and reads one more stream.
    // All there is to say of it is that nothing uses the new source yet.
    for (after, name) in every_offer(text, &streams) {
        let (analysis, codes) = check(&after, Some(&streams));
        assert_eq!(codes, ["W0001"], "{after}\n{:?}", analysis.diagnostics);
        assert_eq!(analysis.program.sources.len(), 2, "{after}");
        assert_eq!(analysis.program.sources[1].name, name, "{after}");
    }
}

#[test]
fn a_source_is_offered_wherever_the_text_has_room_for_one() {
    let streams = sensor();
    // Ahead of the first definition, where there is no source yet.
    let (after, _) = &every_offer("# Mine.\nparam gain = 2\n", &streams)[0];
    assert_eq!(after, "# Mine.\nsource field = field\n\nparam gain = 2\n");
    // In a text with nothing in it, and in one that is all comment.
    assert_eq!(every_offer("", &streams)[0].0, "source field = field\n");
    assert_eq!(
        every_offer("# Mine.", &streams)[0].0,
        "# Mine.\nsource field = field\n"
    );
    // After a source that is the last thing there, with no line to end it.
    assert_eq!(
        every_offer("source a = aux", &streams)[4].0,
        "source a = aux\nsource aux = aux"
    );
    // A text that does not check has room for one all the same.
    let broken = "source a = field @rate(\nout y = a |\n";
    for (after, _) in every_offer(broken, &streams) {
        assert!(
            after.starts_with("source a = field @rate(\nsource "),
            "{after}"
        );
    }
}

#[test]
fn a_stream_is_offered_as_it_can_be_written() {
    use twinleaf_dsp::lang::outline::outline_in;

    let streams: Streams = [
        // Two sensors have a `field`, so each is offered by its path.
        stream(&[0], "field", 1000.0, &[("x", "nT")]),
        stream(&[1], "field", 500.0, &[("x", "nT")]),
        // A column with dots in its name is called for the last of them.
        stream(&[1], "vector", 500.0, &[("sync.vco.x", "Hz"), ("2nd", "")]),
        // A name the language uses for something else is counted up, and
        // one that begins with a digit is given a start.
        stream(&[], "rms", 10.0, &[("out", "V")]),
        // What cannot be written is not offered.
        stream(&[2], "two words", 10.0, &[("x", "V")]),
        stream(&[2], "fine", 10.0, &[("a b", "V"), ("ok", "V")]),
    ]
    .into_iter()
    .collect();
    let told = outline_in("", Some(&streams));
    let offers: Vec<String> = told
        .streams
        .iter()
        .flat_map(|stream| {
            std::iter::once(&stream.all).chain(stream.columns.iter().map(|column| &column.one))
        })
        .map(|insert| insert.text.trim().to_owned())
        .collect();
    assert_eq!(
        offers,
        [
            "source field = /0/field",
            "source x = /0/field/x",
            "source field = /1/field",
            "source x = /1/field/x",
            "source vector = vector",
            "source x = vector.sync.vco.x",
            "source _2nd = /1/vector/2nd",
            "source rms2 = rms",
            // A word the language keeps cannot follow a dot, and can be
            // part of a path.
            "source out2 = /rms/out",
            "source fine = fine",
            "source ok = fine.ok",
        ]
    );
    let routes: Vec<&str> = told.streams.iter().map(|s| s.route.as_str()).collect();
    assert_eq!(routes, ["/0", "/1", "/1", "/", "/2"]);
    for (after, name) in every_offer("", &streams) {
        let (analysis, codes) = check(&after, Some(&streams));
        assert_eq!(codes, ["W0001"], "{after}\n{:?}", analysis.diagnostics);
        assert_eq!(analysis.program.sources[0].name, name, "{after}");
    }

    // With no device to ask there is nothing to offer.
    assert!(twinleaf_dsp::lang::outline::outline("out y = 1\n")
        .streams
        .is_empty());
}

#[test]
fn every_function_is_listed_with_what_it_gives() {
    let told = twinleaf_dsp::lang::outline::outline("");
    let names: Vec<&str> = told.functions.iter().map(|f| f.name).collect();
    let public: Vec<&str> = twinleaf_dsp::lang::builtins::BUILTINS
        .iter()
        .map(|builtin| builtin.name)
        .collect();
    assert_eq!(names, public);
    assert!(told.functions.iter().all(|f| !f.gives.is_empty()));
    let found = |name: &str| told.functions.iter().find(|f| f.name == name).unwrap();
    assert_eq!(
        found("lowpass").usage,
        "lowpass(f, order = 4, phase = causal)"
    );
    assert!(found("lowpass").piped && found("lowpass").live);
    // What joins several signals is written by hand, and what needs a whole
    // run is not for a graph that is running.
    assert!(!found("align").piped && !found("decorrelate").piped);
    assert!(!found("detrend").live && !found("psd").live);

    // What is offered to pipe onto a node is what is listed as piped and
    // live, so a list of all of them can say which a node will take.
    let text = "source a = /0/field @rate(1000) @channels(x)\nout y = a | lowpass(10)\n";
    let node = twinleaf_dsp::lang::outline::outline(text);
    let staged: Vec<&str> = node
        .nodes
        .iter()
        .find(|shape| !shape.stages.is_empty())
        .unwrap()
        .stages
        .iter()
        .map(|stage| stage.function)
        .collect();
    let pipeable: Vec<&str> = told
        .functions
        .iter()
        .filter(|f| f.piped && f.live)
        .map(|f| f.name)
        .collect();
    assert_eq!(staged, pipeable);
}

#[test]
fn a_source_can_start_an_output_of_its_own() {
    use twinleaf_dsp::lang::outline::outline_in;

    let streams = sensor();
    // A source and nothing else, as the text is once a source is put in.
    let text = "source aux = aux";
    let told = outline_in(text, Some(&streams));
    let source = &told.nodes[0];
    assert_eq!(source.kind, "source");
    // Nothing is piped onto a source where it is defined, so nothing is
    // offered there. What is offered is an output that begins with it.
    assert!(source.append.is_none() && source.stages.is_empty());
    assert_eq!(source.start, Some(text.len()));
    let lowpass = source
        .starts
        .iter()
        .find(|stage| stage.function == "lowpass")
        .unwrap();
    assert_eq!(lowpass.text, "\n\nout aux_lowpass = aux | lowpass(10 Hz)\n");

    // The length of its channels is not offered, since they do not share a
    // unit. It is for a stream whose channels do.
    assert!(source
        .starts
        .iter()
        .all(|stage| stage.function != "magnitude"));
    let field = outline_in("source field = field", Some(&streams));
    assert!(field.nodes[0]
        .starts
        .iter()
        .any(|stage| stage.text.ends_with(" = field | magnitude()\n")));

    // Each is written to suit the stream, so each checks as it is, and
    // makes a stage fed by the source that feeds one more output.
    for stage in &source.starts {
        let after = format!("{text}{}", stage.text);
        let made = outline_in(&after, Some(&streams));
        assert!(made.ok, "{after}: {:?}", made.problems);
        assert!(made.problems.is_empty(), "{after}: {:?}", made.problems);
        let function = made
            .nodes
            .iter()
            .find(|node| node.title == stage.function)
            .unwrap();
        assert_eq!(function.inputs, std::slice::from_ref(&made.nodes[0].id));
        let output = made
            .nodes
            .iter()
            .find(|node| node.kind == "output")
            .unwrap();
        assert_eq!(output.inputs, std::slice::from_ref(&function.id));
        assert_eq!(
            output.title,
            format!("/255/aux_{}", stage.function),
            "{after}"
        );
    }

    // One that is there already is not named again, and a text that ends a
    // line, or leaves one clear, is not given more of them.
    let text = "source aux = aux\nout aux_lowpass = aux | lowpass(10 Hz)\n";
    let again = outline_in(text, Some(&streams));
    let lowpass = again.nodes[0]
        .starts
        .iter()
        .find(|stage| stage.function == "lowpass")
        .unwrap();
    assert_eq!(lowpass.text, "\nout aux_lowpass2 = aux | lowpass(10 Hz)\n");
    let clear = outline_in("source aux = aux\n\n", Some(&streams));
    assert!(clear.nodes[0].starts[0].text.starts_with("out aux_"));
    // Only a source starts one. What is piped already is piped onto.
    assert!(again
        .nodes
        .iter()
        .filter(|node| node.kind != "source")
        .all(|node| node.start.is_none() && node.starts.is_empty()));
}
