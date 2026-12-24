//! Recording a live device tree as a log file.
//!
//! A [`Recorder`] writes a tree's packets through a
//! [`LogWriter`], which decides what the file holds as the
//! [`data`](crate::data) reader will replay it.

use super::connection::DeviceTree;
use super::stream::Tapped;
use crate::data::LogWriter;
pub use crate::data::RecordMode;
use crate::session::{Receiver, RecvError};
use crate::tio;
use std::io::Write;
use std::time::Instant;

/// Why a recording stopped.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RecordError {
    /// The output refused a write.
    #[error("could not write the recording")]
    Write(#[from] std::io::Error),
    /// The connection ended.
    #[error("the stream ended")]
    Disconnected,
    /// The proxy stopped.
    #[error("the proxy stopped")]
    Stopped,
    /// Its owner closed the connection.
    #[error("the connection was closed")]
    Closed,
}

/// The outcome of one [`Recorder::step`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// The recording is still going.
    Running,
    /// The caller's deadline passed.
    Deadline,
}

/// Records one device tree into a writer.
///
/// A recorder describes each device with the metadata its connection holds,
/// which the connection collects once for every view, at its place among the
/// device's packets. It keeps the names each device's description gives its
/// stream columns, from the table the proxy loads under the device's
/// `rpc.hash`, which a walk of the table reads again after it, and warns of a
/// device whose names it cannot keep. Each [`step`](Self::step) writes what
/// has arrived.
///
/// # Examples
///
/// ```no_run
/// use std::fs::File;
/// use std::io::BufWriter;
/// use std::time::{Duration, Instant};
/// use twinleaf::device::record::{RecordMode, Recorder, Step};
/// use twinleaf::{Connection, DeviceRoute};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let connection = Connection::connect()?;
/// let tree = connection.tree(DeviceRoute::root());
/// let file = BufWriter::new(File::create("minute.tio")?);
/// let mut recorder = Recorder::new(&tree, file, RecordMode::Described);
///
/// let deadline = Instant::now() + Duration::from_secs(60);
/// while recorder.step(Some(deadline))? == Step::Running {}
/// recorder.flush()?;
/// println!(
///     "wrote {} bytes, {} samples lost",
///     recorder.bytes_written(),
///     recorder.samples_lost()
/// );
/// # Ok(())
/// # }
/// ```
pub struct Recorder<W> {
    tap: Tap,
    writer: LogWriter<W>,
}

/// What a recorder takes from its tree.
enum Tap {
    /// The packets alone, which ask the proxy for nothing.
    Raw(Receiver<tio::Packet>),
    /// The packets and each device's metadata, in the order of the stream.
    Described(Receiver<Tapped>),
}

impl<W> std::fmt::Debug for Recorder<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Recorder")
            .field("mode", &self.writer.mode())
            .field("bytes_written", &self.writer.bytes_written())
            .field("samples_lost", &self.writer.samples_lost())
            .finish_non_exhaustive()
    }
}

impl<W: Write> Recorder<W> {
    /// Creates a recorder of everything `tree` covers into `writer`.
    pub fn new(tree: &DeviceTree, writer: W, mode: RecordMode) -> Recorder<W> {
        let tap = match mode {
            RecordMode::Raw => Tap::Raw(tree.packets()),
            RecordMode::Described => Tap::Described(tree.recorded()),
        };
        Recorder {
            tap,
            writer: LogWriter::new(writer, mode),
        }
    }

    /// Returns the number of bytes written so far.
    pub fn bytes_written(&self) -> u64 {
        self.writer.bytes_written()
    }

    /// Returns the number of samples the recording lacks, as the devices
    /// reported them lost and as the recorder fell behind on them.
    pub fn samples_lost(&self) -> u64 {
        self.writer.samples_lost()
    }

    /// Flushes the writer.
    ///
    /// # Errors
    ///
    /// Returns [`RecordError::Write`] if the writer fails to flush.
    pub fn flush(&mut self) -> Result<(), RecordError> {
        Ok(self.writer.flush()?)
    }

    /// Records whatever has arrived. Blocks until a packet or a device's
    /// metadata arrives, or `deadline` passes.
    ///
    /// Returns [`Step::Deadline`] once `deadline` has passed, and
    /// [`Step::Running`] before then or with no deadline.
    ///
    /// # Errors
    ///
    /// Returns [`RecordError::Write`] if a packet cannot be written. Returns
    /// [`RecordError::Stopped`], [`RecordError::Closed`] or
    /// [`RecordError::Disconnected`] once the connection has ended.
    pub fn step(&mut self, deadline: Option<Instant>) -> Result<Step, RecordError> {
        match &self.tap {
            Tap::Raw(tap) => drain(tap, deadline, &mut self.writer, |writer, packet| {
                writer.packet(&packet)
            }),
            Tap::Described(tap) => {
                drain(
                    tap,
                    deadline,
                    &mut self.writer,
                    |writer, tapped| match tapped {
                        Tapped::Packet(packet) => writer.packet(&packet),
                        Tapped::Described(snapshot) => writer.metadata(&snapshot),
                        Tapped::Named(route, Ok(table)) => match (table.session, table.hash) {
                            (Some(session), Some(hash)) => {
                                writer.names(route, session, hash, table.columns())
                            }
                            (Some(_), None) | (None, Some(_) | None) => {
                                if !table.columns().is_empty() {
                                    log::warn!("the recording keeps no names of {route}, whose table has no session or hash");
                                }
                                Ok(())
                            }
                        },
                        Tapped::Named(route, Err(error)) => {
                            log::warn!("the recording keeps no names of {route}: {error}");
                            Ok(())
                        }
                    },
                )
            }
        }?;
        match deadline {
            Some(deadline) if Instant::now() >= deadline => Ok(Step::Deadline),
            Some(_) | None => Ok(Step::Running),
        }
    }
}

/// Waits for an entry of `tap` until `deadline`, then records it and every
/// other entry already tapped into `writer` with `record`. A gap loses only
/// the samples in it. The writer is told of it, and its parser reports the
/// gap as the recorder's from the packets that follow.
fn drain<T, W: Write>(
    tap: &Receiver<T>,
    deadline: Option<Instant>,
    writer: &mut LogWriter<W>,
    record: impl Fn(&mut LogWriter<W>, T) -> std::io::Result<()>,
) -> Result<(), RecordError> {
    let mut tapped = match deadline {
        Some(deadline) => match tap.recv_deadline(deadline) {
            Err(RecvError::Timeout) => tap.try_recv(),
            received => received.map(Some),
        },
        None => tap.recv().map(Some),
    };
    loop {
        match tapped {
            Ok(Some(item)) => record(writer, item)?,
            Ok(None) | Err(RecvError::Timeout) => return Ok(()),
            Err(RecvError::Lagged(skipped)) => {
                log::warn!("dropped {skipped} packets before they could be recorded");
                writer.lagged();
            }
            Err(RecvError::Stopped) => return Err(RecordError::Stopped),
            Err(RecvError::Closed) => return Err(RecordError::Closed),
            Err(RecvError::Disconnected) => return Err(RecordError::Disconnected),
        }
        tapped = tap.try_recv();
    }
}

#[cfg(all(test, not(turmoil)))]
mod tests {
    use super::*;
    use crate::proto::data as wire;
    use crate::proto::{DeviceRoute, PacketType};
    use crate::session::tests::packets::{broadcast, samples};
    use crate::session::MetadataState;
    use crate::tio::packet;
    use crate::tio::packet::{LinkStatus, Packet};
    use crate::StreamId;
    use std::sync::{Arc, Mutex};

    /// What a [`Spy`] saw, the bytes written, the number written at each
    /// flush, and whether it fails to flush.
    #[derive(Default)]
    struct Seen {
        written: Vec<u8>,
        flushed: Vec<usize>,
        fails: bool,
    }

    /// A writer the test reads back.
    #[derive(Clone, Default)]
    struct Spy(Arc<Mutex<Seen>>);

    impl Write for Spy {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            crate::chan::lock(&self.0).written.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            let mut seen = crate::chan::lock(&self.0);
            if seen.fails {
                return Err(std::io::Error::other("the disk is gone"));
            }
            let written = seen.written.len();
            seen.flushed.push(written);
            Ok(())
        }
    }

    impl Spy {
        fn failing(fails: bool) -> Spy {
            let spy = Spy::default();
            crate::chan::lock(&spy.0).fails = fails;
            spy
        }

        fn written(&self) -> Vec<u8> {
            crate::chan::lock(&self.0).written.clone()
        }
    }

    /// The packets `recording` holds, in the order they were written.
    fn written(recording: &[u8]) -> Vec<Packet> {
        let mut rest = recording;
        std::iter::from_fn(|| {
            let (packet, len) = Packet::from_slice_prefix(rest).ok()?;
            rest = &rest[len..];
            Some(packet)
        })
        .collect()
    }

    /// A recording through a proxy that stops ends saying so, rather than
    /// only that its stream ended.
    #[test]
    fn a_recording_ends_saying_the_proxy_stopped() {
        use crate::device::tests::fixtures::open_through;
        use crate::proxy::tests::fixtures;
        use crate::tio::tests::WAIT;

        let (_device, proxy) = fixtures::proxied();
        let connection = open_through(&proxy, "auto").unwrap();
        let tree = connection.tree(DeviceRoute::root());
        let mut recorder = Recorder::new(&tree, Vec::new(), RecordMode::Raw);
        let deadline = Instant::now() + WAIT;
        while recorder.bytes_written() == 0 {
            assert_eq!(recorder.step(Some(deadline)).unwrap(), Step::Running);
        }

        proxy.shutdown();

        let ended = loop {
            match recorder.step(Some(deadline)) {
                Ok(Step::Running) => {}
                Ok(Step::Deadline) => panic!("the recording outlived the proxy"),
                Err(error) => break error,
            }
        };
        assert!(matches!(ended, RecordError::Stopped), "{ended}");
        assert_eq!(ended.to_string(), "the proxy stopped");
    }

    /// A recording through a proxy begins with the metadata the proxy
    /// collected, ahead of the first sample.
    #[test]
    fn a_recording_describes_a_device_with_the_metadata_the_proxy_holds() {
        use crate::device::tests::fixtures::open_through;
        use crate::proxy::tests::fixtures;
        use crate::tio::tests::WAIT;

        let (_device, proxy) = fixtures::proxied();
        let connection = open_through(&proxy, "auto").unwrap();
        let route = DeviceRoute::root();
        let held = connection
            .device(route)
            .metadata()
            .expect("the proxy holds metadata");
        let tree = connection.tree(route);
        let spy = Spy::default();
        let mut recorder = Recorder::new(&tree, spy.clone(), RecordMode::Described);
        let deadline = Instant::now() + WAIT;
        while !written(&spy.written())
            .iter()
            .any(|packet| packet.is_data())
        {
            assert!(Instant::now() < deadline, "no sample was recorded");
            let wake = Instant::now() + std::time::Duration::from_millis(50);
            recorder.step(Some(wake)).unwrap();
        }

        let head: Vec<Vec<u8>> = written(&spy.written())
            .iter()
            .take_while(|packet| !packet.is_data())
            .filter(|packet| packet.ptype() == PacketType::METADATA)
            .map(|packet| packet.as_bytes().to_vec())
            .collect();
        let held = held.metadata_packets(route).unwrap();
        assert_eq!(
            head.get(..held.len()),
            Some(&held[..]),
            "the records the proxy holds, ahead of the samples"
        );
    }

    /// A recording through a proxy keeps the names its device gives its stream columns, whether
    /// the table loads while it records or was loaded before it began, as the simulated device
    /// declares them.
    #[test]
    fn a_recording_keeps_the_names_its_device_gives_its_columns() {
        use crate::data::{ColumnNames, Dictionary, LogFile};
        use crate::device::tests::fixtures::open_through;
        use crate::proxy::tests::fixtures;
        use crate::tio::tests::WAIT;

        let (_device, proxy) = fixtures::proxied();
        let connection = open_through(&proxy, "auto").unwrap();
        let route = DeviceRoute::root();
        let tree = connection.tree(route);
        let named = |spy: &Spy| {
            let mut dictionary = Dictionary::default();
            let log = LogFile::from_bytes(spy.written());
            (log.packets().flatten()).for_each(|(_, packet)| dictionary.learn(&packet));
            let status = (log.scan(false).batches(1).flatten())
                .find(|batch| batch.stream_key().stream_id.value() == 2);
            status.map_or_else(Vec::new, |batch| {
                (batch.schema().columns())
                    .filter_map(|column| dictionary.names(batch.metadata(), column.index()))
                    .cloned()
                    .collect::<Vec<ColumnNames>>()
            })
        };
        let (loading, loaded) = (Spy::default(), Spy::default());
        let mut first = Recorder::new(&tree, loading.clone(), RecordMode::Described);
        let deadline = Instant::now() + WAIT;
        let wake = || Some(Instant::now() + std::time::Duration::from_millis(25));
        while named(&loading).is_empty() {
            assert!(Instant::now() < deadline, "the names were not recorded");
            first.step(wake()).unwrap();
        }
        let mut second = Recorder::new(&tree, loaded.clone(), RecordMode::Described);
        while named(&loaded).is_empty() {
            assert!(
                Instant::now() < deadline,
                "the names held were not recorded"
            );
            first.step(wake()).unwrap();
            second.step(wake()).unwrap();
        }
        let column = |column, choice, names: &[&str]| ColumnNames {
            stream: 2,
            column,
            choice,
            names: names.iter().map(|name| name.to_string()).collect(),
        };
        let simulated = vec![
            column(3, true, &["inactive", "heating", "locked"]),
            column(4, false, &["sensor"]),
        ];
        assert_eq!(
            [named(&loading), named(&loaded)],
            [simulated.clone(), simulated]
        );
    }

    /// A device that switches segment while samples of the old segment wait
    /// in the recorder's tap is recorded with every row of both segments,
    /// with no loss, and asks the device nothing itself. The proxy sends the snapshot of the new segment
    /// after the old segment's last samples, as the stream orders them.
    #[test]
    fn a_segment_switch_keeps_the_rows_the_tap_still_holds() {
        use crate::data::fixtures::{metadata_records, segment_record};
        use crate::data::LogFile;
        use crate::device::Connection;
        use crate::session::{parts, Session, Update, Watch, WATCH};
        use crate::tio::tests::WAIT;

        let route = DeviceRoute::root();
        let (session, proxy) = Session::test_pair();
        let connection = Connection::over(session);
        let tree = connection.tree(route);
        let tap = tree.packets();
        let spy = Spy::default();
        let mut recorder = Recorder::new(&tree, spy.clone(), RecordMode::Described);
        let records = |segment: wire::Segment<'static>| {
            let [device, stream, _, column] = metadata_records(1);
            [device, stream, wire::Metadata::Segment(segment), column]
                .map(|record| broadcast(record, route))
        };
        let update = |segment| {
            let packets = records(segment).map(|packet| packet.as_bytes().to_vec().into());
            Update::Metadata(Some(packets.to_vec()))
        };
        let samples_in =
            |segment: u8, number: u32| Packet::samples(1, segment, number, &[0; 4], route).unwrap();
        let first = segment_record(0);
        let next = wire::Segment {
            start_time: 4,
            ..segment_record(1)
        };

        for packet in records(first) {
            proxy.send(packet);
        }
        proxy.send(samples_in(0, 0));
        let deadline = Instant::now() + WAIT;
        let watch = loop {
            let wake = Instant::now() + std::time::Duration::from_millis(20);
            recorder.step(Some(wake)).unwrap();
            let Ok(packet) = proxy.sent.try_recv() else {
                assert!(Instant::now() < deadline, "the recorder never watched");
                continue;
            };
            assert_ne!(
                packet.ptype(),
                PacketType::RPC_REQ,
                "the recorder asked the device"
            );
            let packet::Payload::ProxyTx(request) = packet.payload() else {
                continue;
            };
            let watched = crate::session::decode::<Watch>(request.args)
                .is_ok_and(|watch| watch.route == route);
            if request.method == crate::proto::rpc::Method::ByName(WATCH.as_bytes()) && watched {
                break request.id.value();
            }
        };
        let metadata = tree.device(route).unwrap().metadata_updates();
        for part in parts(watch, &update(first)) {
            proxy.send(part);
        }
        while !matches!(metadata.recv_timeout(WAIT), Ok(MetadataState::Ready(_))) {}
        recorder
            .step(Some(Instant::now() + std::time::Duration::from_millis(20)))
            .unwrap();

        for number in 1..=3 {
            proxy.send(samples_in(0, number));
        }
        for part in parts(watch, &update(next)) {
            proxy.send(part);
        }
        proxy.send(broadcast(wire::Metadata::Segment(next), route));
        for number in 0..=2 {
            proxy.send(samples_in(1, number));
        }
        let last = Packet::heartbeat_session(1, route);
        proxy.send(last.clone());
        let tapped = || tap.recv_timeout(WAIT).expect("the tap carries each packet");
        while tapped().as_bytes() != last.as_bytes() {}

        while !spy.written().ends_with(last.as_bytes()) {
            assert!(Instant::now() < deadline, "the recorder never caught up");
            let wake = Instant::now() + std::time::Duration::from_millis(20);
            recorder.step(Some(wake)).unwrap();
        }

        let rows: Vec<(u8, u32)> = LogFile::from_bytes(spy.written())
            .scan(false)
            .batches(1)
            .flat_map(|batch| {
                let batch = batch.expect("the recording decodes");
                assert!(
                    batch.boundary().is_none_or(|b| b.loss.is_none()),
                    "replay reports no loss, but {:?}",
                    batch.boundary()
                );
                let segment = batch.metadata().segment().segment_id().value();
                let numbers: Vec<u32> = batch.sample_numbers().iter().map(|n| n.value()).collect();
                numbers.into_iter().map(move |n| (segment, n))
            })
            .collect();
        assert_eq!(
            rows,
            [(0, 0), (0, 1), (0, 2), (0, 3), (1, 0), (1, 1), (1, 2)],
            "every row of both segments"
        );
        assert_eq!(recorder.samples_lost(), 0);
        let sent = std::iter::from_fn(|| proxy.sent.try_recv().ok());
        assert!(sent
            .map(|packet| packet.ptype())
            .all(|ptype| ptype != PacketType::RPC_REQ));
    }

    thread_local! {
        /// The warnings this thread logs while [`warnings_during`] runs.
        static WARNINGS: std::cell::RefCell<Option<Vec<String>>> =
            const { std::cell::RefCell::new(None) };
    }

    /// Keeps each warning a thread logs while that thread captures them.
    struct Capture;

    impl log::Log for Capture {
        fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
            metadata.level() <= log::Level::Warn
        }

        fn log(&self, record: &log::Record<'_>) {
            if !self.enabled(record.metadata()) {
                return;
            }
            WARNINGS.with(|warnings| {
                if let Some(warnings) = warnings.borrow_mut().as_mut() {
                    warnings.push(record.args().to_string());
                }
            });
        }

        fn flush(&self) {}
    }

    /// Runs `run` and returns the warnings it logged on this thread, in order.
    fn warnings_during(run: impl FnOnce()) -> Vec<String> {
        static INSTALL: std::sync::Once = std::sync::Once::new();
        INSTALL.call_once(|| {
            if log::set_logger(&Capture).is_ok() {
                log::set_max_level(log::LevelFilter::Warn);
            }
        });
        WARNINGS.with(|warnings| *warnings.borrow_mut() = Some(Vec::new()));
        run();
        WARNINGS.with(|warnings| warnings.borrow_mut().take().unwrap_or_default())
    }

    /// Steps `recorder` until it watches `route` through `proxy`, and returns the ids of its
    /// watch of the metadata and of its watch of the table.
    fn watches<W: Write>(
        recorder: &mut Recorder<W>,
        proxy: &crate::session::TestProxy,
        route: DeviceRoute,
    ) -> [u16; 2] {
        use crate::proto::rpc::Method;
        use crate::session::{decode, Watch, WATCH};
        use crate::tio::tests::WAIT;

        let deadline = Instant::now() + WAIT;
        let mut watches = [None; 2];
        while watches.contains(&None) {
            assert!(Instant::now() < deadline, "the recorder never watched");
            let wake = Instant::now() + std::time::Duration::from_millis(20);
            recorder.step(Some(wake)).unwrap();
            for packet in std::iter::from_fn(|| proxy.sent.try_recv().ok()) {
                let packet::Payload::ProxyTx(request) = packet.payload() else {
                    continue;
                };
                let Ok(watch) = decode::<Watch>(request.args) else {
                    continue;
                };
                if request.method == Method::ByName(WATCH.as_bytes()) && watch.route == route {
                    watches[usize::from(watch.table)] = Some(request.id.value());
                }
            }
        }
        watches.map(Option::unwrap)
    }

    /// The table of a device in `session`, of `hash`, whose description names the values of
    /// `named`.
    fn named_table(
        session: Option<crate::proto::SessionId>,
        hash: u32,
        named: &[crate::proto::description::Column<'_>],
    ) -> crate::session::RegistryState {
        use crate::proto::description::{Counts, Sink, Writer};
        use crate::session::rpc::RpcRegistry;

        struct Bytes(Vec<u8>);
        impl Sink for Bytes {
            fn put(&mut self, bytes: &[u8]) {
                self.0.extend_from_slice(bytes);
            }
        }
        let mut description = Bytes(Vec::new());
        let counts = Counts {
            columns: u16::try_from(named.len()).unwrap(),
            ..Counts::default()
        };
        let mut writer = Writer::new(&mut description, counts);
        named.iter().for_each(|column| writer.column(column));
        writer.finish();
        let table = RpcRegistry::from_entries(Vec::new(), description.0, Some(hash), session);
        Ok(Arc::new(table))
    }

    /// A recorder warns of each device whose names it cannot keep, as its table timed out or was
    /// refused, has no session, or names a column past what a packet holds.
    #[test]
    fn a_recording_warns_of_the_names_it_cannot_keep() {
        use crate::device::Connection;
        use crate::proto::description::{Column, Names};
        use crate::proto::rpc::RpcError;
        use crate::proto::SessionId;
        use crate::session::rpc::{CallError, RpcErrorPayload, RpcRegistryError};
        use crate::session::tests::packets::description;
        use crate::session::{parts, Session, Update};
        use crate::tio::tests::WAIT;

        let route = DeviceRoute::root();
        let (session, proxy) = Session::test_pair();
        let connection = Connection::over(session);
        let mut recorder = Recorder::new(
            &connection.tree(route),
            Spy::default(),
            RecordMode::Described,
        );
        let [_, watch] = watches(&mut recorder, &proxy, route);
        let long: Vec<String> = (0..40)
            .map(|at| format!("the name of value {at}"))
            .collect();
        let long: Vec<&str> = long.iter().map(String::as_str).collect();
        let named = [Column {
            stream: 1,
            column: 0,
            choice: true,
            names: Names::of(&long),
        }];
        let refused = RpcErrorPayload {
            error: RpcError::NotFound,
            extra: Vec::new(),
        };
        let failed =
            [CallError::Timeout, CallError::DeviceError(refused)].map(RpcRegistryError::from);
        let tables = (failed.iter().cloned().map(Err)).chain([
            named_table(None, 7, &named),
            named_table(Some(SessionId::new(1)), 7, &named),
        ]);
        for packet in description(route, 1) {
            proxy.send(packet);
        }
        for update in tables.map(|table| Update::table(&table)) {
            parts(watch, &update)
                .into_iter()
                .for_each(|part| proxy.send(part));
        }
        let deadline = Instant::now() + WAIT;
        let warned = || WARNINGS.with(|warnings| warnings.borrow().as_ref().map_or(0, Vec::len));
        let warnings = warnings_during(|| {
            while warned() < 4 {
                assert!(Instant::now() < deadline, "the recorder never caught up");
                let wake = Instant::now() + std::time::Duration::from_millis(20);
                recorder.step(Some(wake)).unwrap();
            }
        });

        assert_eq!(
            warnings,
            [
                format!("the recording keeps no names of {route}: {}", failed[0]),
                format!("the recording keeps no names of {route}: {}", failed[1]),
                format!(
                    "the recording keeps no names of {route}, whose table has no session or hash"
                ),
                format!("the names of a column of {route} do not fit a packet"),
            ]
        );
    }

    /// A recording through sessions that name a column's values in turn as nothing, then one way,
    /// then another, exports each row by its own session's names, in a CSV whose header names
    /// the column and in an HDF5 table for each set of names.
    #[test]
    fn an_export_reads_each_session_of_a_recording_by_its_own_names() {
        use crate::data::csv::StreamTable;
        use crate::data::fixtures::metadata_records;
        use crate::data::{Dictionary, LogFile};
        use crate::device::Connection;
        use crate::proto::description::{Column, Names};
        use crate::proto::SessionId;
        use crate::session::{parts, Session, Update};
        use crate::tio::tests::WAIT;

        let route = DeviceRoute::root();
        let (session, proxy) = Session::test_pair();
        let connection = Connection::over(session);
        let spy = Spy::default();
        let tree = connection.tree(route);
        let mut recorder = Recorder::new(&tree, spy.clone(), RecordMode::Described);
        let [described, table] = watches(&mut recorder, &proxy, route);
        let names: [&[&str]; 3] = [&[], &["off", "on"], &["idle", "busy"]];
        for (session, names) in (1..).zip(names) {
            let packets = metadata_records(session).map(|record| {
                let record = match record {
                    wire::Metadata::Column(column) => wire::Metadata::Column(wire::Column {
                        data_type: wire::DataType::U32,
                        ..column
                    }),
                    record => record,
                };
                broadcast(record, route).as_bytes().to_vec().into()
            });
            let named = (!names.is_empty()).then_some(Column {
                stream: 1,
                column: 0,
                choice: true,
                names: Names::of(names),
            });
            let table_of = named_table(Some(SessionId::new(session)), session, named.as_slice());
            let updates = [
                Update::Metadata(Some(packets.to_vec())),
                Update::table(&table_of),
            ];
            for (watch, update) in [described, table].into_iter().zip(&updates) {
                (parts(watch, update).into_iter()).for_each(|part| proxy.send(part));
            }
            proxy.send(Packet::samples(1, 0, 0, &1u32.to_le_bytes(), route).unwrap());
        }
        let last = Packet::heartbeat_session(3, route);
        proxy.send(last.clone());
        let deadline = Instant::now() + WAIT;
        while !spy.written().ends_with(last.as_bytes()) {
            assert!(Instant::now() < deadline, "the recorder never caught up");
            let wake = Instant::now() + std::time::Duration::from_millis(20);
            recorder.step(Some(wake)).unwrap();
        }

        let log = LogFile::from_bytes(spy.written());
        let mut dictionary = Dictionary::default();
        (log.packets().flatten()).for_each(|(_, packet)| dictionary.learn(&packet));
        let batches: Vec<_> = log.scan(false).batches(1).flatten().collect();
        let mut csv = Vec::new();
        let mut rows = StreamTable::new(&batches[0], dictionary.clone(), &mut csv).unwrap();
        (batches.iter()).for_each(|batch| rows.write_batch(batch).unwrap());
        drop(rows);
        let csv: Vec<&str> = (std::str::from_utf8(&csv).unwrap().lines())
            .map(|line| line.split_once(',').map_or(line, |(_, values)| values))
            .collect();
        assert_eq!(csv, ["col,col_name", "1,", "1,on", "1,busy"]);

        #[cfg(feature = "hdf5")]
        {
            use crate::data::export::{Hdf5Appender, RunSplitLevel, SplitPolicy};
            use crate::data::fixtures::flag_meanings;

            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("named.h5");
            let split = (SplitPolicy::Continuous, RunSplitLevel::None);
            let mut export = Hdf5Appender::with_options(&path, false, None, split.0, split.1)
                .unwrap()
                .with_names(dictionary);
            (batches.into_iter()).for_each(|batch| export.write_batch(batch).unwrap());
            export.finish().unwrap();
            let tables = ["stream", "stream_names000001", "stream_names000002"];
            let col = |meanings: &str| Some(vec![("col".to_string(), meanings.to_string())]);
            assert_eq!(
                tables.map(|table| flag_meanings(&path, table)),
                [Some(Vec::new()), col("off on"), col("idle busy")]
            );
        }
    }

    /// Samples the recorder's tap had no room for are counted as lost, and
    /// blamed on the recorder that fell behind, not on the device.
    #[test]
    fn rows_the_recorder_fell_behind_on_are_its_own() {
        use crate::device::stream::PACKET_QUEUE_LEN;
        use crate::device::Connection;
        use crate::session::tests::packets::description;
        use crate::session::Session;
        use crate::tio::tests::WAIT;

        let route = DeviceRoute::root();
        let (session, proxy) = Session::test_pair();
        let connection = Connection::over(session);
        let tree = connection.tree(route);
        let spy = Spy::default();
        let mut recorder = Recorder::new(&tree, spy.clone(), RecordMode::Described);
        // It is offered each packet after the recorder is.
        let tap = tree.recorded();
        let mut record_until = |last: &Packet| {
            let deadline = Instant::now() + WAIT;
            while !spy.written().ends_with(last.as_bytes()) {
                assert!(Instant::now() < deadline, "the recorder never caught up");
                let wake = Instant::now() + std::time::Duration::from_millis(20);
                recorder.step(Some(wake)).unwrap();
            }
        };

        for packet in description(route, 1) {
            proxy.send(packet);
        }
        let first = samples(0, route);
        proxy.send(first.clone());
        record_until(&first);

        // The test's own tap keeps up, so the session's inlet has room for
        // each packet, and only the recorder's tap overflows.
        let held = PACKET_QUEUE_LEN as u32;
        let behind = 8;
        let last = held + behind;
        for number in 1..=last {
            let packet = samples(number, route);
            proxy.send(packet.clone());
            if number % 64 == 0 || number == last {
                let tapped = || tap.recv_timeout(WAIT).expect("the tap carries each packet");
                let is_it = |heard: &Packet| heard.as_bytes() == packet.as_bytes();
                while !matches!(tapped(), Tapped::Packet(heard) if is_it(&heard)) {}
            }
        }
        record_until(&samples(held, route));
        let next = samples(last + 1, route);
        proxy.send(next.clone());
        let warnings = warnings_during(|| record_until(&next));

        assert_eq!(
            recorder.samples_lost(),
            u64::from(behind),
            "the samples the recorder's tap had no room for"
        );
        let blamed: Vec<&String> = warnings
            .iter()
            .filter(|warning| warning.contains("samples"))
            .collect();
        assert_eq!(
            blamed,
            [&format!(
                "the recorder fell behind on {behind} samples of {route}/stream"
            )],
            "the loss is the recorder's"
        );
    }

    mod end_to_end {
        //! Properties of a [`Recorder`] over a live tree.
        //!
        //! # Observations
        //!
        //! The bytes a recorder hands its writer and when it flushes them,
        //! what [`Recorder::bytes_written`], [`Recorder::samples_lost`] and
        //! [`Recorder::flush`] return, and the requests its connection sends
        //! the proxy. The tree is the root of a connection over a session
        //! whose far end the test plays, so the test sends what the tap
        //! carries.
        //!
        //! # Sources
        //!
        //! The doc of [`RecordMode::Raw`], every packet the tap carries, byte
        //! for byte, and no discovery. The doc of [`Recorder::samples_lost`],
        //! the samples the recording lacks as the devices reported them lost.
        //! The doc of [`Recorder::flush`], which flushes the writer and
        //! returns [`RecordError::Write`] if the writer fails to. The doc of
        //! [`Recorder::bytes_written`]. The doc of
        //! [`MAX_SAMPLE_NUMBER`](crate::proto::data::MAX_SAMPLE_NUMBER),
        //! sample numbers wrap at 24 bits. The doc of
        //! [`Change`](crate::data::Change), where time going backward is a
        //! change, and a change other than a rollover stands for any loss
        //! next to it, so its boundary names none.
        //!
        //! # Model
        //!
        //! The tap is what the proxy sent, in order. A device reports a loss
        //! as a gap in a stream's sample numbers, so a stream whose samples
        //! are numbered `a` then a greater `b` lacks `b - a - 1`. A stream
        //! whose numbers go back, or wrap past the 24 bit limit to small
        //! ones, went back in time, which names no loss.
        //!
        //! # Laws
        //!
        //! - R1, round trip. A raw recording is the packets the proxy sent
        //!   back to back, as a second packet receiver of the tree also
        //!   yields them, and `bytes_written` is its length. Source, the doc
        //!   of `Raw`. It rules out a raw recording that drops, reorders or
        //!   adds packets, and a stream that changes every packet for every
        //!   receiver alike.
        //! - R2, postcondition. A raw recorder sends the proxy nothing, so
        //!   the first packet the connection sends after it has recorded
        //!   everything is a request the test makes. Source, the doc of
        //!   `Raw`, no discovery. It rules out a raw recorder that follows the
        //!   metadata of the devices it hears, or calls their RPCs.
        //! - R3, postcondition. A described recording of described devices
        //!   reports the sum of the gaps in each stream's sample numbers lost,
        //!   none when nothing skips, and none for a step back or a wrap.
        //!   Source, the doc of `samples_lost` and the model. It rules out a
        //!   count fixed at 0 or 1, one that sums the gaps of a device's
        //!   streams together, and one that counts a step back as a loss.
        //! - R4, postcondition. Once `flush` returns, the writer has flushed
        //!   every byte written, and a writer that fails to flush gives
        //!   `RecordError::Write`. Source, the doc of `flush`. It rules out a
        //!   flush that never reaches the writer.
        //!
        //! # Generator obligations
        //!
        //! For R1 and R2, 1 to 16 packets of samples, heartbeats with and
        //! without a session, metadata records, link statuses and setting
        //! announcements, from routes of 0 to 2 hops. For R3, one or two
        //! devices at routes of 0 to 2 hops, each of two streams, and 1 to 24
        //! sample packets among the streams. Each stream starts at 0 or 3
        //! below the 24 bit limit. Each step skips 0 to 3 samples, no skip
        //! half the time, or goes back 1 to 3 samples one time in four, and a
        //! skip past the limit wraps. A writer that flushes and one that
        //! fails to, for each.
        //!
        //! # Exclusions
        //!
        //! What a described recording holds besides samples, metadata and the
        //! markers replay needs. [`RecordMode::Described`] does not say it
        //! holds nothing else, so whether a setting other than a stop is
        //! written is not checked. Whether a described recorder follows a
        //! device it already follows again, which only a proxy that answers
        //! the watches would show.
        //!
        //! # Examples that stay
        //!
        //! None.

        use super::*;
        use crate::data::fixtures::metadata_records;
        use crate::device::Connection;
        use crate::proto::data::MAX_SAMPLE_NUMBER;
        use crate::session::tests::packets::{announcement, broadcast, samples};
        use crate::session::{decode, Watch, WATCH};
        use crate::session::{Session, TestProxy};
        use crate::tio::tests::WAIT;
        use proptest::prelude::*;
        use std::collections::{BTreeMap, BTreeSet};
        use std::time::Duration;

        fn route_of(hops: &[u8]) -> DeviceRoute {
            DeviceRoute::from_hops(hops).unwrap()
        }

        fn hops() -> impl Strategy<Value = Vec<u8>> {
            prop::collection::vec(0u8..3, 0..=2)
        }

        /// One packet a device sends, from the route of `hops`.
        fn tapped() -> impl Strategy<Value = Packet> {
            let route = hops().prop_map(|hops| route_of(&hops));
            (route, 0u8..6, any::<u16>()).prop_map(|(route, kind, n)| match kind {
                0 => samples(u32::from(n), route),
                1 => Packet::heartbeat(route),
                2 => Packet::heartbeat_session(u32::from(n), route),
                3 => broadcast(metadata_records(1)[usize::from(n % 4)], route),
                4 => Packet::link(LinkStatus::SensorReconnected).with_route(route),
                _ => announcement("test.amplitude", Some(u32::from(n)), &[1], route),
            })
        }

        /// A connection's root tree over a session whose far end the test
        /// plays.
        fn tree() -> (Connection, DeviceTree, TestProxy) {
            let (session, proxy) = Session::test_pair();
            let connection = Connection::over(session);
            let tree = connection.tree(DeviceRoute::root());
            (connection, tree, proxy)
        }

        /// Steps `recorder` until `done` holds, or fails the case at
        /// [`WAIT`].
        fn record_until<W: Write>(
            recorder: &mut Recorder<W>,
            done: impl Fn(&Recorder<W>) -> bool,
        ) -> Result<(), TestCaseError> {
            let deadline = Instant::now() + WAIT;
            while !done(recorder) {
                prop_assert!(Instant::now() < deadline, "the recorder never caught up");
                let wake = Instant::now() + Duration::from_millis(20);
                prop_assert!(recorder.step(Some(wake)).is_ok());
            }
            Ok(())
        }

        /// Checks R4 of `recorder` over `spy`.
        fn check_flush(recorder: &mut Recorder<Spy>, spy: &Spy) -> Result<(), TestCaseError> {
            let fails = crate::chan::lock(&spy.0).fails;
            match (fails, recorder.flush()) {
                (false, Ok(())) => {
                    let seen = crate::chan::lock(&spy.0);
                    prop_assert_eq!(seen.flushed.last().copied(), Some(seen.written.len()));
                }
                (true, Err(RecordError::Write(_))) => {}
                (fails, outcome) => {
                    prop_assert!(
                        false,
                        "a writer that fails {} flushed with {:?}",
                        fails,
                        outcome
                    )
                }
            }
            Ok(())
        }

        /// Whether `packet` asks the proxy to watch the device at `route`.
        fn watches(packet: &Packet, route: DeviceRoute) -> bool {
            let packet::Payload::ProxyTx(request) = packet.payload() else {
                return false;
            };
            request.method == crate::proto::rpc::Method::ByName(WATCH.as_bytes())
                && decode::<Watch>(request.args).is_ok_and(|watch| watch.route == route)
        }

        /// Every packet the connection sends, up to and including the watch
        /// of `last`.
        fn sent_until(proxy: &TestProxy, last: DeviceRoute) -> Vec<Packet> {
            let mut sent = Vec::new();
            loop {
                let packet = proxy
                    .sent
                    .recv_timeout(WAIT)
                    .expect("the watch of the last route");
                let done = watches(&packet, last);
                sent.push(packet);
                if done {
                    return sent;
                }
            }
        }

        /// The records of a device in session 1 with streams 1 and 2, each as
        /// the fixtures' one stream describes it.
        fn two_streams(route: DeviceRoute) -> Vec<Packet> {
            let [device, stream, segment, column] = metadata_records(1);
            let (
                wire::Metadata::Device(device),
                wire::Metadata::Stream(stream),
                wire::Metadata::Segment(segment),
                wire::Metadata::Column(column),
            ) = (device, stream, segment, column)
            else {
                panic!("the fixtures describe a device, a stream, a segment and a column");
            };
            let mut records = vec![wire::Metadata::Device(wire::Device {
                n_streams: 2,
                ..device
            })];
            for id in [StreamId::new(1), StreamId::new(2)] {
                records.extend([
                    wire::Metadata::Stream(wire::Stream {
                        stream_id: id,
                        ..stream
                    }),
                    wire::Metadata::Segment(wire::Segment {
                        stream_id: id,
                        ..segment
                    }),
                    wire::Metadata::Column(wire::Column {
                        stream_id: id,
                        ..column
                    }),
                ]);
            }
            records
                .into_iter()
                .map(|record| broadcast(record, route))
                .collect()
        }

        /// One step of a stream's sample numbers, a skip of 0 to 3 samples
        /// forward or a step back of 1 to 3.
        #[derive(Debug, Clone, Copy)]
        enum Stride {
            Skip(u32),
            Back(u32),
        }

        fn stride() -> impl Strategy<Value = Stride> {
            prop_oneof![
                2 => Just(Stride::Skip(0)),
                1 => (1u32..4).prop_map(Stride::Skip),
                1 => (1u32..4).prop_map(Stride::Back),
            ]
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(32))]

            /// R1, R2 and R4. A raw recording is the tap, and asks the proxy
            /// for nothing.
            #[test]
            fn a_raw_recording_is_the_tap_and_asks_nothing(
                sent in prop::collection::vec(tapped(), 1..=16),
                fails in any::<bool>(),
            ) {
                let (_connection, tree, proxy) = tree();
                let tap = tree.packets();
                let spy = Spy::failing(fails);
                let mut recorder = Recorder::new(&tree, spy.clone(), RecordMode::Raw);
                for packet in &sent {
                    proxy.send(packet.clone());
                }
                let expected: Vec<u8> = sent
                    .iter()
                    .flat_map(|packet| packet.as_bytes().to_vec())
                    .collect();
                let mut tapped = Vec::new();
                for _ in &sent {
                    let packet = tap.recv_timeout(WAIT).expect("the tap carries each packet");
                    tapped.extend_from_slice(packet.as_bytes());
                }
                prop_assert_eq!(&tapped, &expected, "the tap is what the proxy sent");

                record_until(&mut recorder, |recorder| {
                    recorder.bytes_written() >= expected.len() as u64
                })?;
                prop_assert_eq!(spy.written(), expected.clone());
                prop_assert_eq!(recorder.bytes_written(), expected.len() as u64);
                check_flush(&mut recorder, &spy)?;

                // Every route the generator makes sorts before `/255`, so a
                // watch of one is requested no later than this one, and
                // anything else the recorder sent is already on its way.
                let last = route_of(&[255]);
                let _followed = tree.device(last).unwrap().metadata_updates();
                let asked = sent_until(&proxy, last);
                prop_assert_eq!(asked.len(), 1, "the recorder sent {:?}", asked);
            }

            /// R3 and R4. A described recording counts the samples its
            /// devices' streams skipped.
            #[test]
            fn a_described_recording_counts_the_samples_skipped(
                devices in prop::collection::btree_set(hops(), 1..=2),
                start in prop_oneof![Just(0), Just(MAX_SAMPLE_NUMBER - 3)],
                samples in prop::collection::vec(
                    (any::<prop::sample::Index>(), 1u8..=2, stride()),
                    1..=24,
                ),
                fails in any::<bool>(),
            ) {
                let devices: Vec<DeviceRoute> = devices.iter().map(|hops| route_of(hops)).collect();
                let (_connection, tree, proxy) = tree();
                let spy = Spy::failing(fails);
                let mut recorder = Recorder::new(&tree, spy.clone(), RecordMode::Described);
                for &route in &devices {
                    for packet in two_streams(route) {
                        proxy.send(packet);
                    }
                }
                let mut last_number: BTreeMap<(DeviceRoute, u8), u32> = BTreeMap::new();
                // Rows numbered at or below the last rows of their segment
                // are of a new acquisition whose record never comes, so the
                // stream's later rows wait and count no loss.
                let mut waiting = BTreeSet::new();
                let mut lost = 0;
                for (device, stream, stride) in &samples {
                    let route = devices[device.index(devices.len())];
                    let key = (route, *stream);
                    let number = match (last_number.get(&key), stride) {
                        (None, _) => start,
                        (Some(&before), Stride::Back(back)) if before >= *back => before - back,
                        (Some(&before), Stride::Back(_)) => before + 1,
                        (Some(&before), Stride::Skip(skip)) => {
                            let after = before + 1 + skip;
                            match after > MAX_SAMPLE_NUMBER {
                                true => after - MAX_SAMPLE_NUMBER - 1,
                                false => {
                                    if !waiting.contains(&key) {
                                        lost += u64::from(*skip);
                                    }
                                    after
                                }
                            }
                        }
                    };
                    if last_number.get(&key).is_some_and(|&before| number <= before) {
                        waiting.insert(key);
                    }
                    last_number.insert(key, number);
                    let packet = Packet::samples(*stream, 0, number, &[0; 4], route).unwrap();
                    proxy.send(packet);
                }
                let last = Packet::heartbeat_session(1, devices[0]);
                proxy.send(last.clone());

                record_until(&mut recorder, |_| spy.written().ends_with(last.as_bytes()))?;
                prop_assert_eq!(recorder.samples_lost(), lost);
                prop_assert_eq!(recorder.bytes_written(), spy.written().len() as u64);
                check_flush(&mut recorder, &spy)?;
            }
        }
    }
}
