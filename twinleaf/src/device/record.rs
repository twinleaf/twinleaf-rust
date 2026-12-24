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

#[cfg(test)]
impl<W: Write> Recorder<W> {
    /// Returns a described recorder into `writer` of what `tap` carries.
    pub(super) fn of(tap: Receiver<Tapped>, writer: W) -> Recorder<W> {
        Recorder {
            tap: Tap::Described(tap),
            writer: LogWriter::new(writer, RecordMode::Described),
        }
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
    use crate::data::{Dictionary, LogFile, PacketParser};
    use crate::device::stream::Tapped;
    use crate::device::tests::fixtures::open_through;
    use crate::proto::description::{Column, Counts, Names, Writer};
    use crate::proto::{DeviceRoute, SessionId};
    use crate::proxy::tests::fixtures::proxied;
    use crate::session::rpc::{CallError, RpcRegistry, RpcRegistryError};
    use crate::session::tests::packets::{description, samples};
    use crate::session::{RegistryState, Scope, Sink};
    use crate::tio::tests::WAIT;
    use std::cell::RefCell;
    use std::io::BufWriter;
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    /// The RPC table of the device in `session`, of `hash`, which gives the values of the column of
    /// stream 1 `names`.
    fn named_table(session: Option<u32>, hash: u32, names: &[&str]) -> RegistryState {
        struct Bytes(Vec<u8>);
        impl crate::proto::description::Sink for Bytes {
            fn put(&mut self, bytes: &[u8]) {
                self.0.extend_from_slice(bytes);
            }
        }
        let mut description = Bytes(Vec::new());
        let counts = Counts {
            columns: 1,
            ..Counts::default()
        };
        let mut writer = Writer::new(&mut description, counts);
        writer.column(&Column {
            stream: 1,
            column: 0,
            choice: true,
            names: Names::of(names),
        });
        writer.finish();
        let session = session.map(SessionId::new);
        let table = RpcRegistry::from_entries(Vec::new(), description.0, Some(hash), session);
        Ok(Arc::new(table))
    }

    /// The names the file at `path` keeps of the columns of the status stream.
    fn names(path: &Path) -> Vec<Vec<String>> {
        let (log, mut names) = (LogFile::open(path).unwrap(), Dictionary::default());
        (log.packets().flatten()).for_each(|(_, packet)| names.learn(&packet));
        let scan = log.scan(false);
        let status =
            (scan.batches(1).flatten()).find(|batch| batch.stream_key().stream_id.value() == 2);
        let named = |batch: &crate::data::SampleBatch| {
            (batch.schema().columns())
                .filter_map(|column| names.names(batch.metadata(), column.index()))
                .map(|column| column.names.clone())
                .collect()
        };
        status.as_ref().map_or(Vec::new(), named)
    }

    /// A recording through a proxy holds what the proxy sends until it says
    /// it stopped. A raw one is what a packet receiver gets. A described one
    /// has the names of the device's columns, whether the device's table
    /// loads while it records or was loaded before.
    #[test]
    fn a_recording_holds_what_the_proxy_sends_until_it_stops() {
        let (_device, proxy) = proxied();
        let connection = open_through(&proxy, "auto").unwrap();
        let tree = connection.tree(DeviceRoute::root());
        let tap = tree.packets();
        let record = |mode| {
            let file = tempfile::NamedTempFile::new().unwrap();
            let path = file.path().to_path_buf();
            (Recorder::new(&tree, file, mode), path)
        };
        let modes = [RecordMode::Raw, RecordMode::Described];
        let mut recordings = Vec::from(modes.map(&record));
        let deadline = Instant::now() + WAIT;
        let due = [vec!["inactive", "heating", "locked"], vec!["sensor"]];
        while recordings.len() < 3 || names(&recordings[2].1) != due {
            assert!(Instant::now() < deadline, "the names were not recorded");
            if recordings.len() < 3 && names(&recordings[1].1) == due {
                recordings.push(record(RecordMode::Described));
            }
            for (recorder, _) in &mut recordings {
                let wake = Instant::now() + Duration::from_millis(25);
                recorder.step(Some(wake)).unwrap();
            }
        }

        proxy.shutdown();

        for (recorder, _) in &mut recordings {
            let ended = std::iter::repeat_with(|| recorder.step(Some(deadline)))
                .find(|step| !matches!(step, Ok(Step::Running)));
            assert_eq!(ended.unwrap().unwrap_err().to_string(), "the proxy stopped");
        }
        let tapped = std::iter::from_fn(|| tap.try_recv().ok().flatten());
        let tapped: Vec<u8> = tapped
            .flat_map(|packet| packet.as_bytes().to_vec())
            .collect();
        let raw = std::fs::read(&recordings[0].1).unwrap();
        assert!(!raw.is_empty() && tapped.ends_with(&raw));
    }

    thread_local!(static WARNINGS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) });

    /// Keeps the warnings of each thread.
    struct Capture;

    impl log::Log for Capture {
        fn enabled(&self, _: &log::Metadata<'_>) -> bool {
            true
        }
        fn log(&self, record: &log::Record<'_>) {
            WARNINGS.with_borrow_mut(|warnings| warnings.push(record.args().to_string()));
        }
        fn flush(&self) {}
    }

    /// A recorder warns of the names it cannot keep and of the rows it fell
    /// behind on, which count as lost. It fails to flush as its writer does.
    #[test]
    fn a_recorder_says_what_its_recording_lacks() {
        let route = DeviceRoute::root();
        let mut parser = PacketParser::new(false);
        for packet in description(route, 1) {
            parser.push_packet(&packet).unwrap();
        }
        let (mut sink, tap) = Sink::new(9, Scope::point(route));
        let long = ["the name of one value"; 40];
        let refused = RpcRegistryError::from(CallError::Timeout);
        let why = refused.to_string();
        for tapped in [
            Tapped::Described(parser.metadata(route).unwrap()),
            Tapped::Packet(samples(0, route)),
            Tapped::Named(route, Err(refused)),
            Tapped::Named(route, named_table(None, 7, &long)),
            Tapped::Named(route, named_table(Some(1), 7, &long)),
        ] {
            sink.lane.send(tapped);
        }
        sink.lane.lag(8);
        sink.lane.send(Tapped::Packet(samples(9, route)));
        log::set_logger(&Capture).unwrap();
        log::set_max_level(log::LevelFilter::Warn);

        let mut full = [0; 0];
        let writer = BufWriter::with_capacity(1 << 16, &mut full[..]);
        let mut recorder = Recorder::of(tap, writer);
        let step = recorder.step(Some(Instant::now() + WAIT));
        assert_eq!(step.unwrap(), Step::Running);
        assert_eq!(
            WARNINGS.take(),
            [
                format!("the recording keeps no names of {route}: {why}"),
                format!(
                    "the recording keeps no names of {route}, whose table has no session or hash"
                ),
                format!("the names of a column of {route} do not fit a packet"),
                "dropped 8 packets before they could be recorded".to_string(),
                format!("the recorder fell behind on 8 samples of {route}/stream"),
            ]
        );
        assert_eq!(recorder.samples_lost(), 8);
        assert!(matches!(recorder.flush(), Err(RecordError::Write(_))));
    }
}
