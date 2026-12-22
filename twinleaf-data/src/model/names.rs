//! The names a device's description gives the values of its stream columns, and the record of
//! them a recording keeps for each session of each device.

use super::sample::ColumnData;
use super::schema::StreamMetadataSnapshot;
use crate::proto::data::DeviceView;
use crate::proto::description::{Column, Counts, Description, Names, Sink, Writer};
use crate::proto::names::Record;
use crate::proto::packet::{Checked, Packet, PacketType, Payload};
use crate::proto::{ColumnId, DeviceRoute, SessionId, StreamId};
use std::collections::BTreeMap;

/// The names of the values of one stream column, as a device's description gives them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnNames {
    /// The stream's id.
    pub stream: u8,
    /// The column's position in its stream.
    pub column: u8,
    /// Whether a value is the position of one name. Without it, each name is that of one bit of
    /// the value, from bit zero.
    pub choice: bool,
    /// The names.
    pub names: Vec<String>,
}

impl ColumnNames {
    /// The stream columns whose values `description` names.
    pub fn of(description: &Description<'_>) -> Vec<ColumnNames> {
        (description.columns())
            .map(|column| ColumnNames {
                stream: column.stream,
                column: column.column,
                choice: column.choice,
                names: column.names.iter().map(str::to_string).collect(),
            })
            .collect()
    }

    /// What `value` reads as, the name of its choice or the names of its bits joined by `|`, or
    /// `None` where it or a bit it sets has no name.
    pub fn label(&self, value: ColumnData) -> Option<String> {
        let named = |at: u64| {
            let name = usize::try_from(at).ok().and_then(|at| self.names.get(at));
            name.filter(|name| !name.is_empty())
        };
        let unsigned = match value {
            ColumnData::U8(value) => Some(u64::from(value)),
            ColumnData::U16(value) => Some(u64::from(value)),
            ColumnData::U32(value) => Some(u64::from(value)),
            ColumnData::U64(value) => Some(value),
            ColumnData::I8(_) | ColumnData::I16(_) | ColumnData::I32(_) | ColumnData::I64(_) => {
                None
            }
            ColumnData::F32(_) | ColumnData::F64(_) | ColumnData::Unknown => None,
        };
        match (self.choice, unsigned) {
            (true, Some(value)) => named(value).cloned(),
            (false, Some(value)) => (0..u64::BITS)
                .filter(|bit| value >> bit & 1 == 1)
                .map(|bit| named(u64::from(bit)).map(String::as_str))
                .collect::<Option<Vec<_>>>()
                .map(|names| names.join("|")),
            (true | false, None) => None,
        }
    }

    /// The packet a recording keeps these names in, for `device` at `route` with its table of
    /// `hash`, or `None` where they do not fit one.
    pub(crate) fn record(
        &self,
        route: DeviceRoute,
        device: DeviceView<'_>,
        hash: u32,
    ) -> Option<Vec<u8>> {
        struct Bytes(Vec<u8>);
        impl Sink for Bytes {
            fn put(&mut self, bytes: &[u8]) {
                self.0.extend_from_slice(bytes);
            }
        }
        let mut description = Bytes(Vec::new());
        let names: Vec<&str> = self.names.iter().map(String::as_str).collect();
        let counts = Counts {
            columns: 1,
            ..Counts::default()
        };
        let mut writer = Writer::new(&mut description, counts);
        writer.column(&Column {
            stream: self.stream,
            column: self.column,
            choice: self.choice,
            names: Names::of(&names),
        });
        writer.finish();
        let record = Record {
            session: device.session().value(),
            hash,
            name: device.name(),
            serial: device.serial(),
            description: &description.0,
        };
        let mut packet = [0; Packet::MAX_SIZE];
        let len = record.write(route, &mut packet).ok()?;
        Some(packet[..len].to_vec())
    }
}

/// What a recording keeps of one session of one device, who it is, the hash of its table and the
/// names it gives its columns.
#[derive(Debug, Clone)]
struct Session {
    name: String,
    serial: String,
    hash: u32,
    columns: Vec<ColumnNames>,
}

/// The names of stream columns a recording keeps, for each session of each device.
#[derive(Debug, Clone, Default)]
pub struct Dictionary(BTreeMap<(DeviceRoute, SessionId), Session>);

impl Dictionary {
    /// Learns the names `packet` keeps, if it is a recording's record of them, those of the first
    /// table a session holds.
    pub fn learn(&mut self, packet: &Checked<'_>) {
        let Payload::Unknown(PacketType::NAMES, payload) = packet.payload() else {
            return;
        };
        let Some(record) = Record::parse(payload) else {
            return;
        };
        let Ok(description) = Description::parse(record.description) else {
            return;
        };
        let key = (packet.route(), SessionId::new(record.session));
        let held = self.0.entry(key).or_insert_with(|| Session {
            name: record.name.to_string(),
            serial: record.serial.to_string(),
            hash: record.hash,
            columns: Vec::new(),
        });
        if held.hash == record.hash {
            held.columns.extend(ColumnNames::of(&description));
        }
    }

    /// Whether a session of the device at `route` names the values of `column` of its stream
    /// `stream`.
    pub fn named(&self, route: DeviceRoute, stream: StreamId, column: ColumnId) -> bool {
        (self.0.iter())
            .filter(|((at, _), _)| *at == route)
            .flat_map(|(_, held)| &held.columns)
            .any(|names| (names.stream, names.column) == (stream.value(), column.value()))
    }

    /// The names of `column` of the stream `metadata` describes, as its device names them in its
    /// session.
    pub fn names(
        &self,
        metadata: &StreamMetadataSnapshot,
        column: ColumnId,
    ) -> Option<&ColumnNames> {
        let device = metadata.device();
        let held = self.0.get(&(metadata.route(), device.session()))?;
        let stream = metadata.stream_key().stream_id.value();
        ((held.name.as_str(), held.serial.as_str()) == (device.name(), device.serial()))
            .then(|| {
                held.columns
                    .iter()
                    .find(|names| (names.stream, names.column) == (stream, column.value()))
            })
            .flatten()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A choice reads as its name and bits as theirs joined, none set as nothing, and a value
    /// with no name, a bit with none, an empty name and a signed or float value as none.
    #[test]
    fn a_value_reads_as_its_names_or_as_none() {
        let names = |choice| ColumnNames {
            stream: 1,
            column: 0,
            choice,
            names: ["low", "", "high"].map(String::from).to_vec(),
        };
        let (choice, bits) = (names(true), names(false));
        let read = [
            choice.label(ColumnData::U8(0)),
            choice.label(ColumnData::U16(2)),
            choice.label(ColumnData::U32(1)),
            choice.label(ColumnData::U64(3)),
            choice.label(ColumnData::I8(0)),
            bits.label(ColumnData::U8(0b101)),
            bits.label(ColumnData::U8(0)),
            bits.label(ColumnData::U8(0b011)),
            bits.label(ColumnData::U64(1 << 63)),
            bits.label(ColumnData::F32(1.0)),
        ];
        let named = |name: &str| Some(name.to_string());
        assert_eq!(
            read,
            [
                named("low"),
                named("high"),
                None,
                None,
                None,
                named("low|high"),
                named(""),
                None,
                None,
                None
            ]
        );
    }

    /// A session reads by the names of the first table it holds and of no table of another hash,
    /// and a device other than the one that named them reads by none.
    #[test]
    fn a_session_reads_by_its_own_devices_first_table() {
        use crate::fixtures::{checked, column, device, metadata, segment, stream};
        use crate::proto::data::{DataType, Device};

        let route = DeviceRoute::root();
        let at = |device| {
            metadata(
                route,
                device,
                stream(1),
                segment(1),
                &[column(1, 0, DataType::U8)],
            )
        };
        let (own, other) = (
            at(device()),
            at(Device {
                serial: "SN999",
                ..device()
            }),
        );
        let named = |column, hash| {
            let names = ["off", "on"].map(String::from).to_vec();
            let names = ColumnNames {
                stream: 1,
                column,
                choice: true,
                names,
            };
            names.record(route, own.device(), hash).unwrap()
        };
        let mut dictionary = Dictionary::default();
        [named(0, 7), named(1, 8)]
            .iter()
            .for_each(|packet| dictionary.learn(&checked(packet)));
        let read = |metadata, column| {
            dictionary
                .names(metadata, ColumnId::new(column))
                .map(|names| names.column)
        };
        assert_eq!(
            [read(&own, 0), read(&own, 1), read(&other, 0)],
            [Some(0), None, None]
        );
    }
}
