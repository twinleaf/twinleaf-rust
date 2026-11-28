//! The streams there are to read.
//!
//! A device says what its streams are, and so does a recording. A checker
//! that is handed them can type a source from its stream's name alone, so
//! that `source a = field` needs no rate, channels or unit written beside
//! it.

use super::units::UnitExpr;
use crate::signal::Unit;

/// One column of a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    /// The unit as the device writes it. Empty where it gives none.
    pub unit: String,
}

impl Column {
    /// The unit as the language labels it. A text the language cannot read
    /// as a unit is no unit.
    pub fn label(&self) -> Unit {
        UnitExpr::parse(&self.unit).map_or_else(Unit::none, |unit| unit.label())
    }
}

/// A stream of a device, as the device describes it.
#[derive(Debug, Clone, PartialEq)]
pub struct Stream {
    /// Where the device is in the tree. These are the hops of `/0/1`, and
    /// none for a device at the root.
    pub route: Vec<u8>,
    pub name: String,
    /// Samples per second.
    pub rate: f64,
    pub columns: Vec<Column>,
}

impl Stream {
    /// The stream as a path names it, such as `/0/field`.
    pub fn path(&self) -> String {
        let mut path = String::new();
        for hop in &self.route {
            path.push_str(&format!("/{hop}"));
        }
        format!("{path}/{}", self.name)
    }

    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|column| column.name == name)
    }
}

/// Every stream known to be there, in the order each was first noted.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Streams {
    known: Vec<Stream>,
}

impl Streams {
    pub fn new() -> Self {
        Self::default()
    }

    /// Notes a stream, in place of what was known of it. Returns whether
    /// that told anything new.
    pub fn note(&mut self, stream: Stream) -> bool {
        match self
            .known
            .iter_mut()
            .find(|known| known.route == stream.route && known.name == stream.name)
        {
            Some(known) if *known == stream => false,
            Some(known) => {
                *known = stream;
                true
            }
            None => {
                self.known.push(stream);
                true
            }
        }
    }

    /// The stream called `name` of the device at `route`.
    pub fn get(&self, route: &[u8], name: &str) -> Option<&Stream> {
        self.known
            .iter()
            .find(|known| known.route == route && known.name == name)
    }

    /// The streams called `name`, of whatever device.
    pub fn named(&self, name: &str) -> Vec<&Stream> {
        self.known
            .iter()
            .filter(|known| known.name == name)
            .collect()
    }

    pub fn iter(&self) -> impl Iterator<Item = &Stream> {
        self.known.iter()
    }

    pub fn is_empty(&self) -> bool {
        self.known.is_empty()
    }

    /// How a source would name each stream. That is the name alone where one
    /// device has a stream of that name, and the path where several do.
    pub fn names(&self) -> Vec<String> {
        self.known
            .iter()
            .map(|stream| {
                if self.named(&stream.name).len() == 1 {
                    stream.name.clone()
                } else {
                    stream.path()
                }
            })
            .collect()
    }
}

impl FromIterator<Stream> for Streams {
    fn from_iter<I: IntoIterator<Item = Stream>>(streams: I) -> Self {
        let mut known = Self::new();
        for stream in streams {
            known.note(stream);
        }
        known
    }
}
