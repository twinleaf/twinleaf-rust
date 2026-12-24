//! [`RpcInfo`], one entry of a table as a host shows it, as JSON and in words.

use super::{
    Channel, RpcAccess, RpcDescriptor, RpcEnd, RpcKind, RpcMetaExt, RpcRange, RpcRegistry,
    RpcRelation, RpcTarget, RpcValueType,
};
use serde::Serialize;

/// One entry of a table with what the device states of it and what the rest of
/// the table says of it. As JSON, a fact the device does not state is left out.
#[derive(Serialize, Clone, Debug, PartialEq)]
pub struct RpcInfo {
    /// The name a call uses.
    pub name: String,
    /// The type it takes and returns, or `None` for none.
    #[serde(rename = "type")]
    pub kind: Option<String>,
    /// The class of value a person types for it, which is `int`, `float`,
    /// `bool`, `string`, `bytes` as hex, or `none`.
    pub class: &'static str,
    /// The least and greatest value, as text, the device's stated range or
    /// else the values an integer's type encodes.
    pub min: Option<String>,
    /// See `min`.
    pub max: Option<String>,
    /// Whether `min` and `max` are a range the device states.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub ranged: bool,
    /// The distance between values of a stated range, as text.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,
    /// The most bytes a string holds, or the bytes a byte array holds.
    pub length: Option<u8>,
    /// Whether a call of it runs it, with no value.
    pub action: bool,
    /// `read`, `write`, both, or neither for an action.
    pub access: &'static [&'static str],
    /// Whether a save keeps its value.
    pub persistent: bool,
    /// Whether a call with no argument reads its value.
    pub readable: bool,
    /// What it is for, as [`Channel::name`] names it, or `None` where nothing
    /// says.
    pub channel: Option<&'static str>,
    /// What it is, `request`, `view`, `report`, `action` or `reason`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<&'static str>,
    /// The unit of its value, left out for none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// The position among the table's groups of the group it lies in.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<usize>,
    /// Its name without the name of its group.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// The request a write of this view moves.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sets: Option<RpcEnd>,
    /// The entry that takes no value above this one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caps: Option<RpcEnd>,
    /// The entry that takes no value below this one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub floors: Option<RpcEnd>,
    /// The entry whose true value locks this one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owned_by: Option<RpcEnd>,
    /// The entries this one takes no value above, the lowest of them holding.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub capped_by: Vec<RpcEnd>,
    /// The entries this one takes no value below, the highest of them holding.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub floored_by: Vec<RpcEnd>,
    /// The value whose write asks a person first, `true`, `false` or `always`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirm: Option<&'static str>,
    /// The names of its values, the value being a name's position.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub choices: Vec<String>,
    /// The names of its value's bits, from bit zero.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub bits: Vec<String>,
    /// What a change to it moves.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub moves: Vec<RpcEnd>,
    /// What moves it.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub follows: Vec<RpcEnd>,
    /// What the source of the device's firmware says of it, where
    /// [`RpcRegistry::sentences`] finds that.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub about: Option<String>,
}

impl RpcInfo {
    /// Returns the entry `desc` of `table`, with what the device states of it
    /// and of the entries and edges that name it.
    pub fn new(table: &RpcRegistry, desc: &RpcDescriptor) -> RpcInfo {
        let access = match desc.meta.access() {
            RpcAccess::ReadWrite => &["read", "write"][..],
            RpcAccess::ReadOnly => &["read"],
            RpcAccess::WriteOnly => &["write"],
            RpcAccess::Action => &[],
        };
        let (class, encoded, length) = match desc.meta.text_type() {
            RpcValueType::Unit | RpcValueType::Raw { .. } => ("none", None, None),
            RpcValueType::Int { signed, size } => {
                let bits = u32::from(size) * 8 - u32::from(signed);
                let (min, max) = (-(i128::from(signed) << bits), (1i128 << bits) - 1);
                ("int", Some((min.to_string(), max.to_string(), None)), None)
            }
            RpcValueType::Float { .. } => ("float", None, None),
            RpcValueType::Bool => ("bool", None, None),
            RpcValueType::String { max_len } => ("string", None, max_len.map(|len| len.get())),
            RpcValueType::Bytes { len } => ("bytes", None, len.map(|len| len.get())),
        };
        let stated = desc.range.map(|range| match range {
            RpcRange::Uint { min, max, step, .. } => (
                min.to_string(),
                max.to_string(),
                step.map(|step| step.to_string()),
            ),
            RpcRange::Int { min, max, step, .. } => (
                min.to_string(),
                max.to_string(),
                step.map(|step| step.to_string()),
            ),
            RpcRange::Float {
                size,
                min,
                max,
                step,
            } => {
                let text = |value: f64| match size == 4 {
                    true => (value as f32).to_string(),
                    false => value.to_string(),
                };
                (text(min), text(max), step.map(text))
            }
        });
        let (min, max, step) = stated
            .or(encoded)
            .map_or((None, None, None), |(min, max, step)| {
                (Some(min), Some(max), step)
            });
        let kind = Some(desc.meta.type_str()).filter(|name| !name.is_empty());
        let role = match desc.kind {
            RpcKind::Unstated => None,
            RpcKind::Request => Some("request"),
            RpcKind::View => Some("view"),
            RpcKind::Report => Some("report"),
            RpcKind::Action => Some("action"),
            RpcKind::Reason => Some("reason"),
        };
        let (sets, caps, floors, owned_by) = match &desc.relation {
            RpcRelation::None => (None, None, None, None),
            RpcRelation::ViewOf(of) => (Some(of.into()), None, None, None),
            RpcRelation::UpperLimitOf(of) => (None, Some(of.into()), None, None),
            RpcRelation::LowerLimitOf(of) => (None, None, Some(of.into()), None),
            RpcRelation::OwnedBy(by) => (None, None, None, Some(by.into())),
        };
        let this = RpcTarget::Entry(desc.full_name.clone());
        let bounds = |relation: fn(RpcTarget) -> RpcRelation| {
            (table.iter())
                .filter(|other| other.relation == relation(this.clone()))
                .map(|other| RpcEnd::Entry(other.full_name.clone()))
                .collect()
        };
        let confirm = match (desc.asks(&[1]), desc.asks(&[0])) {
            (false, false) => None,
            (true, true) => Some("always"),
            (true, false) => Some("true"),
            (false, true) => Some("false"),
        };
        let (choices, bits) = match desc.marks.choice {
            true => (desc.names.clone(), Vec::new()),
            false => (Vec::new(), desc.names.clone()),
        };
        let end = RpcEnd::Entry(desc.full_name.clone());
        let edges = table.edges();
        RpcInfo {
            name: desc.full_name.clone(),
            class,
            ranged: desc.range.is_some(),
            min,
            max,
            step,
            length,
            action: desc.channel() == Some(Channel::Action)
                || (access.is_empty() && kind.is_none()),
            kind,
            access,
            persistent: desc.meta.is_persistent(),
            readable: desc.is_readable(),
            channel: desc.channel().map(Channel::name),
            role,
            unit: Some(desc.unit.clone()).filter(|unit| !unit.is_empty()),
            group: desc.group,
            label: (desc.group)
                .and_then(|group| desc.full_name.strip_prefix(&table.groups()[group].name))
                .and_then(|rest| rest.strip_prefix('.'))
                .map(str::to_string),
            sets,
            caps,
            floors,
            owned_by,
            capped_by: bounds(RpcRelation::UpperLimitOf),
            floored_by: bounds(RpcRelation::LowerLimitOf),
            confirm,
            choices,
            bits,
            moves: (edges.iter())
                .filter(|(from, _)| *from == end)
                .map(|(_, to)| to.clone())
                .collect(),
            follows: (edges.iter())
                .filter(|(_, to)| *to == end)
                .map(|(from, _)| from.clone())
                .collect(),
            about: (table.sentences().of_entry(&desc.full_name)).map(str::to_string),
        }
    }

    /// Returns what the device states of the entry beyond its type, each fact
    /// a short phrase, such as `0 to 10` or `at most "ramp.most"`, and then
    /// what its source says of it. A name or a unit the device gives and that
    /// sentence are quoted and escaped, as they are not the host's text.
    pub fn facts(&self) -> Vec<String> {
        let all = |ends: &[RpcEnd]| {
            let names: Vec<String> = ends.iter().map(RpcEnd::to_string).collect();
            (!names.is_empty()).then(|| names.join(" and "))
        };
        let one = |end: &Option<RpcEnd>| end.as_ref().map(RpcEnd::to_string);
        let range = match (self.ranged, &self.min, &self.max) {
            (true, Some(min), Some(max)) => Some(format!("{min} to {max}")),
            _ => None,
        };
        let choices =
            (self.choices.iter().enumerate()).map(|(value, name)| format!("{value} is {name:?}"));
        let bits =
            (self.bits.iter().enumerate()).map(|(bit, name)| format!("bit {bit} is {name:?}"));
        let stated = [
            self.unit.as_ref().map(|unit| format!("in {unit:?}")),
            range.filter(|_| self.choices.is_empty()),
            self.step.as_ref().map(|step| format!("in steps of {step}")),
            all(&self.capped_by).map(|by| format!("at most {by}")),
            all(&self.floored_by).map(|by| format!("at least {by}")),
            one(&self.caps).map(|of| format!("caps {of}")),
            one(&self.floors).map(|of| format!("floors {of}")),
            one(&self.sets).map(|of| format!("a write sets {of}")),
            one(&self.owned_by).map(|by| format!("refuses a write while {by} is true")),
            self.confirm.map(|value| match value {
                "always" if self.action => "ask a person before a run".to_string(),
                "always" => "ask a person before a write".to_string(),
                value => format!("ask a person before a write of {value}"),
            }),
            all(&self.moves).map(|ends| format!("moves {ends}")),
            all(&self.follows).map(|ends| format!("follows {ends}")),
            self.about.as_ref().map(|about| format!("{about:?}")),
        ];
        choices
            .chain(bits)
            .chain(stated.into_iter().flatten())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::rpc::{RpcMarks, RpcMeta, RpcMetaFlags, RpcValueTypeExt};

    /// A setting of type `kind` that stands as `relation` says.
    fn setting(name: &str, kind: &str, relation: RpcRelation) -> RpcDescriptor {
        let meta = RpcMeta::new(
            RpcValueType::from_name(kind).unwrap(),
            RpcMetaFlags::READABLE | RpcMetaFlags::WRITABLE,
        );
        RpcDescriptor {
            relation,
            ..RpcDescriptor::from_meta(meta.bits(), name.to_string())
        }
    }

    /// An entry says what is stated of it and what the others state of it,
    /// every cap and floor by name, and the device's text escaped.
    #[test]
    fn an_entry_says_what_is_stated_of_it() {
        let of = |name: &str| RpcTarget::Entry(name.to_string());
        let level = RpcDescriptor {
            unit: "V\n".to_string(),
            range: Some(RpcRange::Float {
                size: 4,
                min: 0.1,
                max: 10.0,
                step: None,
            }),
            ..setting("level", "f32", RpcRelation::OwnedBy(of("on")))
        };
        let on = RpcDescriptor {
            names: vec!["hot".into()],
            marks: RpcMarks {
                confirm_true: true,
                ..RpcMarks::default()
            },
            ..setting("on", "u8", RpcRelation::None)
        };
        let table = RpcRegistry::new(vec![
            level,
            on,
            setting("high", "f32", RpcRelation::UpperLimitOf(of("level"))),
            setting("low", "f32", RpcRelation::LowerLimitOf(of("level"))),
            setting("higher", "f32", RpcRelation::UpperLimitOf(of("level"))),
        ]);
        let facts = |name| RpcInfo::new(&table, table.find(name).unwrap()).facts();
        let level = [
            r#"in "V\n""#,
            "0.1 to 10",
            r#"at most "high" and "higher""#,
            r#"at least "low""#,
            r#"refuses a write while "on" is true"#,
        ];
        assert_eq!(facts("level"), level);
        assert_eq!(facts("low"), [r#"floors "level""#]);
        let on = [r#"bit 0 is "hot""#, "ask a person before a write"];
        assert_eq!(facts("on"), on);
    }

    /// An integer's least and greatest are the values its type encodes at
    /// each end, and its type encodes none past either end.
    #[test]
    fn an_integers_range_is_what_its_type_encodes() {
        let mut ints = 0;
        for name in RpcValueType::NAMES {
            let kind = RpcValueType::from_name(name).unwrap();
            let meta = RpcMeta::new(kind, RpcMetaFlags::READABLE);
            let desc = RpcDescriptor::from_meta(meta.bits(), name.to_string());
            let info = RpcInfo::new(&RpcRegistry::new(Vec::new()), &desc);
            let (Some(min), Some(max)) = (info.min, info.max) else {
                assert_ne!(info.class, "int", "{name}");
                continue;
            };
            ints += 1;
            let (min, max): (i128, i128) = (min.parse().unwrap(), max.parse().unwrap());
            for (value, takes) in [(min, true), (max, true), (min - 1, false), (max + 1, false)] {
                let encoded = kind.encode_text(&value.to_string());
                assert_eq!(encoded.is_ok(), takes, "{value} as {name}");
            }
        }
        assert_eq!(ints, 8);
    }
}
