//! The [`Sentences`] file, what the source of one build of a device's firmware says of its entries
//! and groups. The device itself does not hold that text.
//!
//! The file is JSON. `tables` lists the `rpc.hash` of the locked table and of the unlocked one.
//! `groups` and `settings` give the sentence of each group and entry a locked session is listed,
//! by name. `developer` holds the same two of every other group and entry, sealed, and is left out
//! where there are none.
//!
//! The key that seals `developer` is a digest of the unlocked table, so a host opens it with the
//! table it reads of an unlocked device, whoever unlocked it, and needs no password. It is a safety
//! catch as the lock itself is. It keeps the text from a person who opens the file, and not from
//! one who holds the firmware.
//!
//! The key is the SHA-256 of [`KEY`], the count of entries, the length, name and metadata word of
//! each in the order listed, and the bytes of `rpc.description`, a count and a length in eight
//! bytes and every number little-endian. `developer` is the base64 of a nonce and of the JSON
//! sealed with ChaCha20-Poly1305. The nonce starts the SHA-256 of [`NONCE`], the key and the JSON,
//! so a build writes the same file each time and no two texts share one.

use super::cache;
use crate::proto::description::Sink;
use base64::prelude::{Engine, BASE64_STANDARD};
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, CHACHA20_POLY1305, NONCE_LEN};
use ring::digest::{Context, Digest, SHA256};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use twinleaf_device::declare::{Board, Counted, Subject};
use twinleaf_device::rpc::listed;
use twinleaf_device::Device;

/// What the digest that is the key starts with.
const KEY: &[u8] = b"twinleaf developer sentences key";
/// What the digest that gives the nonce starts with.
const NONCE: &[u8] = b"twinleaf developer sentences nonce";

/// The table a session lists a host, which is all a [`Sentences`] file goes by.
#[derive(Clone, Copy, Debug)]
pub struct Listing<'a> {
    /// The device's `rpc.hash`.
    pub hash: u32,
    /// The name and metadata word of each entry, in the order listed.
    pub entries: &'a [(String, u16)],
    /// The bytes of `rpc.description`.
    pub description: &'a [u8],
}

impl Listing<'_> {
    /// Returns the hash as a file states it.
    fn stated(self) -> String {
        format!("{:08x}", self.hash)
    }

    /// Returns `true` when it lists the entry called `name`.
    fn lists(self, name: &str) -> bool {
        self.entries.iter().any(|(listed, _)| listed == name)
    }
}

/// What the source of a device's firmware says of its entries and groups, as
/// [`RpcRegistry::sentences`](super::RpcRegistry::sentences) finds it for a table.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Sentences {
    groups: Map<String, Value>,
    settings: Map<String, Value>,
}

/// The fields of the file.
#[derive(Serialize, Deserialize)]
struct Fields {
    tables: Vec<String>,
    #[serde(flatten)]
    public: Sentences,
    #[serde(skip_serializing_if = "Option::is_none")]
    developer: Option<String>,
}

impl Sentences {
    /// Returns the text of the file of the build that runs `device`, a device made on this
    /// computer with the build's own board.
    ///
    /// # Errors
    ///
    /// As [`Sentences::write`] does.
    pub fn write_for<S: Board + Counted>(device: &Device<S>) -> Result<String, &'static str> {
        struct Bytes(Vec<u8>);
        impl Sink for Bytes {
            fn put(&mut self, bytes: &[u8]) {
                self.0.extend(bytes);
            }
        }
        let tables = [false, true].map(|unlocked| {
            let entries = listed(device.table(), unlocked);
            let entries = entries.map(|(_, spec)| (spec.name.to_string(), spec.metadata()));
            let mut description = Bytes(Vec::new());
            device.describe_as(unlocked, &mut description);
            (
                device.hash_as(unlocked),
                entries.collect::<Vec<_>>(),
                description.0,
            )
        });
        let [locked, unlocked] = tables
            .each_ref()
            .map(|(hash, entries, description)| Listing {
                hash: *hash,
                entries,
                description,
            });
        Sentences::write(locked, unlocked, S::sentences)
    }

    /// Returns the text of the file of the build that lists a host the tables `locked` and
    /// `unlocked`. `said` hands over each entry and group with its sentence, as
    /// [`Counted::sentences`] of a board does.
    ///
    /// # Errors
    ///
    /// Returns the name of a public entry or group whose sentence holds the name of an entry only
    /// `unlocked` lists.
    // Names and sentences are always JSON.
    #[allow(clippy::missing_panics_doc)]
    pub fn write(
        locked: Listing,
        unlocked: Listing,
        said: impl FnOnce(&mut dyn FnMut(Subject, &'static str)),
    ) -> Result<String, &'static str> {
        let names = unlocked.entries.iter().map(|(name, _)| name.as_str());
        let hidden: Vec<&str> = names.filter(|name| !locked.lists(name)).collect();
        let (mut public, mut developer) = (Sentences::default(), Sentences::default());
        let mut naming = None;
        said(&mut |about, sentence| {
            let (name, listed) = match about {
                Subject::Group(group) => {
                    let mut names = locked.entries.iter();
                    let holds = |rest: &str| rest.starts_with('.');
                    (
                        group,
                        names.any(|(name, _)| name.strip_prefix(group).is_some_and(holds)),
                    )
                }
                Subject::Entry(name) => (name, locked.lists(name)),
            };
            if listed && hidden.iter().any(|hidden| sentence.contains(hidden)) {
                naming = naming.or(Some(name));
            }
            let part = match listed {
                true => &mut public,
                false => &mut developer,
            };
            let part = match about {
                Subject::Group(_) => &mut part.groups,
                Subject::Entry(_) => &mut part.settings,
            };
            part.insert(name.to_string(), sentence.into());
        });
        if let Some(name) = naming {
            return Err(name);
        }
        let fields = Fields {
            tables: [locked, unlocked].map(Listing::stated).to_vec(),
            public,
            developer: (developer != Sentences::default()).then(|| seal(&developer, unlocked)),
        };
        Ok(serde_json::to_string_pretty(&fields).expect("text is always JSON") + "\n")
    }

    /// Returns what `file` says to a host that reads `table`, its developer part only where
    /// `table` opens it, or why the file is not one of that table.
    fn read(file: &str, table: Listing) -> Result<Sentences, String> {
        let fields: Fields = serde_json::from_str(file).map_err(|error| error.to_string())?;
        if !fields.tables.contains(&table.stated()) {
            return Err("it is of another build".to_string());
        }
        let mut said = fields.public;
        match fields.developer.map(|sealed| open(&sealed, table)) {
            Some(Some(developer)) => {
                said.groups.extend(developer.groups);
                said.settings.extend(developer.settings);
            }
            Some(None) => {
                log::debug!("the table does not open the developer sentences of its file")
            }
            None => {}
        }
        Ok(said)
    }

    /// Returns what the first file of `table` in the user's folder of them says, or nothing where
    /// there is none.
    pub(super) fn find(table: Listing) -> Sentences {
        for (path, file) in cache::sentences() {
            let said = file.map_err(|error| error.to_string());
            match said.and_then(|file| Sentences::read(&file, table)) {
                Ok(said) => return said,
                Err(why) => log::debug!("passing over {}, as {why}", path.display()),
            }
        }
        Sentences::default()
    }

    /// Returns what is said of the group called `name`.
    pub fn of_group(&self, name: &str) -> Option<&str> {
        self.groups.get(name)?.as_str()
    }

    /// Returns what is said of the entry called `name`.
    pub fn of_entry(&self, name: &str) -> Option<&str> {
        self.settings.get(name)?.as_str()
    }
}

/// Returns the digest of `table` that is the key, and the cipher under it.
fn cipher(table: Listing) -> (Digest, LessSafeKey) {
    let mut digest = Context::new(&SHA256);
    digest.update(KEY);
    digest.update(&(table.entries.len() as u64).to_le_bytes());
    for (name, meta) in table.entries {
        digest.update(&(name.len() as u64).to_le_bytes());
        digest.update(name.as_bytes());
        digest.update(&meta.to_le_bytes());
    }
    digest.update(table.description);
    let key = digest.finish();
    let cipher = UnboundKey::new(&CHACHA20_POLY1305, key.as_ref());
    (
        key,
        LessSafeKey::new(cipher.expect("a digest is as long as a key")),
    )
}

/// Seals `developer` under the key of `table`.
fn seal(developer: &Sentences, table: Listing) -> String {
    let (key, cipher) = cipher(table);
    let mut text = serde_json::to_vec(developer).expect("text is always JSON");
    let mut digest = Context::new(&SHA256);
    for part in [NONCE, key.as_ref(), &text[..]] {
        digest.update(part);
    }
    let mut nonce = [0; NONCE_LEN];
    nonce.copy_from_slice(&digest.finish().as_ref()[..NONCE_LEN]);
    let unique = Nonce::assume_unique_for_key(nonce);
    let sealed = cipher.seal_in_place_append_tag(unique, Aad::empty(), &mut text);
    sealed.expect("a cipher takes any text this short");
    BASE64_STANDARD.encode([&nonce[..], &text].concat())
}

/// Opens what [`seal`] sealed under the key of `table`, or returns `None` where another table did
/// or it is damaged.
fn open(sealed: &str, table: Listing) -> Option<Sentences> {
    let mut sealed = BASE64_STANDARD.decode(sealed).ok()?;
    let (nonce, text) = sealed.split_first_chunk_mut()?;
    let nonce = Nonce::assume_unique_for_key(*nonce);
    let (_, cipher) = cipher(table);
    let text = cipher.open_in_place(nonce, Aad::empty(), text).ok()?;
    serde_json::from_slice(text).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::collection::{btree_map, vec};
    use proptest::prelude::*;
    use proptest::sample::Index;
    use std::collections::BTreeMap;

    /// Entries by name, each with its metadata word and its sentence.
    type Entries = BTreeMap<String, (u16, String)>;

    /// The entries of `parts` in turn, as a table lists them.
    fn listed(parts: &[&Entries]) -> Vec<(String, u16)> {
        let entries = parts.iter().copied().flatten();
        entries
            .map(|(name, (meta, _))| (name.clone(), *meta))
            .collect()
    }

    proptest! {
        /// What is written of any two tables and any sentences reads back whole with the unlocked
        /// table. The locked table, and an unlocked one with a name, a metadata word, a byte or
        /// the order changed, read the public part alone. The file holds no developer name or
        /// sentence, which here have letters of their own. The same input writes it again, and
        /// another developer sentence seals under another nonce. A public sentence that names a
        /// developer entry is refused.
        #[test]
        fn only_the_unlocked_table_reads_the_developer_sentences(
            public in btree_map("[abc]\\.[d-m]{1,3}", (any::<u16>(), "[^n-z]{0,20}"), 1..5),
            developer in btree_map("[abc]\\.[n-z]{2,3}", (any::<u16>(), "[n-z]{1,9} [n-z]+"), 0..5),
            descriptions in [vec(any::<u8>(), 1..20), vec(any::<u8>(), 1..20)],
            (change, at, by) in (0..4, any::<Index>(), 1..=255u8),
        ) {
            let [mut description, locked_description] = descriptions;
            let (few, mut entries) = (listed(&[&public]), listed(&[&public, &developer]));
            let locked = Listing { hash: 1, entries: &few, description: &locked_description };
            let of = |entries, description| Listing { hash: 2, entries, description };
            let mut said = [Sentences::default(), Sentences::default()];
            let mut handed: Vec<(Subject, &'static str)> = Vec::new();
            // Each entry hands over its group too, and the last word on a group stands.
            for (part, entries) in [&developer, &public].into_iter().enumerate() {
                for (name, (_, sentence)) in entries {
                    let name: &'static str = name.clone().leak();
                    let sentence: &'static str = sentence.clone().leak();
                    said[part].settings.insert(name.into(), sentence.into());
                    said[part].groups.insert(name[..1].into(), sentence.into());
                    handed.push((Subject::Group(&name[..1]), sentence));
                    handed.push((Subject::Entry(name), sentence));
                }
            }
            let [mut whole, public_said] = said;
            whole.settings.extend(public_said.settings.clone());
            whole.groups.extend(public_said.groups.clone());
            let hand = |visit: &mut dyn FnMut(Subject, &'static str)| {
                handed.iter().for_each(|&(about, sentence)| visit(about, sentence));
            };

            let (listing, bytes) = (entries.clone(), description.clone());
            let unlocked = of(&listing, &bytes);
            let file = Sentences::write(locked, unlocked, hand).unwrap();
            prop_assert_eq!(&Sentences::write(locked, unlocked, hand).unwrap(), &file);
            prop_assert_eq!(file.contains("\"developer\""), !developer.is_empty());
            for (name, (_, sentence)) in &developer {
                prop_assert!(!file.contains(name) && !file.contains(sentence), "{}", file);
            }
            let read = |table| Sentences::read(&file, table).unwrap();
            prop_assert_eq!(read(unlocked), whole);

            let place = at.index(entries.len());
            match change {
                0 => entries[place].0.replace_range(..1, "x"),
                1 => entries[place].1 ^= 1 << (by % 16),
                2 => entries.rotate_left(1),
                _ => *at.get_mut(&mut description) ^= by,
            }
            for table in [locked, of(&entries, &description)] {
                prop_assert_eq!(&read(table), &public_said);
            }
            let another = Listing { hash: 3, ..locked };
            prop_assert!(Sentences::read(&file, another).is_err());
            prop_assert!(Sentences::read(&file[..file.len() - 2], locked).is_err());

            let and = |about, sentence: String| {
                Sentences::write(locked, unlocked, |visit| {
                    hand(visit);
                    visit(about, sentence.leak());
                })
            };
            if let Some(name) = developer.keys().next() {
                let refused = and(handed[handed.len() - 1].0, format!("Before {name}."));
                prop_assert_eq!(refused.err(), public.keys().next_back().map(String::as_str));
                let other = and(handed[1].0, "Another.".to_string()).unwrap();
                let nonce = |file: &str| file.split("\": \"").last().unwrap()[..16].to_string();
                prop_assert_ne!(nonce(&file), nonce(&other));
            }
        }
    }
}
