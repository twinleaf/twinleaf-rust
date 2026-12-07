//! The configuration image: what `dev.conf.save` hands the platform to write,
//! and what `dev.conf.load` or a boot hands back.
//!
//! An image is a run of entries, each the name of a setting and the bytes its
//! RPC replies with, so a firmware may add or drop a setting without migrating
//! what is already stored. The flash itself is the platform's.

use twinleaf_proto::rpc::RpcError;

/// The bytes a configuration is stored as, in flash the platform sizes.
pub type Image<const N: usize> = heapless::Vec<u8, N>;

/// One stored setting: the name it was saved under and its value bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry<'a> {
    /// The name of the setting the value belongs to.
    pub name: &'a [u8],
    /// The value, as that setting's RPC replies it.
    pub value: &'a [u8],
}

/// Store each entry of `moved` in place of what `image` stores under its name, keeping every
/// other entry as it is stored, so what a save hands the flash merges into what it holds.
pub fn merge<const N: usize>(image: &mut Image<N>, moved: &[u8]) -> Result<(), RpcError> {
    entries(moved).try_for_each(|entry| entry.and_then(|entry| put(image, entry.name, entry.value)))
}

/// Store `value` under `name` in place of what `image` stores there, keeping every other entry
/// as it is stored, or leave `image` as it was and refuse an entry it has no room for.
pub fn put<const N: usize>(
    image: &mut Image<N>,
    name: &[u8],
    value: &[u8],
) -> Result<(), RpcError> {
    let name_len = u8::try_from(name.len()).map_err(|_| RpcError::Save)?;
    let value_len = u8::try_from(value.len()).map_err(|_| RpcError::Save)?;
    let (start, len) = entries(image)
        .map_while(Result::ok)
        .scan(0, |end, entry| {
            let start = *end;
            *end += 2 + entry.name.len() + entry.value.len();
            Some((start, *end - start, entry.name == name))
        })
        .find_map(|(start, len, named)| named.then_some((start, len)))
        .unwrap_or((image.len(), 0));
    if image.len() - len + 2 + name.len() + value.len() > N {
        return Err(RpcError::NoBufs);
    }
    image[start..].rotate_left(len);
    image.truncate(image.len() - len);
    [&[name_len, value_len][..], name, value]
        .into_iter()
        .try_for_each(|bytes| image.extend_from_slice(bytes))
        .map_err(|_| RpcError::NoBufs)
}

/// What `image` stores under `name`, if it holds an entry of it.
pub fn stored<'a>(image: &'a [u8], name: &str) -> Option<&'a [u8]> {
    entries(image)
        .filter_map(Result::ok)
        .find(|entry| entry.name == name.as_bytes())
        .map(|entry| entry.value)
}

/// The entries of an image, ending with [`RpcError::Load`] at the first one
/// that does not fit in what is left.
pub fn entries(bytes: &[u8]) -> Entries<'_> {
    Entries { rest: bytes }
}

/// The iterator [`entries`] returns.
#[derive(Clone, Debug)]
pub struct Entries<'a> {
    rest: &'a [u8],
}

impl<'a> Iterator for Entries<'a> {
    type Item = Result<Entry<'a>, RpcError>;

    fn next(&mut self) -> Option<Self::Item> {
        let split = match self.rest {
            [] => return None,
            [name_len, value_len, fields @ ..] => fields
                .split_at_checked(usize::from(*name_len))
                .and_then(|(name, rest)| {
                    let (value, rest) = rest.split_at_checked(usize::from(*value_len))?;
                    Some((Entry { name, value }, rest))
                }),
            [_] => None,
        };
        match split {
            Some((entry, rest)) => {
                self.rest = rest;
                Some(Ok(entry))
            }
            None => {
                self.rest = &[];
                Some(Err(RpcError::Load))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use proptest::prelude::*;

    use super::*;

    /// As much flash as the tests give a configuration.
    const FLASH: usize = 1024;

    /// Names and the values stored under them.
    type Map = BTreeMap<Vec<u8>, Vec<u8>>;

    fn image(entries: &[(&str, &[u8])]) -> Image<FLASH> {
        let mut image = Image::new();
        (entries.iter()).for_each(|(name, value)| put(&mut image, name.as_bytes(), value).unwrap());
        image
    }

    /// An entry as the tests read it back.
    type Decoded = Result<(Vec<u8>, Vec<u8>), RpcError>;

    fn decoded(bytes: &[u8]) -> Vec<Decoded> {
        entries(bytes)
            .map(|entry| entry.map(|entry| (entry.name.to_vec(), entry.value.to_vec())))
            .collect()
    }

    /// Up to two dozen names, each with a value of up to sixty letters.
    fn maps() -> impl Strategy<Value = Map> {
        let name = prop::collection::vec(b'a'..=b'd', 1..8);
        let value = prop::collection::vec(b'a'..=b'z', 0..60);
        prop::collection::btree_map(name, value, 0..24)
    }

    /// The bytes `map` takes stored.
    fn size(map: &Map) -> usize {
        map.iter()
            .map(|(name, value)| 2 + name.len() + value.len())
            .sum()
    }

    #[test]
    fn an_image_carries_each_name_and_the_bytes_its_rpc_replies() {
        let image = image(&[("app.gain", &7u16.to_le_bytes()), ("app.enable", &[1])]);

        assert_eq!(
            image.as_slice(),
            [
                &[8, 2][..],
                b"app.gain",
                &7u16.to_le_bytes(),
                &[10, 1],
                b"app.enable",
                &[1]
            ]
            .concat()
        );
        assert_eq!(
            decoded(&image),
            [
                Ok((b"app.gain".to_vec(), 7u16.to_le_bytes().to_vec())),
                Ok((b"app.enable".to_vec(), vec![1])),
            ]
        );
    }

    proptest! {
        /// An image is a map of names to values: a map reads back as itself unless it has no
        /// room, a cut between entries reads as the ones before it and any other as a load
        /// error, and each entry a merge names is stored over the rest until one has no room.
        #[test]
        fn an_image_is_a_map_of_names_to_values(
            stored in maps(),
            moved in maps(),
            cut in any::<prop::sample::Index>(),
        ) {
            let encoded = |map: &Map| {
                map.iter().try_fold(Image::<FLASH>::new(), |mut image, (name, value)| {
                    put(&mut image, name, value).map(|()| image)
                })
            };
            let read = |bytes: &[u8]| decoded(bytes).into_iter().collect::<Result<Map, _>>();
            let fits = size(&stored) <= FLASH;
            prop_assert_eq!(
                encoded(&stored).map(|image| read(&image)),
                fits.then(|| Ok(stored.clone())).ok_or(RpcError::NoBufs)
            );
            let (Ok(mut image), Ok(other)) = (encoded(&stored), encoded(&moved)) else {
                return Ok(());
            };

            let cut = cut.index(image.len() + 1);
            let before: Map = stored
                .iter()
                .scan(0, |end, (name, value)| {
                    *end += 2 + name.len() + value.len();
                    Some((*end, (name.clone(), value.clone())))
                })
                .take_while(|&(end, _)| end <= cut)
                .map(|(_, entry)| entry)
                .collect();
            match size(&before) == cut {
                true => prop_assert_eq!(read(&image[..cut]), Ok(before)),
                false => prop_assert_eq!(read(&image[..cut]), Err(RpcError::Load)),
            }

            let folded = moved.iter().try_fold(stored.clone(), |map, (name, value)| {
                let mut next = map.clone();
                next.insert(name.clone(), value.clone());
                match size(&next) <= FLASH {
                    true => Ok(next),
                    false => Err(map),
                }
            });
            let merged = merge(&mut image, &other);
            prop_assert_eq!(read(&image), Ok(folded.clone().unwrap_or_else(|map| map)));
            prop_assert_eq!(merged, folded.map(drop).map_err(|_| RpcError::NoBufs));
        }
    }
}
