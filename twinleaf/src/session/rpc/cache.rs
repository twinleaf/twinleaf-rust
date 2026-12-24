//! The RPC layer's only file access, the on-disk cache of RPC registries and the folder
//! `twinleaf/sentences` of the user's data directory, where a person puts `Sentences` files.
//!
//! A file of the cache holds one table. Its first line is the device's description in hex, each
//! line after it an entry's metadata word and name, and the last the checksum of the lines before.
//!
//! A build with `test-util`, as the crate's own tests are, has neither directory, so no test reads
//! or writes the user's. A test of either holds a `Scratch` directory.

use crc::{Crc, CRC_32_ISO_HDLC};
use directories::BaseDirs;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(any(test, feature = "test-util"))]
pub use scratch::Scratch;

pub(super) type Entries = Vec<(String, u16)>;

const CACHE_CRC: Crc<u32> = Crc::<u32>::new(&CRC_32_ISO_HDLC);
static TEMP_FILE_ID: AtomicU64 = AtomicU64::new(0);

/// Returns the cache file of a device's registry, or `None` when no usable
/// cache directory exists.
// TODO: evict stale cache files from old firmware versions (<dev_name>.*.table)
pub(crate) fn path(dev_name: &str, hash: u32) -> Option<PathBuf> {
    let dir = dir(BaseDirs::cache_dir)?;
    if let Err(error) = fs::create_dir_all(&dir) {
        log::warn!(
            "could not create RPC cache directory {}: {error}",
            dir.display()
        );
        return None;
    }
    Some(dir.join(format!("{}.{hash:x}.table", stem(dev_name))))
}

/// Returns the path and the text of each file in the folder of sentences files, by name.
#[cfg(feature = "json")]
pub(super) fn sentences() -> impl Iterator<Item = (PathBuf, io::Result<String>)> {
    let folder = dir(BaseDirs::data_dir).map(|dir| dir.join("sentences"));
    let files = folder.and_then(|folder| fs::read_dir(folder).ok());
    let files = files.into_iter().flatten().flatten();
    let mut paths: Vec<PathBuf> = files.map(|file| file.path()).collect();
    paths.sort();
    paths.into_iter().map(|path| {
        let text = fs::read_to_string(&path);
        (path, text)
    })
}

/// Returns the `twinleaf` directory in the user's directory `of` gives.
#[cfg(not(any(test, feature = "test-util")))]
fn dir(of: fn(&BaseDirs) -> &Path) -> Option<PathBuf> {
    let Some(dirs) = BaseDirs::new() else {
        log::debug!("no home directory, so RPC tables are not cached and have no sentences");
        return None;
    };
    Some(of(&dirs).join("twinleaf"))
}

/// Returns the [`Scratch`] directory this thread holds, in place of each of the user's, or
/// `None`, which leaves the test without any.
#[cfg(any(test, feature = "test-util"))]
fn dir(_: fn(&BaseDirs) -> &Path) -> Option<PathBuf> {
    scratch::current()
}

#[cfg(any(test, feature = "test-util"))]
mod scratch {
    use std::cell::RefCell;
    use std::marker::PhantomData;
    use std::path::{Path, PathBuf};

    thread_local! {
        static CURRENT: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
    }

    pub(super) fn current() -> Option<PathBuf> {
        CURRENT.with(|current| current.borrow().clone())
    }

    /// A fresh directory for the cache of RPC tables and for sentences files, in force on the
    /// thread that made it until it drops. Dropping it removes the directory and puts back the
    /// one the thread held before, if any.
    #[derive(Debug)]
    pub struct Scratch {
        dir: tempfile::TempDir,
        previous: Option<PathBuf>,
        /// The directory is in force on one thread, so the guard stays there.
        _thread: PhantomData<*const ()>,
    }

    impl Scratch {
        /// Creates the directory and puts it in force.
        ///
        /// # Panics
        ///
        /// Panics when the directory cannot be created.
        #[allow(clippy::new_without_default)]
        pub fn new() -> Scratch {
            let dir = tempfile::tempdir().expect("a temporary directory");
            let held = Some(dir.path().to_path_buf());
            let previous = CURRENT.with(|current| current.replace(held));
            Scratch {
                dir,
                previous,
                _thread: PhantomData,
            }
        }

        /// Returns the directory.
        pub fn path(&self) -> &Path {
            self.dir.path()
        }

        /// Puts a sentences file that holds `text` in the folder of them.
        ///
        /// # Panics
        ///
        /// Panics when the file cannot be written.
        #[cfg(feature = "json")]
        pub fn put_sentences(&self, text: &str) {
            let folder = self.path().join("sentences");
            std::fs::create_dir_all(&folder).expect("a folder in the directory");
            std::fs::write(folder.join("board.json"), text).expect("a file in the folder");
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let previous = self.previous.take();
            CURRENT.with(|current| current.replace(previous));
        }
    }
}

/// Returns the cache file stem for a device's name, restricted to characters
/// that cannot leave the cache directory.
fn stem(dev_name: &str) -> String {
    dev_name
        .chars()
        .take(64)
        .map(|c| match c {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' => c,
            _ => '_',
        })
        .collect()
}

/// Loads the cached entries and description at `path`, or `None` when
/// nothing usable is there. Deletes a file that does not parse, and logs any
/// failure to read.
pub(super) fn load(path: &Path) -> Option<(Entries, Vec<u8>)> {
    let read = match File::open(path) {
        Ok(file) => read(file),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return None,
        Err(error) => Err(error),
    };
    match read {
        Ok(Some(table)) => Some(table),
        Ok(None) => {
            warn(fs::remove_file(path), "discard stale", path);
            None
        }
        Err(error) => {
            warn(Err(error), "read", path);
            None
        }
    }
}

/// Writes the cache, logging any failure without returning it.
pub(super) fn store(path: &Path, entries: &Entries, description: &[u8]) {
    warn(write(path, entries, description), "write", path);
}

fn warn(result: io::Result<()>, action: &str, path: &Path) {
    if let Err(error) = result {
        log::warn!("could not {action} RPC cache {}: {error}", path.display());
    }
}

/// Reads the cache format. Returns `None` for contents that do not parse or
/// fail their checksum.
fn read(file: File) -> io::Result<Option<(Entries, Vec<u8>)>> {
    let reader = io::BufReader::new(file);
    let mut lines = reader.lines();
    let mut entries = Vec::new();
    let mut digest = CACHE_CRC.digest();
    let mut stored_crc = None;
    let hex = lines.next().transpose()?.unwrap_or_default();
    let bytes = (0..hex.len()).step_by(2);
    let bytes = bytes.map(|at| u8::from_str_radix(hex.get(at..at + 2)?, 16).ok());
    let Some(description) = bytes.collect::<Option<Vec<u8>>>() else {
        return Ok(None);
    };
    digest.update(hex.as_bytes());
    digest.update(b"\n");

    while let Some(line) = lines.next() {
        let line = line?;
        let Some((meta, name)) = line.split_once(' ') else {
            stored_crc = u32::from_str_radix(&line, 16).ok();
            if lines.next().transpose()?.is_some() {
                return Ok(None);
            }
            break;
        };
        let Some(meta) = u16::from_str_radix(meta, 16).ok() else {
            return Ok(None);
        };
        digest.update(line.as_bytes());
        digest.update(b"\n");
        entries.push((name.trim().to_string(), meta));
    }

    Ok((stored_crc == Some(digest.finalize())).then_some((entries, description)))
}

fn temporary_path(path: &Path, id: u64) -> PathBuf {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    path.with_file_name(format!(".{name}.{}.{}.tmp", std::process::id(), id))
}

fn create_temporary(path: &Path) -> io::Result<(PathBuf, File)> {
    loop {
        let id = TEMP_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let temporary = temporary_path(path, id);
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
        {
            Ok(file) => return Ok((temporary, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
}

/// Writes a complete cache file and renames it into place at `path`.
fn write(path: &Path, entries: &[(String, u16)], description: &[u8]) -> io::Result<()> {
    let (temporary, file) = create_temporary(path)?;
    let result = (|| {
        let mut writer = io::BufWriter::new(file);
        let mut digest = CACHE_CRC.digest();

        let hex = description.iter().map(|byte| format!("{byte:02x}"));
        let hex: String = hex.chain(["\n".to_string()]).collect();
        let entries = entries
            .iter()
            .map(|(name, meta)| format!("{meta:04x} {name}\n"));
        for line in [hex].into_iter().chain(entries) {
            writer.write_all(line.as_bytes())?;
            digest.update(line.as_bytes());
        }
        writeln!(writer, "{:08x}", digest.finalize())?;
        writer.flush()?;
        drop(writer.into_inner().map_err(|error| error.into_error())?);

        fs::rename(&temporary, path)
    })();

    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::{load, path, stem, store, Scratch};

    /// A test has no cache until it holds a scratch directory, which holds
    /// the cache until it drops and is then removed.
    #[test]
    fn a_test_has_no_cache_outside_a_scratch_directory() {
        assert_eq!(path("test-device", 0x1234), None);

        let outer = Scratch::new();
        let in_outer = path("test-device", 0x1234).expect("a cache in the scratch directory");
        assert_eq!(in_outer, outer.path().join("test-device.1234.table"));
        let inner = Scratch::new();
        let in_inner = path("test-device", 0x1234).expect("a cache in the scratch directory");
        assert_eq!(in_inner, inner.path().join("test-device.1234.table"));
        let inner_dir = inner.path().to_path_buf();
        drop(inner);
        assert!(!inner_dir.exists());
        assert_eq!(path("test-device", 0x1234), Some(in_outer));

        drop(outer);
        assert_eq!(path("test-device", 0x1234), None);
    }

    /// A stored table loads back with its description, and a file that does
    /// not parse is a miss that is deleted.
    #[test]
    fn a_stored_table_loads_back_and_garbage_is_discarded() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.1234.table");
        let entries = vec![("dev.name".to_string(), 0x0123)];
        for description in [vec![], vec![0x01, 0xfe, 0x00]] {
            store(&path, &entries, &description);
            assert_eq!(load(&path), Some((entries.clone(), description)));
        }

        std::fs::write(&path, b"not a cache").unwrap();
        assert!(load(&path).is_none());
        assert!(!path.exists());
    }

    #[test]
    fn stem_cannot_escape_the_cache_directory() {
        assert_eq!(stem("../../etc/passwd"), "______etc_passwd");
        assert_eq!(stem("sync-v2"), "sync-v2");
    }
}
