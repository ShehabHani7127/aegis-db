//! The disk, as the storage engine sees it.

use std::fmt;
use std::io;

/// One flat directory of append-only files.
///
/// Two rules of real disks shape this trait, and every implementation follows them:
///
/// - Written data survives a crash only after [`DiskFile::sync`] has returned `Ok`.
/// - A created, renamed or removed *name* survives only after [`Disk::sync_dir`] has
///   returned `Ok`. Syncing a new file does not make its name durable.
pub trait Disk: Send + Sync {
    /// An open file.
    type File: DiskFile;

    /// Creates an empty file and opens it. Fails if the name is already taken.
    fn create(&self, name: &str) -> io::Result<Self::File>;

    /// Opens an existing file.
    fn open(&self, name: &str) -> io::Result<Self::File>;

    /// Renames a file, atomically replacing any file that has the new name.
    fn rename(&self, from: &str, to: &str) -> io::Result<()>;

    /// Removes a file.
    fn remove(&self, name: &str) -> io::Result<()>;

    /// Returns the names of all files, sorted.
    fn list(&self) -> io::Result<Vec<String>>;

    /// Makes every earlier `create`, `rename` and `remove` durable.
    fn sync_dir(&self) -> io::Result<()>;
}

/// An open file that can be read anywhere, but written only at the end.
pub trait DiskFile: fmt::Debug + Send + Sync + 'static {
    /// Adds bytes to the end of the file. They are not durable until [`sync`](Self::sync).
    fn append(&mut self, bytes: &[u8]) -> io::Result<()>;

    /// Fills `buf` from `offset`. Fails if the file ends before `buf` is full.
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()>;

    /// Returns the length of the file in bytes.
    fn size(&self) -> io::Result<u64>;

    /// Makes all appended bytes durable.
    ///
    /// If this fails, the state of the unsynced bytes is unknown, and calling it again
    /// proves nothing. The caller has to stop and recover (`DESIGN.md` section 4.7).
    fn sync(&mut self) -> io::Result<()>;
}

/// Reads a whole file into memory.
pub fn read_file<D: Disk>(disk: &D, name: &str) -> io::Result<Vec<u8>> {
    let file = disk.open(name)?;
    let size = usize::try_from(file.size()?).map_err(io::Error::other)?;
    let mut bytes = vec![0; size];
    file.read_at(0, &mut bytes)?;
    Ok(bytes)
}
