use aegis_env::DiskFile;
use aegis_storage::{ReadView, Scan};

use crate::key::{VersionKey, data_end, decode_value, version_key, versions_end, versions_start};
use crate::{Error, Result, Timestamp};

/// The data of one shard as of a timestamp.
///
/// It shows exactly the versions with a commit timestamp up to and including its own. It can
/// only show versions that have already been written to the engine, so the caller has to make
/// sure that no commit with a smaller timestamp is still on its way.
#[derive(Clone, Debug)]
pub struct Snapshot<F> {
    view: ReadView<F>,
    shard: u32,
    timestamp: Timestamp,
}

impl<F: DiskFile> Snapshot<F> {
    /// Looks at a shard through a view of the engine.
    #[must_use]
    pub fn new(view: ReadView<F>, shard: u32, timestamp: Timestamp) -> Self {
        Self {
            view,
            shard,
            timestamp,
        }
    }

    /// The timestamp that this snapshot shows.
    #[must_use]
    pub fn timestamp(&self) -> Timestamp {
        self.timestamp
    }

    /// Returns the value of a key.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        // Newer versions sort first, so the first one from here on is the right one.
        let start = version_key(self.shard, key, self.timestamp);
        let end = versions_end(self.shard, key);
        match self.view.scan_prefix(&start, &end)?.next().transpose()? {
            Some((_, stored)) => Ok(decode_value(&stored)?.map(<[u8]>::to_vec)),
            None => Ok(None),
        }
    }

    /// Iterates over the keys in `start..end` and their values, in order. No end means no
    /// upper limit.
    pub fn scan(&self, start: &[u8], end: Option<&[u8]>) -> Result<VersionScan> {
        Ok(VersionScan {
            versions: self.versions(start, end)?,
            timestamp: self.timestamp,
            decided: Vec::new(),
        })
    }

    /// Whether the key has a version that is too new for this snapshot.
    pub fn has_newer(&self, key: &[u8]) -> Result<bool> {
        let start = version_key(self.shard, key, Timestamp::MAX);
        let end = version_key(self.shard, key, self.timestamp);
        let newer = self.view.scan_prefix(&start, &end)?.next();
        Ok(newer.transpose()?.is_some())
    }

    /// Whether any key in `start..end` has a version that is too new for this snapshot.
    pub fn range_has_newer(&self, start: &[u8], end: Option<&[u8]>) -> Result<bool> {
        for version in self.versions(start, end)? {
            if parse(&version?.0)?.timestamp > self.timestamp {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// All versions of the keys in a range, whatever their timestamp.
    fn versions(&self, start: &[u8], end: Option<&[u8]>) -> Result<Scan> {
        let start = versions_start(self.shard, start);
        let end = end.map_or_else(
            || data_end(self.shard),
            |end| versions_start(self.shard, end),
        );
        Ok(self.view.scan(&start, Some(&end))?)
    }
}

fn parse(engine_key: &[u8]) -> Result<VersionKey<'_>> {
    VersionKey::parse(engine_key).ok_or(Error::Malformed("key"))
}

/// Iterates over keys and values. See [`Snapshot::scan`].
pub struct VersionScan {
    versions: Scan,
    timestamp: Timestamp,
    /// The key whose visible version has already been found. The rest of its versions are
    /// older.
    decided: Vec<u8>,
}

impl VersionScan {
    fn advance(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        for version in self.versions.by_ref() {
            let (engine_key, stored) = version?;
            let version = parse(&engine_key)?;
            if version.timestamp > self.timestamp || version.start == self.decided {
                continue;
            }
            version.start.clone_into(&mut self.decided);
            if let Some(value) = decode_value(&stored)? {
                return Ok(Some((version.key()?, value.to_vec())));
            }
        }
        Ok(None)
    }
}

impl Iterator for VersionScan {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}
