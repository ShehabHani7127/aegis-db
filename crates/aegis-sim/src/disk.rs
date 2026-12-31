//! A disk in memory that fails in all the ways a real one does.

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use aegis_env::{Disk, DiskFile, Rng, hash64};

/// Real disks write whole sectors, so a crash can tear a write at these boundaries.
const SECTOR: usize = 512;

/// A simulated disk. Clones are handles to the same disk.
///
/// It keeps two versions of everything: what a running program sees (the page cache of a
/// real operating system), and what has been made durable. A crash throws away the first
/// version. The second one survives, along with a random part of what was not yet synced.
///
/// Every operation that changes something has a number, starting at 0. Tests use the
/// numbers to place a fault exactly.
#[derive(Clone, Debug)]
pub struct SimDisk {
    state: Arc<Mutex<State>>,
}

/// An open file on a [`SimDisk`]. It stops working when the disk crashes.
#[derive(Debug)]
pub struct SimFile {
    state: Arc<Mutex<State>>,
    inode: usize,
    boot: u64,
}

/// Something whose sync requests a [`SimDisk`] can be told to ignore.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncTarget {
    /// Files whose name ends like this.
    Files(&'static str),
    /// The directory.
    Directory,
}

#[derive(Clone, Debug)]
struct State {
    rng: Rng,
    /// Files are referred to by index, so a renamed or removed file stays accessible
    /// through open handles, as on Unix.
    inodes: Vec<Inode>,
    directory: Directory,
    durable_directory: Directory,
    /// Directory changes since the last `sync_dir`, oldest first.
    unsynced_changes: Vec<Change>,
    operations: u64,
    /// See [`SimDisk::digest`].
    digest: u64,
    /// The operation that will be interrupted, and by what.
    stop_at: Option<(u64, Stop)>,
    fail_sync_at: Option<u64>,
    failed_syncs: u64,
    ignored_syncs: Option<SyncTarget>,
    /// Why nothing works at the moment.
    stopped: Option<Stop>,
    /// Incremented by every restart. Handles from an earlier boot are dead.
    boot: u64,
}

type Directory = BTreeMap<String, usize>;

#[derive(Clone, Debug, Default)]
struct Inode {
    /// The name the file was last known by, to decide which syncs to ignore.
    name: String,
    /// What a running program reads.
    cached: Vec<u8>,
    /// What survives a crash for certain.
    durable: Vec<u8>,
    /// The cache from here on still has to be written by the next sync.
    ///
    /// Normally this is `durable.len()`. After a failed sync, the lost bytes in `durable`
    /// count as clean: Linux behaves this way, and later syncs succeed without them.
    dirty_from: usize,
}

/// One atomic change of the directory: names that now point elsewhere, or nowhere.
type Change = Vec<(String, Option<usize>)>;

/// The two ways in which a program can be interrupted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stop {
    /// The machine loses power, and everything that was not synced is in danger.
    PowerFailure,
    /// Only the program dies. The operating system still has everything it wrote.
    Kill,
}

impl SimDisk {
    /// Creates an empty disk. The generator decides the outcome of crashes.
    #[must_use]
    pub fn new(rng: Rng) -> Self {
        let state = State {
            rng,
            inodes: Vec::new(),
            directory: Directory::new(),
            durable_directory: Directory::new(),
            unsynced_changes: Vec::new(),
            operations: 0,
            digest: 0,
            stop_at: None,
            fail_sync_at: None,
            failed_syncs: 0,
            ignored_syncs: None,
            stopped: None,
            boot: 0,
        };
        Self {
            state: Arc::new(Mutex::new(state)),
        }
    }

    /// Returns a separate disk in exactly the same state.
    #[must_use]
    pub fn duplicate(&self) -> Self {
        Self {
            state: Arc::new(Mutex::new(lock(&self.state).clone())),
        }
    }

    /// The number of operations so far, which is also the number of the next one.
    #[must_use]
    pub fn operations(&self) -> u64 {
        lock(&self.state).operations
    }

    /// Lets the machine lose power during the operation with this number. All later operations
    /// fail until [`restart`](Self::restart).
    pub fn crash_at(&self, operation: u64) {
        self.stop_at(operation, Stop::PowerFailure);
    }

    /// Lets the machine lose power now, between two operations.
    pub fn crash(&self) {
        self.stop(Stop::PowerFailure);
    }

    /// Kills the program that uses the disk during the operation with this number, while the
    /// machine keeps running. All later operations fail until [`restart`](Self::restart).
    ///
    /// The next program finds everything that this one wrote, because it is still in the page
    /// cache. But what was not synced is still not durable, and nothing says so.
    pub fn kill_at(&self, operation: u64) {
        self.stop_at(operation, Stop::Kill);
    }

    /// Kills the program that uses the disk now, between two operations.
    pub fn kill(&self) {
        self.stop(Stop::Kill);
    }

    pub(crate) fn stop_at(&self, operation: u64, how: Stop) {
        lock(&self.state).stop_at = Some((operation, how));
    }

    pub(crate) fn stop(&self, how: Stop) {
        let state = &mut *lock(&self.state);
        // A program that was killed comes to life again, but not before the machine is on.
        if state.stopped != Some(Stop::PowerFailure) {
            state.stopped = Some(how);
        }
    }

    /// What has happened, if a restart is needed.
    pub(crate) fn stopped(&self) -> Option<Stop> {
        lock(&self.state).stopped
    }

    /// Whether the program works now, and no fault is planned that would stop it.
    pub(crate) fn is_safe(&self) -> bool {
        let state = lock(&self.state);
        state.stopped.is_none() && state.stop_at.is_none() && state.fail_sync_at.is_none()
    }

    /// Whether the program or the machine has stopped and was not restarted yet.
    #[must_use]
    pub fn is_crashed(&self) -> bool {
        self.stopped().is_some()
    }

    /// Makes the first sync at or after the operation with this number fail.
    pub fn fail_sync_at(&self, operation: u64) {
        lock(&self.state).fail_sync_at = Some(operation);
    }

    /// How many syncs have failed so far.
    #[must_use]
    pub fn failed_syncs(&self) -> u64 {
        lock(&self.state).failed_syncs
    }

    /// Cancels a planned crash and a planned sync failure.
    pub fn cancel_faults(&self) {
        let state = &mut *lock(&self.state);
        state.stop_at = None;
        state.fail_sync_at = None;
    }

    /// A hash of every change so far, including what each crash left behind.
    #[must_use]
    pub fn digest(&self) -> u64 {
        lock(&self.state).digest
    }

    /// From now on, reports success for these syncs without doing them.
    ///
    /// This plants a bug. A test suite that still passes with syncs missing cannot be
    /// trusted to notice if the code under test forgets one.
    pub fn ignore_syncs(&self, target: SyncTarget) {
        lock(&self.state).ignored_syncs = Some(target);
    }

    /// Flips one bit of a file, as if the medium had decayed.
    ///
    /// # Panics
    ///
    /// Panics if there is no such file or byte.
    pub fn flip_bit(&self, name: &str, offset: usize, bit: u8) {
        let state = &mut *lock(&self.state);
        let inode = &mut state.inodes[state.directory[name]];
        inode.cached[offset] ^= 1 << bit;
        if let Some(byte) = inode.durable.get_mut(offset) {
            *byte ^= 1 << bit;
        }
    }

    /// Starts again after a crash, with whatever reached the disk, or after a kill, with
    /// everything that was written.
    pub fn restart(&self) {
        let state = &mut *lock(&self.state);
        if state.stopped != Some(Stop::Kill) {
            state.lose_power();
        }
        state.stopped = None;
        state.stop_at = None;
        state.fail_sync_at = None;
        state.boot += 1;
    }
}

impl Disk for SimDisk {
    type File = SimFile;

    fn create(&self, name: &str) -> io::Result<SimFile> {
        let state = &mut *lock(&self.state);
        if state.directory.contains_key(name) {
            state.check_running()?;
            return Err(io::Error::from(io::ErrorKind::AlreadyExists));
        }
        let inode = state.inodes.len();
        state.mutate(&[b"create", name.as_bytes()], |state| {
            state.inodes.push(Inode {
                name: name.to_owned(),
                ..Inode::default()
            });
            state.change_directory(vec![(name.to_owned(), Some(inode))]);
        })?;
        Ok(self.handle(state, inode))
    }

    fn open(&self, name: &str) -> io::Result<SimFile> {
        let state = lock(&self.state);
        state.check_running()?;
        let inode = state.find(name)?;
        Ok(self.handle(&state, inode))
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        let state = &mut *lock(&self.state);
        state.check_running()?;
        let inode = state.find(from)?;
        state.mutate(&[b"rename", from.as_bytes(), to.as_bytes()], |state| {
            to.clone_into(&mut state.inodes[inode].name);
            state.change_directory(vec![(from.to_owned(), None), (to.to_owned(), Some(inode))]);
        })
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let state = &mut *lock(&self.state);
        state.check_running()?;
        state.find(name)?;
        state.mutate(&[b"remove", name.as_bytes()], |state| {
            state.change_directory(vec![(name.to_owned(), None)]);
        })
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let state = lock(&self.state);
        state.check_running()?;
        Ok(state.directory.keys().cloned().collect())
    }

    fn sync_dir(&self) -> io::Result<()> {
        let state = &mut *lock(&self.state);
        if state.sync_fails() {
            state.operations += 1;
            // Some changes made it, the others are gone for good without notice.
            for change in std::mem::take(&mut state.unsynced_changes) {
                if state.rng.chance(1, 2) {
                    apply(&mut state.durable_directory, &change);
                }
            }
            state.record_directory();
            return Err(sync_error());
        }
        state.mutate(&[b"sync directory"], |state| {
            if state.ignored_syncs != Some(SyncTarget::Directory) {
                for change in std::mem::take(&mut state.unsynced_changes) {
                    apply(&mut state.durable_directory, &change);
                }
            }
        })
    }
}

impl SimDisk {
    fn handle(&self, state: &State, inode: usize) -> SimFile {
        SimFile {
            state: Arc::clone(&self.state),
            inode,
            boot: state.boot,
        }
    }
}

impl DiskFile for SimFile {
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        let state = &mut *self.running()?;
        let inode = self.inode as u64;
        state.mutate(&[b"append", &inode.to_le_bytes(), bytes], |state| {
            state.inodes[self.inode].cached.extend_from_slice(bytes);
        })
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let state = self.running()?;
        let source = usize::try_from(offset)
            .ok()
            .and_then(|start| {
                state.inodes[self.inode]
                    .cached
                    .get(start..)?
                    .get(..buf.len())
            })
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        buf.copy_from_slice(source);
        Ok(())
    }

    fn size(&self) -> io::Result<u64> {
        Ok(self.running()?.inodes[self.inode].cached.len() as u64)
    }

    fn sync(&mut self) -> io::Result<()> {
        let state = &mut *self.running()?;
        if state.sync_fails() {
            state.operations += 1;
            state.tear(self.inode);
            return Err(sync_error());
        }
        let inode = self.inode as u64;
        state.mutate(&[b"sync", &inode.to_le_bytes()], |state| {
            let inode = &mut state.inodes[self.inode];
            if let Some(SyncTarget::Files(suffix)) = state.ignored_syncs
                && inode.name.ends_with(suffix)
            {
                return;
            }
            // After a failed sync the durable part may be too short. The gap stays a hole.
            inode.durable.resize(inode.dirty_from, 0);
            inode
                .durable
                .extend_from_slice(&inode.cached[inode.dirty_from..]);
            inode.dirty_from = inode.cached.len();
        })
    }
}

impl SimFile {
    fn running(&self) -> io::Result<MutexGuard<'_, State>> {
        let state = lock(&self.state);
        state.check_running()?;
        if state.boot != self.boot {
            return Err(io::Error::other("this file was opened before the crash"));
        }
        Ok(state)
    }
}

impl State {
    fn check_running(&self) -> io::Result<()> {
        match self.stopped {
            None => Ok(()),
            Some(Stop::PowerFailure) => Err(io::Error::other("the simulated machine has crashed")),
            Some(Stop::Kill) => Err(io::Error::other("the program was killed")),
        }
    }

    fn find(&self, name: &str) -> io::Result<usize> {
        let inode = self.directory.get(name).copied();
        inode.ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, name.to_owned()))
    }

    /// Decides what a power failure leaves of the files and the directory.
    fn lose_power(&mut self) {
        for i in 0..self.inodes.len() {
            self.tear(i);
            let inode = &mut self.inodes[i];
            inode.cached.clone_from(&inode.durable);
            inode.dirty_from = inode.durable.len();
        }
        // Each directory change survives on its own, not necessarily in order.
        for change in std::mem::take(&mut self.unsynced_changes) {
            if self.rng.chance(1, 2) {
                apply(&mut self.durable_directory, &change);
            }
        }
        self.directory.clone_from(&self.durable_directory);
        self.record_directory();
    }

    /// Runs one numbered operation, unless something gets in the way. The description goes
    /// into the digest.
    fn mutate(&mut self, description: &[&[u8]], run: impl FnOnce(&mut Self)) -> io::Result<()> {
        self.check_running()?;
        self.record(description);
        self.stopped = self
            .stop_at
            .and_then(|(at, how)| (at == self.operations).then_some(how));
        self.operations += 1;
        // An interrupted operation may still take effect, without its caller finding out.
        if self.stopped.is_none() || self.rng.chance(1, 2) {
            run(self);
        }
        self.check_running()
    }

    fn record(&mut self, parts: &[&[u8]]) {
        for part in parts {
            self.digest = hash64(&[self.digest, hash64(part)].map(u64::to_le_bytes).concat());
        }
    }

    fn record_directory(&mut self) {
        for (name, inode) in self.durable_directory.clone() {
            self.record(&[name.as_bytes(), &(inode as u64).to_le_bytes()]);
        }
    }

    /// Decides what a crash or a failed sync leaves of a file.
    fn tear(&mut self, inode: usize) {
        let durable = self.inodes[inode].durable.len();
        tear(&mut self.inodes[inode], &mut self.rng);
        let survived = self.inodes[inode].durable[durable..].to_vec();
        self.record(&[&survived]);
    }

    fn change_directory(&mut self, change: Change) {
        apply(&mut self.directory, &change);
        self.unsynced_changes.push(change);
    }

    /// Whether the sync that is about to run should fail. Each request is used up once.
    fn sync_fails(&mut self) -> bool {
        let fails =
            self.stopped.is_none() && self.fail_sync_at.is_some_and(|at| self.operations >= at);
        if fails {
            self.fail_sync_at = None;
            self.failed_syncs += 1;
        }
        fails
    }
}

fn apply(directory: &mut Directory, change: &Change) {
    for (name, target) in change {
        match target {
            Some(inode) => directory.insert(name.clone(), *inode),
            None => directory.remove(name),
        };
    }
}

/// Decides what a crash, or a failed sync, leaves of the bytes that were not synced.
///
/// Bytes that were synced earlier are never touched, not even in a shared sector.
fn tear(inode: &mut Inode, rng: &mut Rng) {
    let start = inode.dirty_from;
    let dirty = inode.cached.len() - start;
    // The two extremes are the most common outcomes in practice, so try them often.
    let everything = rng.chance(1, 4);
    let nothing = !everything && rng.chance(1, 3);
    let end = if everything {
        start + dirty
    } else if nothing {
        start
    } else {
        start + rng.below(dirty as u64 + 1) as usize
    };
    if end > start {
        inode.durable.resize(start, 0);
    }
    let mut sector = start;
    while sector < end {
        let sector_end = ((sector / SECTOR + 1) * SECTOR).min(end);
        let written = &inode.cached[sector..sector_end];
        let mut result = vec![0; written.len()];
        match rng.below(8) {
            _ if everything => result.copy_from_slice(written),
            0..4 => result.copy_from_slice(written),
            // The file has grown, but this sector was never written.
            4 | 5 => {}
            // The sector still holds data of a file that was deleted long ago.
            6 => rng.fill(&mut result),
            _ => {
                let torn_at = rng.below(written.len() as u64) as usize;
                result[..torn_at].copy_from_slice(&written[..torn_at]);
            }
        }
        inode.durable.extend_from_slice(&result);
        sector = sector_end;
    }
    inode.dirty_from = inode.cached.len();
}

fn sync_error() -> io::Error {
    io::Error::other("injected sync failure")
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    // A test that panicked while holding the lock has already failed.
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use aegis_env::read_file;

    use super::*;

    const RUNS: u64 = 300;

    fn disk(seed: u64) -> SimDisk {
        SimDisk::new(Rng::from_seed(seed))
    }

    /// Writes a synced file with some unsynced data at its end.
    fn half_synced_file(disk: &SimDisk) -> Vec<u8> {
        let mut file = disk.create("a").unwrap();
        file.append(b"synced").unwrap();
        file.sync().unwrap();
        disk.sync_dir().unwrap();
        file.append(&[7; 2000]).unwrap();
        read_file(disk, "a").unwrap()
    }

    #[test]
    fn a_crash_keeps_synced_data_and_does_everything_possible_to_the_rest() {
        let (mut nothing, mut everything, mut shorter, mut holes) = (0, 0, 0, 0);
        for seed in 0..RUNS {
            let disk = disk(seed);
            let written = half_synced_file(&disk);
            disk.crash();
            disk.restart();
            let found = read_file(&disk, "a").unwrap();

            assert!(found.starts_with(b"synced"), "seed {seed}");
            assert!(found.len() <= written.len(), "seed {seed}");
            nothing += u32::from(found == b"synced");
            everything += u32::from(found == written);
            shorter += u32::from(found.len() < written.len() && written.starts_with(&found));
            holes += u32::from(!written.starts_with(&found));
        }
        // Each outcome must be common, or the crash tests would miss some of them.
        for count in [nothing, everything, shorter, holes] {
            assert!(count > 30, "{nothing} {everything} {shorter} {holes}");
        }
    }

    #[test]
    fn a_name_is_durable_only_after_the_directory_was_synced() {
        let survived = |sync_dir: bool| {
            let survivors = (0..RUNS).filter(|&seed| {
                let disk = disk(seed);
                disk.create("a").unwrap().sync().unwrap();
                if sync_dir {
                    disk.sync_dir().unwrap();
                }
                disk.crash();
                disk.restart();
                disk.open("a").is_ok()
            });
            survivors.count() as u64
        };
        assert_eq!(survived(true), RUNS);
        assert!((RUNS / 4..RUNS * 3 / 4).contains(&survived(false)));
    }

    #[test]
    fn a_rename_is_atomic_even_if_it_was_not_synced() {
        for seed in 0..RUNS {
            let disk = disk(seed);
            for (name, content) in [("old", b"1"), ("new", b"2")] {
                let mut file = disk.create(name).unwrap();
                file.append(content).unwrap();
                file.sync().unwrap();
            }
            disk.sync_dir().unwrap();
            disk.rename("new", "old").unwrap();
            assert_eq!(read_file(&disk, "old").unwrap(), b"2");
            disk.crash();
            disk.restart();
            let renamed = disk.open("new").is_err();
            let expected = if renamed { b"2" } else { b"1" };
            assert_eq!(read_file(&disk, "old").unwrap(), expected);
        }
    }

    #[test]
    fn everything_fails_between_a_crash_and_the_restart() {
        let disk = disk(1);
        let mut file = disk.create("a").unwrap();
        disk.sync_dir().unwrap();
        disk.crash_at(disk.operations());
        assert!(file.append(b"x").is_err());
        assert!(disk.is_crashed());
        assert!(file.size().is_err() && disk.list().is_err() && disk.create("b").is_err());
        disk.restart();
        assert!(file.size().is_err(), "a handle must not survive the crash");
        assert_eq!(disk.list().unwrap(), ["a"]);
    }

    /// This is the trap for programs that trust what they find after a restart.
    #[test]
    fn a_killed_program_leaves_data_that_looks_fine_but_is_not_durable() {
        let lost = (0..RUNS).filter(|&seed| {
            let disk = disk(seed);
            let written = half_synced_file(&disk);
            let mut file = disk.open("a").unwrap();
            disk.kill();
            assert!(disk.open("a").is_err() && disk.is_crashed());
            disk.restart();
            assert!(file.append(b"x").is_err(), "a handle must not survive");
            assert_eq!(read_file(&disk, "a").unwrap(), written);
            disk.crash();
            disk.restart();
            read_file(&disk, "a").unwrap() != written
        });
        assert!(lost.count() as u64 > RUNS / 2);
    }

    #[test]
    fn data_lost_by_a_failed_sync_stays_lost_although_the_next_sync_succeeds() {
        let lost = (0..RUNS).filter(|&seed| {
            let disk = disk(seed);
            half_synced_file(&disk);
            let mut file = disk.open("a").unwrap();
            disk.fail_sync_at(0);
            assert!(file.sync().is_err());
            file.append(b"more").unwrap();
            file.sync().unwrap();
            let before = read_file(&disk, "a").unwrap();
            disk.crash();
            disk.restart();
            let after = read_file(&disk, "a").unwrap();
            assert_eq!(after.len(), before.len());
            assert!(after.ends_with(b"more"));
            before != after
        });
        assert!(lost.count() as u64 > RUNS / 2);
    }

    #[test]
    fn an_ignored_sync_reports_success_and_does_nothing() {
        let lost = (0..RUNS).filter(|&seed| {
            let disk = disk(seed);
            disk.ignore_syncs(SyncTarget::Files(".wal"));
            let mut file = disk.create("a.wal").unwrap();
            disk.sync_dir().unwrap();
            file.append(b"x").unwrap();
            file.sync().unwrap();
            disk.crash();
            disk.restart();
            read_file(&disk, "a.wal").unwrap() != b"x"
        });
        assert!(lost.count() as u64 > RUNS / 4);
    }

    #[test]
    fn the_same_seed_gives_the_same_crash() {
        let run = |seed| {
            let disk = disk(seed);
            half_synced_file(&disk);
            disk.crash();
            disk.restart();
            (read_file(&disk, "a").unwrap(), disk.digest())
        };
        assert!((0..RUNS).all(|seed| run(seed) == run(seed)));
        let digests: std::collections::BTreeSet<u64> = (0..RUNS).map(|seed| run(seed).1).collect();
        assert!(
            digests.len() as u64 > RUNS / 4,
            "crashes must show in the digest"
        );
    }
}
