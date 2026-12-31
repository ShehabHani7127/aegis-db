use std::fmt;
use std::sync::PoisonError;

/// The result of a transactional operation.
pub type Result<T> = std::result::Result<T, Error>;

/// Why a transactional operation failed.
#[derive(Debug)]
pub enum Error {
    /// Another transaction got in the way. This one has been aborted and left no trace, so
    /// it can simply be run again from the start.
    Conflict,
    /// The caller asked for something that is not supported.
    InvalidArgument(&'static str),
    /// The storage engine failed. If this is the result of a commit, the transaction may or
    /// may not be there when the database is opened again, but never in part.
    Storage(aegis_storage::Error),
    /// The database contains an entry that this version of the code would not have written.
    Malformed(&'static str),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict => f.write_str("aborted because of a conflict, try again"),
            Self::InvalidArgument(reason) => write!(f, "invalid argument: {reason}"),
            Self::Storage(error) => write!(f, "storage: {error}"),
            Self::Malformed(what) => write!(f, "malformed {what}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(error) => Some(error),
            _ => None,
        }
    }
}

impl From<aegis_storage::Error> for Error {
    fn from(error: aegis_storage::Error) -> Self {
        Self::Storage(error)
    }
}

/// A thread panicked in the middle of a commit, so nothing is certain any more.
impl<T> From<PoisonError<T>> for Error {
    fn from(_: PoisonError<T>) -> Self {
        Self::Storage(aegis_storage::Error::Stopped)
    }
}
