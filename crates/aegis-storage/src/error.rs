use std::fmt;
use std::io;
use std::sync::PoisonError;

/// The result of a storage operation.
pub type Result<T> = std::result::Result<T, Error>;

/// Why a storage operation failed.
#[derive(Debug)]
pub enum Error {
    /// The disk reported an error.
    Io(io::Error),
    /// A file does not contain what the engine once wrote to it.
    Corruption {
        /// The damaged file.
        file: String,
        /// What is wrong with it.
        detail: String,
    },
    /// The caller asked for something the engine does not support.
    InvalidArgument(&'static str),
    /// An earlier write failed, so the engine no longer knows what is on disk. The only
    /// way forward is to open it again (`DESIGN.md` section 4.7).
    Stopped,
}

impl Error {
    pub(crate) fn corruption(file: &str, detail: impl Into<String>) -> Self {
        Self::Corruption {
            file: file.to_owned(),
            detail: detail.into(),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "disk error: {error}"),
            Self::Corruption { file, detail } => write!(f, "{file} is corrupted: {detail}"),
            Self::InvalidArgument(reason) => write!(f, "invalid argument: {reason}"),
            Self::Stopped => f.write_str("the engine stopped after an earlier error"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// A thread panicked while it held a lock, so the data behind it may be half changed.
impl<T> From<PoisonError<T>> for Error {
    fn from(_: PoisonError<T>) -> Self {
        Self::Stopped
    }
}
