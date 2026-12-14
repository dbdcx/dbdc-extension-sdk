//! External sources (runtime contract, External Sources): files that a call got as an argument. The host reads them and
//! keeps their credentials.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::{Error, task};
use crate::bindings::dbdcx::runtime::external_sources::{
    self as wit, NextState, OpenState, ReadState, SizeState, SkipState, SourceError,
};

const CHUNK: usize = 65_536;

/// The longest range that one read can have.
pub const MAX_READ: u32 = 8 << 20;

/// An external source of the call site, from [`Metadata::external_sources`](crate::functions::Metadata::external_sources).
/// Tasks can get it in their argument.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalSource {
    pub(crate) binding: u32,
    pub(crate) index: u32,
    /// Where the source is, without credentials: tells its format and names it in messages, but cannot fetch it.
    pub path: String,
    /// In bytes, if the host knows it already; otherwise ask [`ExternalSourceReader::size`].
    pub size: Option<u64>,
    /// Whether the source can be read with a [`ExternalSourceReader`]; every source can with a [`ExternalSourceStream`].
    pub random_access: bool,
}

/// The path of a source, for errors.
#[derive(Clone)]
struct Path(Arc<str>);

impl Path {
    fn error(&self, error: SourceError) -> Error {
        let path = &self.0;
        Error::new(match error {
            SourceError::NotFound => format!("the source {path} does not exist"),
            SourceError::OutOfRange => format!("the read begins behind the end of the source {path}"),
            SourceError::Unavailable => format!("the source {path} cannot be read yet"),
            SourceError::Unsupported => format!("the source {path} has no random access"),
            SourceError::Invalid => format!("invalid use of the source {path}"),
            SourceError::Failed => format!("reading the source {path} failed"),
        })
    }
}

// The resources of the host close themselves when they are dropped, also when the call is canceled

/// Reads any range of a source.
pub struct ExternalSourceReader {
    reader: wit::RandomReader,
    path: Path,
}

/// A range that the host reads while the function goes on. Dropping it cancels it.
pub struct ExternalSourceRead {
    read: wit::PendingRead,
    path: Path,
}

/// Reads a source from its beginning to its end.
pub struct ExternalSourceStream {
    stream: wit::StreamReader,
    path: Path,
}

/// Waits until a reader or a stream is open; returns the error if it cannot be opened.
macro_rules! wait_until_open {
    ($resource:expr, $path:expr) => {
        loop {
            match $resource.opened() {
                OpenState::Pending => task::wait_for_external_source($resource.handle()).await,
                OpenState::Open => break,
                OpenState::Failed(error) => return Err($path.error(error)),
            }
        }
    };
}

pub(crate) async fn open(source: &ExternalSource) -> Result<ExternalSourceReader, Error> {
    let path = Path(source.path.as_str().into());
    let reader = wit::open_random_reader(source.binding, source.index);
    wait_until_open!(reader, path);
    Ok(ExternalSourceReader { reader, path })
}

pub(crate) async fn stream(source: &ExternalSource) -> Result<ExternalSourceStream, Error> {
    let path = Path(source.path.as_str().into());
    let stream = wit::open_stream_reader(source.binding, source.index);
    wait_until_open!(stream, path);
    Ok(ExternalSourceStream { stream, path })
}

impl ExternalSourceReader {
    /// The size of the source in bytes.
    pub async fn size(&self) -> Result<u64, Error> {
        loop {
            match self.reader.size() {
                SizeState::Pending => task::wait_for_external_source(self.reader.handle()).await,
                SizeState::Known(size) => return Ok(size),
                SizeState::Failed(error) => return Err(self.path.error(error)),
            }
        }
    }

    /// The bytes of a range of at most [`MAX_READ`] bytes; fewer if the source ends before. A range that begins at the
    /// end is empty, one that begins behind it an error.
    pub async fn read(&self, offset: u64, length: u32) -> Result<Vec<u8>, Error> {
        self.start_read(offset, length).finish().await
    }

    /// Like [`read`](Self::read), but returns at once, e.g. to read ahead: the host reads while the function goes on.
    /// The bytes count against the memory of the query until the read is finished or dropped.
    pub fn start_read(&self, offset: u64, length: u32) -> ExternalSourceRead {
        ExternalSourceRead {
            read: self.reader.start_read(offset, length),
            path: self.path.clone(),
        }
    }
}

impl ExternalSourceRead {
    /// Waits for the bytes.
    pub async fn finish(self) -> Result<Vec<u8>, Error> {
        // Empty until the host has the bytes: many calls wait at the same time
        let mut bytes = Vec::new();
        loop {
            match self.read.get(task::buffer_mut(&mut bytes)?) {
                ReadState::Pending => task::wait_for_external_source(self.read.handle()).await,
                ReadState::Read(length) => {
                    bytes.truncate(length as usize);
                    return Ok(bytes);
                }
                ReadState::TooSmall(length) if length as usize > bytes.len() => bytes.resize(length as usize, 0),
                ReadState::TooSmall(_) => return Err(self.path.error(SourceError::Failed)),
                ReadState::Failed(error) => return Err(self.path.error(error)),
            }
        }
    }
}

impl ExternalSourceStream {
    /// The next bytes, at most 64 KiB; None at the end of the source.
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>, Error> {
        loop {
            let mut piece = vec![0u8; CHUNK];
            match self.stream.next(task::buffer_mut(&mut piece)?) {
                NextState::Pending => {
                    drop(piece);
                    task::wait_for_external_source(self.stream.handle()).await
                }
                NextState::Read(length) => {
                    piece.truncate(length as usize);
                    return Ok(Some(piece));
                }
                NextState::End => return Ok(None),
                NextState::Failed(error) => return Err(self.path.error(error)),
            }
        }
    }

    /// Leaves out the next bytes and returns their number, which is smaller only at the end of the source.
    pub async fn skip(&mut self, length: u64) -> Result<u64, Error> {
        let skip = self.stream.start_skip(length);
        loop {
            match skip.get() {
                SkipState::Pending => task::wait_for_external_source(skip.handle()).await,
                SkipState::Skipped(length) => return Ok(length),
                SkipState::Failed(error) => return Err(self.path.error(error)),
            }
        }
    }
}
