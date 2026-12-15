//! The host side of `dbdcx:runtime/external-sources`, on files in memory.
//!
//! Everything that a host may have to wait for is pending until the host completes it: opening a source, its size, a read,
//! a skip and each piece of a stream. So an extension that does not wait fails here, although the bytes are there.

use std::collections::HashMap;

use crate::types::{NextState, OpenState, ReadState, SizeState, SkipState, SourceError};
use crate::{Error, Result};

/// The longest range of a read (runtime contract, External Sources).
const MAX_READ: u32 = 8 << 20;
/// The longest piece of a stream.
const MAX_PIECE: usize = 65_536;

/// An external source of a test.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalSourceFile {
    pub path: String,
    /// None: the file is listed, but does not exist anymore
    pub content: Option<Vec<u8>>,
    /// Whether it has random access. Then its size is in the metadata too
    pub random_access: bool,
}

impl ExternalSourceFile {
    /// A file with random access.
    pub fn new(path: impl Into<String>, content: impl Into<Vec<u8>>) -> Self {
        Self {
            path: path.into(),
            content: Some(content.into()),
            random_access: true,
        }
    }

    /// A file that can only be read from its beginning to its end, and whose size is not known.
    pub fn sequential(path: impl Into<String>, content: impl Into<Vec<u8>>) -> Self {
        Self {
            random_access: false,
            ..Self::new(path, content)
        }
    }

    /// A file that does not exist.
    pub fn missing(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            content: None,
            random_access: true,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Reader,
    Read { offset: u64, length: u32 },
    Stream { offset: u64 },
    Skip { length: u64 },
}

struct Entry {
    kind: Kind,
    /// The binding and the index of the source
    source: (u32, u32),
    /// Whether a reader or a stream is not open yet
    opening: bool,
    /// Whether the size, the bytes of a read, the next piece of a stream or a skip are not there yet
    pending: bool,
}

/// What the extension asked for: `Ok(None)` while it is pending.
type Outcome<T> = std::result::Result<Option<T>, SourceError>;

/// The source sets of a runtime by their binding, and what the extension opened.
#[derive(Default)]
pub struct ExternalSourceTable {
    /// None: the sources are not known yet
    sets: HashMap<u32, Option<Vec<ExternalSourceFile>>>,
    entries: HashMap<u32, Entry>,
    last_handle: u32,
    max_reads: usize,
    bytes_read: u64,
}

impl ExternalSourceTable {
    /// Binds a source set; None for one whose sources are not known yet.
    pub fn bind(&mut self, binding: u32, sources: Option<Vec<ExternalSourceFile>>) {
        self.sets.insert(binding, sources);
    }

    /// Does what the extension waits for with this handle; ignored if it dropped it meanwhile.
    pub fn complete(&mut self, handle: u32) {
        if let Some(entry) = self.entries.get_mut(&handle) {
            match entry.opening {
                true => entry.opening = false,
                false => entry.pending = false,
            }
        }
    }

    /// The resources that the extension has not dropped yet.
    pub fn live(&self) -> usize {
        self.entries.len()
    }

    /// The most reads that were there at the same time.
    pub fn max_reads(&self) -> usize {
        self.max_reads
    }

    /// The bytes that the extension got, from ranges and streams.
    pub fn bytes_read(&self) -> u64 {
        self.bytes_read
    }

    /// The content of the source of an entry.
    fn content(&self, entry: &Entry) -> std::result::Result<&[u8], SourceError> {
        let (binding, index) = entry.source;
        let set = self.sets.get(&binding).ok_or(SourceError::Invalid)?;
        let set = set.as_ref().ok_or(SourceError::Unavailable)?;
        let file = set.get(index as usize).ok_or(SourceError::Invalid)?;
        if !file.random_access && matches!(entry.kind, Kind::Reader | Kind::Read { .. }) {
            return Err(SourceError::Unsupported);
        }
        file.content.as_deref().ok_or(SourceError::NotFound)
    }

    /// The entry with this handle. The bindings have a type per resource, so a wrong handle is a trap.
    fn entry(&self, handle: u32) -> Result<&Entry> {
        let entry = self.entries.get(&handle);
        entry.ok_or_else(|| Error::new(format!("there is no external source {handle}")))
    }

    fn insert(&mut self, kind: Kind, source: (u32, u32)) -> u32 {
        self.last_handle += 1;
        let entry = Entry {
            kind,
            source,
            opening: matches!(kind, Kind::Reader | Kind::Stream { .. }),
            pending: true,
        };
        self.entries.insert(self.last_handle, entry);
        let reads = self.entries.values().filter(|e| matches!(e.kind, Kind::Read { .. }));
        self.max_reads = self.max_reads.max(reads.count());
        self.last_handle
    }

    /// `open-random-reader(binding, index) -> random-reader`
    pub fn open_random_reader(&mut self, binding: u32, index: u32) -> u32 {
        self.insert(Kind::Reader, (binding, index))
    }

    /// `open-stream-reader(binding, index) -> stream-reader`
    pub fn open_stream_reader(&mut self, binding: u32, index: u32) -> u32 {
        self.insert(Kind::Stream { offset: 0 }, (binding, index))
    }

    /// `opened() -> open-state` of both readers.
    pub fn opened(&self, reader: u32) -> Result<OpenState> {
        let entry = self.entry(reader)?;
        Ok(match self.content(entry) {
            _ if entry.opening => OpenState::Pending,
            Ok(_) => OpenState::Open,
            Err(error) => OpenState::Failed(error),
        })
    }

    /// The content that an entry needs, once it is open and nothing is pending.
    fn available(&self, entry: &Entry) -> Outcome<&[u8]> {
        match entry.opening || entry.pending {
            true => Ok(None),
            false => self.content(entry).map(Some),
        }
    }

    /// `random-reader.size() -> size-state`
    pub fn size(&self, reader: u32) -> Result<SizeState> {
        Ok(match self.available(self.entry(reader)?) {
            Ok(None) => SizeState::Pending,
            Ok(Some(content)) => SizeState::Known(content.len() as u64),
            Err(error) => SizeState::Failed(error),
        })
    }

    /// `random-reader.start-read(offset, length) -> pending-read`
    pub fn start_read(&mut self, reader: u32, offset: u64, length: u32) -> Result<u32> {
        let source = self.entry(reader)?.source;
        Ok(self.insert(Kind::Read { offset, length }, source))
    }

    /// The bytes of a read.
    fn range(&self, entry: &Entry) -> Outcome<&[u8]> {
        let Kind::Read { offset, length } = entry.kind else {
            return Err(SourceError::Invalid);
        };
        let Some(content) = self.available(entry)? else {
            return Ok(None);
        };
        if !(1..=MAX_READ).contains(&length) {
            return Err(SourceError::Invalid);
        }
        let start = usize::try_from(offset).map_err(|_| SourceError::OutOfRange)?;
        let rest = content.get(start..).ok_or(SourceError::OutOfRange)?;
        Ok(Some(&rest[..rest.len().min(length as usize)]))
    }

    /// `pending-read.get() -> read-state`
    pub fn get_read(&mut self, read: u32) -> Result<ReadState> {
        let state = match self.range(self.entry(read)?) {
            Ok(None) => ReadState::Pending,
            Ok(Some(bytes)) => ReadState::Read(bytes.to_vec()),
            Err(error) => ReadState::Failed(error),
        };
        if let ReadState::Read(bytes) = &state {
            self.bytes_read += bytes.len() as u64;
        }
        Ok(state)
    }

    /// `stream-reader.next() -> next-state`
    pub fn next(&mut self, stream: u32) -> Result<NextState> {
        let entry = self.entry(stream)?;
        let state = match (self.available(entry), entry.kind) {
            (Ok(None), _) => NextState::Pending,
            (Err(error), _) => NextState::Failed(error),
            (Ok(Some(content)), Kind::Stream { offset }) => {
                // `advance` keeps the offset within the content
                let rest = content.get(offset as usize..).unwrap_or_default();
                match &rest[..rest.len().min(MAX_PIECE)] {
                    [] => NextState::End,
                    piece => NextState::Read(piece.to_vec()),
                }
            }
            _ => NextState::Failed(SourceError::Invalid),
        };
        if let NextState::Read(piece) = &state {
            self.bytes_read += piece.len() as u64;
            self.advance(stream, piece.len() as u64)?;
        }
        Ok(state)
    }

    /// `stream-reader.start-skip(length) -> pending-skip`
    pub fn start_skip(&mut self, stream: u32, length: u64) -> Result<u32> {
        let source = self.entry(stream)?.source;
        let length = self.advance(stream, length)?;
        Ok(self.insert(Kind::Skip { length }, source))
    }

    /// `pending-skip.get() -> skip-state`
    pub fn get_skip(&self, skip: u32) -> Result<SkipState> {
        let entry = self.entry(skip)?;
        Ok(match (self.available(entry), entry.kind) {
            (Ok(None), _) => SkipState::Pending,
            (Ok(Some(_)), Kind::Skip { length }) => SkipState::Skipped(length),
            (Ok(Some(_)), _) => SkipState::Failed(SourceError::Invalid),
            (Err(error), _) => SkipState::Failed(error),
        })
    }

    /// Moves a stream on, at most to its end. Its next piece is then pending again. Returns by how much it moved.
    fn advance(&mut self, stream: u32, length: u64) -> Result<u64> {
        let size = self
            .content(self.entry(stream)?)
            .map_or(0, |content| content.len() as u64);
        match self.entries.get_mut(&stream) {
            Some(Entry {
                kind: Kind::Stream { offset },
                pending,
                ..
            }) => {
                let moved = length.min(size - *offset);
                *offset += moved;
                *pending = true;
                Ok(moved)
            }
            _ => Err(Error::new(format!("there is no stream {stream}"))),
        }
    }

    /// `[resource-drop]` of every resource.
    pub fn release(&mut self, handle: u32) {
        self.entries.remove(&handle);
    }
}
