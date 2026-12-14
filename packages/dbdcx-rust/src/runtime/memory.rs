//! Allocations with an address: those of the host (`heap.alloc`), e.g. metadata and input batches, and documents for the
//! host. They are buffers in a table by their address, so an address that the host got wrong is an error and corrupts
//! nothing.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use super::Error;
use crate::bindings::dbdcx::runtime::types::Buffer;

/// The unit of allocations; its alignment is the one that the runtime contract requires.
type Word = u128;
const WORD: usize = size_of::<Word>();
const _: () = assert!(align_of::<Word>() == 16);

enum Allocation {
    /// The host writes into it, or a document is in it
    Writable(Vec<Word>),
    /// [`shared`] gave it to somebody, so it does not change anymore
    Shared(arrow_buffer::Buffer),
}

static ALLOCATIONS: Mutex<BTreeMap<u32, Allocation>> = Mutex::new(BTreeMap::new());

fn allocations() -> MutexGuard<'static, BTreeMap<u32, Allocation>> {
    ALLOCATIONS.lock().unwrap_or_else(|e| e.into_inner())
}

/// Allocates `size` zeroed bytes; None without memory.
pub(crate) fn allocate(size: usize) -> Option<u32> {
    let words = size.div_ceil(WORD).max(1);
    let mut buffer = Vec::new();
    buffer.try_reserve_exact(words).ok()?;
    buffer.resize(words, 0);
    let address = buffer.as_mut_ptr() as usize as u32;
    allocations().insert(address, Allocation::Writable(buffer));
    Some(address)
}

/// Frees an allocation; other addresses are ignored.
pub(crate) fn free(address: u32) {
    let buffer = allocations().remove(&address);
    drop(buffer);
}

/// Takes over an allocation that the host made for the extension, without a copy. It is freed with the buffer.
pub(crate) fn take(buffer: Buffer) -> Result<arrow_buffer::Buffer, Error> {
    let bytes = shared(buffer)?;
    free(buffer.offset);
    Ok(bytes)
}

/// The bytes of an allocation that the host frees, without a copy. It may free it earlier than the last buffer is
/// dropped, and others can get it as well.
pub(crate) fn shared(buffer: Buffer) -> Result<arrow_buffer::Buffer, Error> {
    let invalid = || Error::new("the host passed a buffer that is no allocation");
    let mut allocations = allocations();
    let allocation = allocations.get_mut(&buffer.offset).ok_or_else(invalid)?;
    if let Allocation::Writable(words) = allocation {
        // The words stay where they are
        *allocation = Allocation::Shared(arrow_buffer::Buffer::from_vec(std::mem::take(words)));
    }
    match allocation {
        Allocation::Shared(bytes) if buffer.length as usize <= bytes.len() => {
            Ok(bytes.slice_with_length(0, buffer.length as usize))
        }
        _ => Err(invalid()),
    }
}

/// Runs `f` on every word that overlaps the range, with the bytes of the word that belong to it. None if the range is
/// not within an allocation.
fn for_each_word(address: u32, length: usize, mut f: impl FnMut(&mut [u8])) -> Option<()> {
    let mut allocations = allocations();
    let (start, allocation) = allocations.range_mut(..=address).next_back()?;
    let Allocation::Writable(buffer) = allocation else {
        return None;
    };
    let begin = (address - start) as usize;
    let end = begin.checked_add(length)?;
    if end > buffer.len() * WORD {
        return None;
    }
    for (index, word) in buffer
        .iter_mut()
        .enumerate()
        .take(end.div_ceil(WORD))
        .skip(begin / WORD)
    {
        let mut bytes = word.to_ne_bytes();
        let offset = index * WORD;
        f(&mut bytes[begin.saturating_sub(offset)..WORD.min(end - offset)]);
        *word = Word::from_ne_bytes(bytes);
    }
    Some(())
}

/// Copies bytes out of an allocation.
pub(crate) fn read(address: u32, length: usize) -> Option<Vec<u8>> {
    let mut copy = Vec::new();
    for_each_word(address, length, |bytes| copy.extend_from_slice(bytes))?;
    Some(copy)
}

/// Copies bytes into an allocation.
pub(crate) fn write(address: u32, bytes: &[u8]) -> Option<()> {
    let mut rest = bytes;
    for_each_word(address, bytes.len(), |target| {
        let (next, remaining) = rest.split_at(target.len());
        target.copy_from_slice(next);
        rest = remaining;
    })
}

/// A document for the host: aligned, unlike the bytes of a `Vec<u8>`, and freed when dropped.
pub(crate) struct Document(u32, usize);

impl Document {
    pub(crate) fn new(bytes: &[u8]) -> Option<Self> {
        let document = Self(allocate(bytes.len())?, bytes.len());
        write(document.0, bytes)?;
        Some(document)
    }

    pub(crate) fn buffer(&self) -> Buffer {
        Buffer {
            offset: self.0,
            length: self.1 as u32,
        }
    }
}

impl Drop for Document {
    fn drop(&mut self) {
        free(self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Addresses are those of wasm32: native tests get the low half of an address, which the table does not look into

    #[test]
    fn allocations_hold_what_was_written() {
        let address = allocate(40).unwrap();
        assert_eq!(read(address, 40).unwrap(), [0; 40]);
        let bytes: Vec<u8> = (1..=33).collect();
        // Across words, at an address within the allocation
        write(address + 5, &bytes).unwrap();
        assert_eq!(read(address + 5, 33).unwrap(), bytes);
        assert_eq!(read(address, 6).unwrap(), [0, 0, 0, 0, 0, 1]);
        assert_eq!(read(address + 37, 3).unwrap(), [33, 0, 0]);
        assert!(read(address + 8, 0).unwrap().is_empty());
        free(address);
        assert_eq!(read(address, 1), None);
    }

    #[test]
    fn several_read_the_same_bytes_until_the_last_is_done() {
        let address = allocate(20).unwrap();
        write(address, &[7; 20]).unwrap();
        let buffer = |length| Buffer {
            offset: address,
            length,
        };
        let (first, second) = (shared(buffer(20)).unwrap(), shared(buffer(3)).unwrap());
        assert_eq!(first.as_ptr(), second.as_ptr(), "nothing is copied");
        assert_eq!(first.as_ptr() as usize as u32, address);
        assert_eq!(write(address, &[8]), None, "it does not change anymore");
        assert!(shared(buffer(33)).is_err(), "longer than the allocation");
        free(address);
        assert!(shared(buffer(20)).is_err(), "the host freed it");
        drop(second);
        assert_eq!(first.as_slice(), [7; 20], "but not for those who have it");
    }

    #[test]
    fn other_ranges_are_refused() {
        let address = allocate(16).unwrap();
        assert_eq!(read(address, 17), None);
        assert_eq!(read(address + 8, 9), None);
        assert_eq!(write(address + 16, &[1]), None);
        assert_eq!(read(address, usize::MAX), None);
        // Only the address that was returned frees it
        free(address + 1);
        assert_eq!(read(address, 16).unwrap(), [0; 16]);
        free(address);
        free(address);
        assert_eq!(write(address, &[1]), None);
    }

    #[test]
    fn an_allocation_is_taken_once() {
        let offset = allocate(20).unwrap();
        write(offset, &[7; 20]).unwrap();
        let buffer = Buffer { offset, length: 20 };
        assert_eq!(take(buffer).unwrap().as_slice(), [7; 20]);
        assert!(take(buffer).is_err(), "it belongs to the buffer");
        let offset = allocate(16).unwrap();
        assert!(take(Buffer { offset, length: 17 }).is_err(), "it is shorter");
    }

    #[test]
    fn an_allocation_of_nothing_has_an_address() {
        let address = allocate(0).unwrap();
        assert_ne!(address, 0);
        free(address);
    }
}
