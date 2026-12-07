//! The shared memory of a runtime, as the host sees it.

use crate::{Error, Result};

/// Bounds-checked access to a runtime's heap.
pub trait Heap {
    fn read(&self, offset: u32, length: u32) -> Result<Vec<u8>>;
    fn write(&self, offset: u32, bytes: &[u8]) -> Result<()>;

    fn read_u32(&self, offset: u32) -> Result<u32> {
        let bytes = self.read(offset, 4)?;
        Ok(u32::from_le_bytes(
            bytes.try_into().map_err(|_| Error::new("short read"))?,
        ))
    }

    fn write_u32(&self, offset: u32, value: u32) -> Result<()> {
        self.write(offset, &value.to_le_bytes())
    }
}
