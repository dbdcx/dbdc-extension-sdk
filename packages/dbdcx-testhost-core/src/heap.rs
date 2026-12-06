//! The shared memory of a worker, as the host sees it.

use crate::{Error, Result};

/// Bounds-checked access to a worker's heap.
pub trait Heap {
    fn read(&self, offset: u32, length: u32) -> Result<Vec<u8>>;
    fn write(&self, offset: u32, bytes: &[u8]) -> Result<()>;

    fn read_u32(&self, offset: u32) -> Result<u32> {
        let bytes = self.read(offset, 4)?;
        Ok(u32::from_le_bytes(
            bytes.try_into().map_err(|_| Error::new("short read"))?,
        ))
    }

    fn read_u64(&self, offset: u32) -> Result<u64> {
        let bytes = self.read(offset, 8)?;
        Ok(u64::from_le_bytes(
            bytes.try_into().map_err(|_| Error::new("short read"))?,
        ))
    }

    fn write_u16(&self, offset: u32, value: u16) -> Result<()> {
        self.write(offset, &value.to_le_bytes())
    }

    fn write_u32(&self, offset: u32, value: u32) -> Result<()> {
        self.write(offset, &value.to_le_bytes())
    }

    fn write_u64(&self, offset: u32, value: u64) -> Result<()> {
        self.write(offset, &value.to_le_bytes())
    }
}
