//! Bounds-checked access to the shared heap of a worker.

use wasmtime::SharedMemory;
use wasmtime::{Result, bail};

/// The shared memory of a worker, as seen by the host.
#[derive(Clone)]
pub struct Heap(SharedMemory);

impl Heap {
    pub fn new(memory: SharedMemory) -> Self {
        Self(memory)
    }

    pub fn memory(&self) -> &SharedMemory {
        &self.0
    }

    /// The start of a range of `length` bytes at `offset`, after checking it lies within the heap.
    fn range(&self, offset: u32, length: u32) -> Result<*mut u8> {
        let data = self.0.data();
        let end = offset as usize + length as usize;
        if end > data.len() {
            bail!("heap range {offset}+{length} exceeds the heap of {} bytes", data.len());
        }
        Ok(data.as_ptr().cast::<u8>().cast_mut().wrapping_add(offset as usize))
    }

    pub fn read(&self, offset: u32, length: u32) -> Result<Vec<u8>> {
        let source = self.range(offset, length)?;
        let mut bytes = vec![0; length as usize];
        // SAFETY: the range is within the heap; guests may write concurrently, as with any shared memory
        unsafe { std::ptr::copy_nonoverlapping(source, bytes.as_mut_ptr(), bytes.len()) };
        Ok(bytes)
    }

    pub fn write(&self, offset: u32, bytes: &[u8]) -> Result<()> {
        let target = self.range(offset, bytes.len() as u32)?;
        // SAFETY: the range is within the heap
        unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), target, bytes.len()) };
        Ok(())
    }

    pub fn read_u32(&self, offset: u32) -> Result<u32> {
        Ok(u32::from_le_bytes(self.read(offset, 4)?.try_into().unwrap()))
    }

    pub fn write_u32(&self, offset: u32, value: u32) -> Result<()> {
        self.write(offset, &value.to_le_bytes())
    }

    pub fn read_u64(&self, offset: u32) -> Result<u64> {
        Ok(u64::from_le_bytes(self.read(offset, 8)?.try_into().unwrap()))
    }

    pub fn write_u16(&self, offset: u32, value: u16) -> Result<()> {
        self.write(offset, &value.to_le_bytes())
    }

    pub fn write_u64(&self, offset: u32, value: u64) -> Result<()> {
        self.write(offset, &value.to_le_bytes())
    }
}

impl dbdcx_testhost_core::Heap for Heap {
    fn read(&self, offset: u32, length: u32) -> dbdcx_testhost_core::Result<Vec<u8>> {
        Heap::read(self, offset, length).map_err(dbdcx_testhost_core::Error::other)
    }

    fn write(&self, offset: u32, bytes: &[u8]) -> dbdcx_testhost_core::Result<()> {
        Heap::write(self, offset, bytes).map_err(dbdcx_testhost_core::Error::other)
    }
}
