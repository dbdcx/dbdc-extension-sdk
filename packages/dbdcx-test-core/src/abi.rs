//! The step ABI from the host side: statuses, the result record, payloads and reports (worker contract, Step ABI).

use crate::{Error, Heap, Result};

use dbdcx_schemas::worker::{StepStatus, WorkerOperation};

// The numbers come from the schema (worker.fbs: WorkerOperation, StepStatus)
pub const OP_RESUME: u32 = WorkerOperation::Resume.0 as u32;
pub const OP_CANCEL: u32 = WorkerOperation::Cancel.0 as u32;

/// The outcome of a step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Status {
    /// Status 0: `value` (a handle, or 0), the payload copied out of the heap, the report if any.
    Done {
        value: u32,
        payload: Vec<u8>,
        report: Option<Report>,
    },
    /// A positive status with its message.
    Error(String),
    /// Status -1: offered output, copied by the host.
    Output { continuation: u32, output: Vec<u8> },
    /// Status -2: waiting on an HTTP request.
    Http { continuation: u32, request: u32 },
    /// Status -3: yielded.
    Yield { continuation: u32 },
}

impl Status {
    /// The continuation of a suspension.
    pub fn continuation(&self) -> Option<u32> {
        match self {
            Status::Output { continuation, .. }
            | Status::Http { continuation, .. }
            | Status::Yield { continuation } => Some(*continuation),
            _ => None,
        }
    }

    /// The handle, payload and report of a completed step; an error otherwise.
    pub fn done(self) -> Result<(u32, Vec<u8>, Option<Report>)> {
        match self {
            Status::Done { value, payload, report } => Ok((value, payload, report)),
            other => Err(Error::new(format!("expected a completed step, got {other:?}"))),
        }
    }
}

/// A report at a morsel boundary (worker contract, Reports).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    pub done: bool,
    pub progress: u64,
    pub estimated_total: Option<u64>,
    pub metrics: Vec<(u32, u64)>,
    pub status: Option<String>,
}

/// A decoded result record and the terminal payload that the host must free with `dbdcx_worker_free`.
pub struct Decoded {
    pub status: Status,
    pub free: u32,
}

fn check(condition: bool, message: &str) -> Result<()> {
    if condition { Ok(()) } else { Err(Error::new(message)) }
}

/// Decodes the result record after a step returned `status`.
pub fn decode(heap: &dyn Heap, record: u32, status: i32) -> Result<Decoded> {
    let value = heap.read_u32(record)?;
    let length = heap.read_u32(record + 4)?;
    let continuation = heap.read_u32(record + 8)?;
    let report = heap.read_u32(record + 12)?;
    let suspended = |continuation: u32| -> Result<u32> {
        check(continuation != 0, "a suspension without a continuation")?;
        check(report == 0, "a suspension with a report")?;
        Ok(continuation)
    };
    let terminal = || -> Result<Vec<u8>> {
        check(continuation == 0, "a terminal result with a continuation")?;
        if length == 0 {
            Ok(Vec::new())
        } else {
            heap.read(value, length)
        }
    };
    let free = if length > 0 { value } else { 0 };
    let (status, free) = match status {
        status if status == StepStatus::Ok.0 => {
            let payload = terminal()?;
            let report = if report == 0 {
                None
            } else {
                Some(read_report(heap, report)?)
            };
            (Status::Done { value, payload, report }, free)
        }
        status if status > 0 => (Status::Error(String::from_utf8_lossy(&terminal()?).into_owned()), free),
        status if status == StepStatus::Output.0 => {
            check(length > 0, "offered output without bytes")?;
            let output = heap.read(value, length)?;
            (
                Status::Output {
                    continuation: suspended(continuation)?,
                    output,
                },
                0,
            )
        }
        status if status == StepStatus::Http.0 => (
            Status::Http {
                continuation: suspended(continuation)?,
                request: value,
            },
            0,
        ),
        status if status == StepStatus::Yield.0 => (
            Status::Yield {
                continuation: suspended(continuation)?,
            },
            0,
        ),
        status => return Err(Error::new(format!("invalid status {status}"))),
    };
    Ok(Decoded { status, free })
}

fn read_report(heap: &dyn Heap, address: u32) -> Result<Report> {
    check(address.is_multiple_of(8), "the report is not 8-byte aligned")?;
    let flags = heap.read_u32(address)?;
    let count = heap.read_u32(address + 4)?;
    let progress = heap.read_u64(address + 8)?;
    let estimated_total = heap.read_u64(address + 16)?;
    let status_pointer = heap.read_u32(address + 24)?;
    let status_length = heap.read_u32(address + 28)?;
    let mut metrics = Vec::new();
    for i in 0..count {
        let metric = address + 32 + i * 16;
        metrics.push((heap.read_u32(metric)?, heap.read_u64(metric + 8)?));
    }
    let status = if flags & 4 != 0 {
        Some(String::from_utf8(heap.read(status_pointer, status_length)?).map_err(Error::other)?)
    } else {
        None
    };
    Ok(Report {
        done: flags & 1 != 0,
        progress,
        estimated_total: (flags & 2 != 0).then_some(estimated_total),
        metrics,
        status,
    })
}
