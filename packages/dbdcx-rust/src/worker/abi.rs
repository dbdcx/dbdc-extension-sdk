//! Numbers and layouts of the step ABI (worker contract, Step ABI).

use dbdcx_schemas::{functions, worker};

// The numbers come from the schemas (worker.fbs: WorkerOperation, StepStatus; functions.fbs: Operation)

/// Resume a suspended operation.
pub const OP_RESUME: u32 = worker::WorkerOperation::Resume.0 as u32;
/// Cancel a suspended operation.
pub const OP_CANCEL: u32 = worker::WorkerOperation::Cancel.0 as u32;
/// The capability number of functions: the high byte of its operations.
pub const CAPABILITY_FUNCTIONS: u32 = functions::Operation::DescribeCall.0 as u32 >> 8;

pub const STATUS_OK: i32 = worker::StepStatus::Ok.0;
pub const STATUS_ERROR: i32 = worker::StepStatus::Error.0;
pub const STATUS_OUTPUT: i32 = worker::StepStatus::Output.0;
pub const STATUS_HTTP: i32 = worker::StepStatus::Http.0;
pub const STATUS_YIELD: i32 = worker::StepStatus::Yield.0;

/// The host-owned result record of every step.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorkerResult {
    pub value: u32,
    pub length: u32,
    pub continuation: u32,
    pub report: u32,
}

impl WorkerResult {
    /// The record as the host reads it, little-endian.
    pub(crate) fn to_bytes(self) -> [u8; 16] {
        let fields = [self.value, self.length, self.continuation, self.report];
        let mut bytes = [0; 16];
        for (target, field) in bytes.as_chunks_mut::<4>().0.iter_mut().zip(fields) {
            *target = field.to_le_bytes();
        }
        bytes
    }
}

/// An expected failure: becomes an error status with the message as payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error(pub String);

impl Error {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl From<&str> for Error {
    fn from(message: &str) -> Self {
        Self(message.into())
    }
}

impl From<String> for Error {
    fn from(message: String) -> Self {
        Self(message)
    }
}

/// The successful end of an operation: `value`, `length` and `report` of the result record.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Terminal {
    pub value: u32,
    pub length: u32,
    pub report: u32,
}

impl Terminal {
    /// A handle result (`length = 0`).
    pub fn handle(handle: u32) -> Self {
        Self {
            value: handle,
            ..Self::default()
        }
    }

    /// A payload result: the bytes are copied into an allocation that the host frees.
    pub fn payload(bytes: &[u8]) -> Result<Self, Error> {
        let (value, length) = super::exports::allocate_payload(bytes)?;
        Ok(Self {
            value,
            length,
            report: 0,
        })
    }
}

/// Writes a terminal result and returns its status.
pub(crate) fn complete(result: &mut WorkerResult, outcome: Result<Terminal, Error>) -> i32 {
    match outcome {
        Ok(terminal) => {
            *result = WorkerResult {
                value: terminal.value,
                length: terminal.length,
                continuation: 0,
                report: terminal.report,
            };
            STATUS_OK
        }
        Err(error) => {
            // Without memory for the message, the error has no text
            let (value, length) = super::exports::allocate_payload(error.0.as_bytes()).unwrap_or((0, 0));
            *result = WorkerResult {
                value,
                length,
                continuation: 0,
                report: 0,
            };
            STATUS_ERROR
        }
    }
}
