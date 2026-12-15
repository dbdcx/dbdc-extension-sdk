//! The types of the interfaces (`spec/*/*.wit`) as the host core uses them. Engines convert the types of their bindings,
//! e.g. those of wasmtime or jco, into these, so the tables and the scheduler are the same for every engine.

/// Why a call returned before it was done (`dbdcx:runtime/types.wait`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wait {
    Turn,
    Http(u32),
    ExternalSource,
    Morsel,
}

/// What `tasks.produce-morsel` returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MorselState {
    Pending,
    Ready(Vec<u8>),
    End,
}

/// A value of a metric (`dbdcx:functions/types.metric`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Metric {
    pub id: u32,
    pub value: u64,
}

/// What an extension reports (`dbdcx:functions/types.report`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    pub progress: u64,
    pub estimated_total: Option<u64>,
    pub metrics: Vec<Metric>,
    pub status: Option<String>,
}

/// How severe an event of `logging.log` is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogLevel {
    Trace,
    Info,
    Warning,
    Error,
}

/// An event that the extension logged, and who logged it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEvent {
    pub caller: crate::execution::Caller,
    pub level: LogLevel,
    pub topic: String,
    /// As the extension passed it, also if it is no valid JSON
    pub json: String,
}

/// Why `http.start` did not start a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartError {
    Failed,
    Denied,
    NoSecret,
}

/// What `http.get-response` returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResponseState {
    Pending,
    Ready {
        status: u16,
        headers: Vec<(String, String)>,
    },
    Failed,
}

/// What `http.read-body` returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BodyState {
    Pending,
    Read(Vec<u8>),
    End,
    Failed,
}

/// What `secrets.read` returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SecretValue {
    Read(String),
    NoSecret,
    NotReadable,
    UnknownField,
}

/// Why something of an external source failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceError {
    NotFound,
    OutOfRange,
    Unavailable,
    Unsupported,
    Invalid,
    Failed,
}

/// What `opened` of the readers of external sources returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenState {
    Pending,
    Open,
    Failed(SourceError),
}

/// What `random-reader.size` returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SizeState {
    Pending,
    Known(u64),
    Failed(SourceError),
}

/// What `pending-read.get` returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadState {
    Pending,
    Read(Vec<u8>),
    Failed(SourceError),
}

/// What `stream-reader.next` returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NextState {
    Pending,
    Read(Vec<u8>),
    End,
    Failed(SourceError),
}

/// What `pending-skip.get` returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SkipState {
    Pending,
    Skipped(u64),
    Failed(SourceError),
}
