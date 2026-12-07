//! Functions that read external sources.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::functions::{
    BoxedWorkStep, Context, Description, Function, HostContext, Metadata, Morsel, StepOptions, Unit, WorkStep,
};
use dbdcx::runtime::external_sources::ExternalSource;

/// The bytes of a read of read_external_sources: no divisor of the sizes in the tests.
const PIECE: u32 = 30_011;

async fn read_stream(cx: &HostContext, source: &ExternalSource) -> Result<Vec<u8>, Error> {
    let mut stream = cx.stream_external_source(source).await?;
    let mut content = Vec::new();
    while let Some(piece) = stream.next().await? {
        content.extend(piece);
    }
    Ok(content)
}

/// Reads a source in pieces, always one ahead.
async fn read_pieces(cx: &HostContext, source: &ExternalSource) -> Result<Vec<u8>, Error> {
    let reader = cx.open_external_source(source).await?;
    let size = reader.size().await?;
    if source.size.is_some_and(|known| known != size) {
        return Err(Error::new("the metadata have another size than the reader"));
    }
    let mut content = Vec::new();
    let mut next = reader.start_read(0, PIECE);
    let mut offset = 0;
    while offset < size {
        offset = (offset + u64::from(PIECE)).min(size);
        let piece = std::mem::replace(&mut next, reader.start_read(offset, PIECE));
        content.extend(piece.finish().await?);
    }
    match next.finish().await?.is_empty() {
        true => Ok(content),
        false => Err(Error::new("there are bytes behind the end")),
    }
}

/// One row `<path>: <content>` per source, which is a morsel. Reads sources with random access in both ways. The name
/// of the column is the first line of the first source, which planning reads.
pub struct ReadExternalSources {
    sources: Vec<ExternalSource>,
    next: AtomicUsize,
    column: String,
}

impl Function for ReadExternalSources {
    async fn describe_call(metadata: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        let sources = metadata.external_sources(0)?;
        let first = sources.first().ok_or("there are no sources")?;
        let head = match first.random_access {
            true => cx.open_external_source(first).await?.read(0, 64).await?,
            false => cx
                .stream_external_source(first)
                .await?
                .next()
                .await?
                .unwrap_or_default(),
        };
        let line = head.split(|byte| *byte == b'\n').next().unwrap_or_default();
        let column = String::from_utf8_lossy(line).into_owned();
        Ok(Description {
            plan_data: Some(column.clone().into_bytes()),
            ..Description::from_schema(&Schema::new(vec![Field::new(column, DataType::Utf8, false)]))?
        })
    }

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let column = metadata.plan_data().ok_or("the plan data is missing")?;
        Ok(Self {
            sources: metadata.external_sources(0)?,
            next: AtomicUsize::new(0),
            column: String::from_utf8_lossy(column).into_owned(),
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

async fn emit_row(cx: &mut Context, column: &str, value: &str) -> Result<(), Error> {
    let values = Arc::new(StringArray::from(vec![value])) as ArrayRef;
    let batch = RecordBatch::try_from_iter([(column, values)]).map_err(|e| Error::new(e.to_string()))?;
    cx.emit_batch(&batch).await
}

impl WorkStep for ReadExternalSources {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("read sources")
            .unit(Unit::Items)
            .estimate(self.sources.len() as u64)
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        let Some(source) = self.sources.get(self.next.fetch_add(1, Ordering::Relaxed)) else {
            return Ok(Morsel::Done);
        };
        let content = read_stream(cx, source).await?;
        if source.random_access && read_pieces(cx, source).await? != content {
            return Err(Error::new("the reader and the stream return different bytes"));
        }
        let row = format!("{}: {}", source.path, String::from_utf8_lossy(&content));
        emit_row(cx, &self.column, &row).await?;
        cx.progress(1);
        Ok(Morsel::More)
    }
}

/// One row with a range of the first source in its first argument. The others are strings: `random` or `stream`, the
/// offset, and the length, which only `random` uses. A stream skips to the offset, and returns how many bytes it skipped
/// and its next piece: `<skipped>:<piece>`.
pub struct ReadExternalRange {
    source: ExternalSource,
    random: bool,
    offset: u64,
    length: u32,
    claimed: AtomicBool,
}

impl Function for ReadExternalRange {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Schema::new(vec![Field::new("range", DataType::Utf8, false)]))
    }

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let sources = metadata.external_sources(0)?;
        let invalid = |_| Error::new("an argument is no number");
        Ok(Self {
            source: sources.into_iter().next().ok_or("there are no sources")?,
            random: metadata.string_argument(1)? == "random",
            offset: metadata.string_argument(2)?.parse().map_err(invalid)?,
            length: metadata.string_argument(3)?.parse().map_err(invalid)?,
            claimed: AtomicBool::new(false),
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for ReadExternalRange {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("read range")
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let bytes = if self.random {
            let reader = cx.open_external_source(&self.source).await?;
            reader.read(self.offset, self.length).await?
        } else {
            let mut stream = cx.stream_external_source(&self.source).await?;
            let skipped = stream.skip(self.offset).await?;
            let rest = stream.next().await?.unwrap_or_default();
            [format!("{skipped}:").as_bytes(), &rest].concat()
        };
        emit_row(cx, "range", &String::from_utf8_lossy(&bytes)).await?;
        Ok(Morsel::More)
    }
}

dbdcx::export! {
    table "read_external_sources" => ReadExternalSources,
    table "read_external_range" => ReadExternalRange,
}
