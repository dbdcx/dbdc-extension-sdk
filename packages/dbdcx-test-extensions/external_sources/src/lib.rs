//! Functions that read external sources.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::functions::{Description, Function, HostContext, Metadata, RunContext, TableWork, Unit, Worker};
use dbdcx::runtime::external_sources::ExternalSource;
use dbdcx_test_extension_common::{from_bytes, to_bytes};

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
pub struct ReadExternalSources;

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
            progress: Unit::Items,
            ..Description::from_schema(&Schema::new(vec![Field::new(&column, DataType::Utf8, false)]))?
        })
    }

    async fn run(metadata: &Metadata, run: &mut RunContext) -> Result<(), Error> {
        let sources = metadata.external_sources(0)?.len() as u64;
        run.estimate(sources);
        let work = TableWork::new(read_sources)
            .produces_output()
            .constant_state(metadata.bytes())
            .consumes_morsel_list((0..sources).map(|source| to_bytes([source])));
        run.yield_work(work).await?;
        Ok(())
    }
}

/// Gets the metadata of the call; a morsel is the number of a source.
async fn read_sources(metadata: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let metadata = Metadata::parse(metadata.to_vec())?;
    let column = metadata.plan_data().ok_or("the plan data is missing")?;
    let column = String::from_utf8_lossy(column);
    let sources = metadata.external_sources(0)?;
    while let Some(source) = worker.next_morsel().await? {
        let [source] = from_bytes(&source)?;
        let source = sources.get(source as usize).ok_or("there is no such source")?;
        let content = read_stream(worker, source).await?;
        if source.random_access && read_pieces(worker, source).await? != content {
            return Err(Error::new("the reader and the stream return different bytes"));
        }
        let row = format!("{}: {}", source.path, String::from_utf8_lossy(&content));
        emit_row(worker, &column, &row).await?;
        worker.progress(1);
    }
    Ok(Vec::new())
}

async fn emit_row(worker: &mut Worker, column: &str, value: &str) -> Result<(), Error> {
    let values = Arc::new(StringArray::from(vec![value])) as ArrayRef;
    let batch = RecordBatch::try_from_iter([(column, values)]).map_err(|e| Error::new(e.to_string()))?;
    worker.emit_rows(&batch).await
}

/// One row with a range of the first source in its first argument. The others are strings: `random` or `stream`, the
/// offset, and the length, which only `random` uses. A stream skips to the offset, and returns how many bytes it skipped
/// and its next piece: `<skipped>:<piece>`.
pub struct ReadExternalRange;

impl Function for ReadExternalRange {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Schema::new(vec![Field::new("range", DataType::Utf8, false)]))
    }

    async fn run(metadata: &Metadata, run: &mut RunContext) -> Result<(), Error> {
        run.yield_work(
            TableWork::new(read_range)
                .produces_output()
                .constant_state(metadata.bytes()),
        )
        .await?;
        Ok(())
    }
}

async fn read_range(metadata: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let metadata = Metadata::parse(metadata.to_vec())?;
    let sources = metadata.external_sources(0)?;
    let source = sources.first().ok_or("there are no sources")?;
    let invalid = |_| Error::new("the offset and the length must not be negative");
    let offset = metadata.integer_argument(2)?.try_into().map_err(invalid)?;
    let length = metadata.integer_argument(3)?.try_into().map_err(invalid)?;
    let bytes = if metadata.string_argument(1)? == "random" {
        let reader = worker.open_external_source(source).await?;
        reader.read(offset, length).await?
    } else {
        let mut stream = worker.stream_external_source(source).await?;
        let skipped = stream.skip(offset).await?;
        let rest = stream.next().await?.unwrap_or_default();
        [format!("{skipped}:").as_bytes(), &rest].concat()
    };
    emit_row(worker, "range", &String::from_utf8_lossy(&bytes)).await?;
    Ok(Vec::new())
}

dbdcx::export! {
    table "read_external_sources" => ReadExternalSources,
    table "read_external_range" => ReadExternalRange,
}
