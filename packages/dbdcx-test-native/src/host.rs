//! The functions that an extension imports, on the tables of the host core. A mistake of the extension is an error,
//! which traps and so fails the call.

use std::sync::atomic::Ordering;

use dbdcx_test_core::{HttpRequest, types};
use wasmtime::Result;
use wasmtime::component::Resource;

use crate::State;
use crate::bindings::dbdcx::functions::{execution, types as functions};
use crate::bindings::dbdcx::runtime::external_sources::{
    self, NextState, OpenState, PendingRead, PendingSkip, RandomReader, ReadState, SizeState, SkipState, SourceError,
    StreamReader,
};
use crate::bindings::dbdcx::runtime::http::{self, BodyState, Request, Response, ResponseState, StartError};
use crate::bindings::dbdcx::runtime::logging::{self, Level};
use crate::bindings::dbdcx::runtime::secrets::{self, Value};
use crate::bindings::dbdcx::runtime::{scheduler, tasks, types as runtime};
use crate::convert;

/// The errors of the host core as traps.
fn trap<T>(result: dbdcx_test_core::Result<T>) -> Result<T> {
    result.map_err(wasmtime::Error::msg)
}

impl runtime::Host for State {}

impl functions::Host for State {}

impl tasks::Host for State {
    fn produce_morsel(&mut self) -> Result<tasks::MorselState> {
        let caller = trap(self.imports.caller(self.index))?;
        Ok(match trap(trap(self.imports.execution())?.produce_morsel(caller))? {
            types::MorselState::Pending => tasks::MorselState::Pending,
            types::MorselState::Ready(morsel) => tasks::MorselState::Ready(morsel),
            types::MorselState::End => tasks::MorselState::End,
        })
    }

    fn take_result(&mut self) -> Result<Option<Vec<u8>>> {
        let caller = trap(self.imports.caller(self.index))?;
        trap(trap(self.imports.execution())?.take_result(caller))
    }
}

impl execution::Host for State {
    fn report_metrics(&mut self, report: functions::Report) -> Result<()> {
        trap(trap(self.imports.execution())?.report_metrics(convert::report(report)))
    }
}

impl scheduler::Host for State {
    fn should_yield(&mut self) -> Result<bool> {
        Ok(self.yield_flag.load(Ordering::Relaxed))
    }
}

impl logging::Host for State {
    fn log(&mut self, level: Level, topic: String, json: String) -> Result<()> {
        let level = match level {
            Level::Trace => types::LogLevel::Trace,
            Level::Info => types::LogLevel::Info,
            Level::Warning => types::LogLevel::Warning,
            Level::Error => types::LogLevel::Error,
        };
        trap(self.imports.log(self.index, level, topic, json))
    }
}

impl http::Host for State {
    fn start(&mut self, request: Request) -> Result<Result<u32, StartError>> {
        let request = HttpRequest {
            method: request.method,
            url: request.url,
            headers: request.headers,
            body: request.body.unwrap_or_default(),
            secret: request.secret,
        };
        let started = trap(self.imports.http())?.start(request);
        Ok(started.map_err(|error| match error {
            types::StartError::Failed => StartError::Failed,
            types::StartError::Denied => StartError::Denied,
            types::StartError::NoSecret => StartError::NoSecret,
        }))
    }

    fn get_response(&mut self, id: u32) -> Result<ResponseState> {
        Ok(match trap(self.imports.http())?.get_response(id) {
            types::ResponseState::Pending => ResponseState::Pending,
            types::ResponseState::Ready { status, headers } => ResponseState::Ready(Response { status, headers }),
            types::ResponseState::Failed => ResponseState::Failed,
        })
    }

    fn read_body(&mut self, id: u32) -> Result<BodyState> {
        Ok(match trap(self.imports.http())?.read_body(id) {
            types::BodyState::Pending => BodyState::Pending,
            types::BodyState::Read(bytes) => BodyState::Read(bytes),
            types::BodyState::End => BodyState::End,
            types::BodyState::Failed => BodyState::Failed,
        })
    }

    fn close(&mut self, id: u32) -> Result<()> {
        trap(self.imports.http())?.close(id);
        Ok(())
    }
}

impl secrets::Host for State {
    fn read(&mut self, binding: u32, field: String, url: Option<String>) -> Result<Value> {
        Ok(
            match trap(self.imports.secrets())?.read(binding, &field, url.as_deref()) {
                types::SecretValue::Read(value) => Value::Read(value),
                types::SecretValue::NoSecret => Value::NoSecret,
                types::SecretValue::NotReadable => Value::NotReadable,
                types::SecretValue::UnknownField => Value::UnknownField,
            },
        )
    }
}

fn source_error(error: types::SourceError) -> SourceError {
    match error {
        types::SourceError::NotFound => SourceError::NotFound,
        types::SourceError::OutOfRange => SourceError::OutOfRange,
        types::SourceError::Unavailable => SourceError::Unavailable,
        types::SourceError::Unsupported => SourceError::Unsupported,
        types::SourceError::Invalid => SourceError::Invalid,
        types::SourceError::Failed => SourceError::Failed,
    }
}

fn open_state(state: types::OpenState) -> OpenState {
    match state {
        types::OpenState::Pending => OpenState::Pending,
        types::OpenState::Open => OpenState::Open,
        types::OpenState::Failed(error) => OpenState::Failed(source_error(error)),
    }
}

// The resources of the host are the handles of its table

impl external_sources::Host for State {
    fn open_random_reader(&mut self, binding: u32, index: u32) -> Result<Resource<RandomReader>> {
        let handle = trap(self.imports.external_sources())?.open_random_reader(binding, index);
        Ok(Resource::new_own(handle))
    }

    fn open_stream_reader(&mut self, binding: u32, index: u32) -> Result<Resource<StreamReader>> {
        let handle = trap(self.imports.external_sources())?.open_stream_reader(binding, index);
        Ok(Resource::new_own(handle))
    }
}

impl external_sources::HostRandomReader for State {
    fn opened(&mut self, reader: Resource<RandomReader>) -> Result<OpenState> {
        Ok(open_state(trap(
            trap(self.imports.external_sources())?.opened(reader.rep()),
        )?))
    }

    fn size(&mut self, reader: Resource<RandomReader>) -> Result<SizeState> {
        Ok(match trap(trap(self.imports.external_sources())?.size(reader.rep()))? {
            types::SizeState::Pending => SizeState::Pending,
            types::SizeState::Known(size) => SizeState::Known(size),
            types::SizeState::Failed(error) => SizeState::Failed(source_error(error)),
        })
    }

    fn start_read(
        &mut self,
        reader: Resource<RandomReader>,
        offset: u64,
        length: u32,
    ) -> Result<Resource<PendingRead>> {
        let read = trap(trap(self.imports.external_sources())?.start_read(reader.rep(), offset, length))?;
        Ok(Resource::new_own(read))
    }

    fn drop(&mut self, reader: Resource<RandomReader>) -> Result<()> {
        trap(self.imports.external_sources())?.release(reader.rep());
        Ok(())
    }
}

impl external_sources::HostPendingRead for State {
    fn get(&mut self, read: Resource<PendingRead>) -> Result<ReadState> {
        Ok(
            match trap(trap(self.imports.external_sources())?.get_read(read.rep()))? {
                types::ReadState::Pending => ReadState::Pending,
                types::ReadState::Read(bytes) => ReadState::Read(bytes),
                types::ReadState::Failed(error) => ReadState::Failed(source_error(error)),
            },
        )
    }

    fn drop(&mut self, read: Resource<PendingRead>) -> Result<()> {
        trap(self.imports.external_sources())?.release(read.rep());
        Ok(())
    }
}

impl external_sources::HostStreamReader for State {
    fn opened(&mut self, stream: Resource<StreamReader>) -> Result<OpenState> {
        Ok(open_state(trap(
            trap(self.imports.external_sources())?.opened(stream.rep()),
        )?))
    }

    fn next(&mut self, stream: Resource<StreamReader>) -> Result<NextState> {
        Ok(match trap(trap(self.imports.external_sources())?.next(stream.rep()))? {
            types::NextState::Pending => NextState::Pending,
            types::NextState::Read(bytes) => NextState::Read(bytes),
            types::NextState::End => NextState::End,
            types::NextState::Failed(error) => NextState::Failed(source_error(error)),
        })
    }

    fn start_skip(&mut self, stream: Resource<StreamReader>, length: u64) -> Result<Resource<PendingSkip>> {
        let skip = trap(trap(self.imports.external_sources())?.start_skip(stream.rep(), length))?;
        Ok(Resource::new_own(skip))
    }

    fn drop(&mut self, stream: Resource<StreamReader>) -> Result<()> {
        trap(self.imports.external_sources())?.release(stream.rep());
        Ok(())
    }
}

impl external_sources::HostPendingSkip for State {
    fn get(&mut self, skip: Resource<PendingSkip>) -> Result<SkipState> {
        Ok(
            match trap(trap(self.imports.external_sources())?.get_skip(skip.rep()))? {
                types::SkipState::Pending => SkipState::Pending,
                types::SkipState::Skipped(length) => SkipState::Skipped(length),
                types::SkipState::Failed(error) => SkipState::Failed(source_error(error)),
            },
        )
    }

    fn drop(&mut self, skip: Resource<PendingSkip>) -> Result<()> {
        trap(self.imports.external_sources())?.release(skip.rep());
        Ok(())
    }
}
