//! The types of the bindings of wasmtime as those of the host core, and back.

use dbdcx_test_core::execution::{MorselGenerator, MorselSource, Work};
use dbdcx_test_core::{Error, Status, types};

use crate::bindings::dbdcx::functions::types as functions;
use crate::bindings::dbdcx::runtime::types::Wait;
use crate::bindings::exports::dbdcx::runtime::work_execution::{MorselGeneratorResult, WorkerResult};

pub(crate) fn wait(wait: Wait) -> types::Wait {
    match wait {
        Wait::Turn => types::Wait::Turn,
        Wait::Http(id) => types::Wait::Http(id),
        Wait::ExternalSource => types::Wait::ExternalSource,
        Wait::Morsel => types::Wait::Morsel,
    }
}

fn waits(waits: Vec<Wait>) -> Vec<types::Wait> {
    waits.into_iter().map(wait).collect()
}

pub(crate) fn report(report: functions::Report) -> types::Report {
    types::Report {
        progress: report.progress,
        estimated_total: report.estimated_total,
        metrics: (report.metrics.into_iter())
            .map(|metric| types::Metric {
                id: metric.id,
                value: metric.value,
            })
            .collect(),
        status: report.status,
    }
}

fn work(work: functions::Work) -> Work {
    Work {
        body: work.body,
        state: work.state,
        morsel_source: match work.morsel_source {
            functions::MorselSource::Once => MorselSource::Once,
            functions::MorselSource::Morsels(generator) => MorselSource::Morsels(MorselGenerator {
                body: generator.body,
                state: generator.state,
            }),
            functions::MorselSource::Input(input) => MorselSource::Input(input),
        },
        produces_output: work.produces_output,
        max_workers: work.max_workers,
    }
}

pub(crate) fn described(described: functions::Described) -> Result<Status, Error> {
    match described {
        functions::Described::Done(description) => Ok(Status::Done(Some(description))),
        functions::Described::Waiting(list) => Ok(Status::Waiting(waits(list))),
        functions::Described::Failed(message) => Err(Error(message)),
    }
}

pub(crate) fn run_result(result: functions::RunResult) -> Result<Status, Error> {
    match result {
        functions::RunResult::Work(scheduled) => Ok(Status::Scheduled(work(scheduled))),
        functions::RunResult::Done => Ok(Status::Done(None)),
        functions::RunResult::Waiting(list) => Ok(Status::Waiting(waits(list))),
        functions::RunResult::Failed(message) => Err(Error(message)),
    }
}

pub(crate) fn worker_result(result: WorkerResult) -> Result<Status, Error> {
    match result {
        WorkerResult::Output(output) => Ok(Status::Output(output)),
        WorkerResult::OutputNeedsMorsel(output) => Ok(Status::OutputNeedsMorsel(output)),
        WorkerResult::Done(result) => Ok(Status::Done(result)),
        WorkerResult::Waiting(list) => Ok(Status::Waiting(waits(list))),
        WorkerResult::Failed(message) => Err(Error(message)),
    }
}

pub(crate) fn generator_result(result: MorselGeneratorResult) -> Result<Status, Error> {
    match result {
        MorselGeneratorResult::Morsel(morsel) => Ok(Status::Morsel(morsel)),
        MorselGeneratorResult::Done => Ok(Status::Done(None)),
        MorselGeneratorResult::Waiting(list) => Ok(Status::Waiting(waits(list))),
        MorselGeneratorResult::Failed(message) => Err(Error(message)),
    }
}
