//! The interfaces `scalar-function` and `table-function` of `spec/current/functions/functions.wit`, for every [`Extension`].
//! Both have the same shape: a planner, and an executor that returns one task after the other. Dropping a resource cancels
//! its call.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::rc::Rc;

use super::model::Metadata;
use super::tasks::{Scheduler, Slot};
use super::{Extension, Registration};
use crate::bindings::dbdcx::functions::types::{Described, RunResult};
use crate::bindings::exports::dbdcx::functions::{scalar_function, table_function};
use crate::runtime::Error;
use crate::runtime::task::{Call, Progress};

/// The metadata of a call and the function that it names.
fn metadata<E: Extension, const SCALAR: bool>(bytes: Vec<u8>) -> Result<(&'static Registration, Metadata), Error> {
    let metadata = Metadata::parse(bytes)?;
    let name = metadata.name();
    let mut functions = E::functions().iter();
    let function = functions.find(|function| function.name == name && function.scalar == SCALAR);
    let function = function.ok_or_else(|| {
        let kind = if SCALAR { "scalar" } else { "table" };
        Error::new(format!("no {kind} function named {name:?}"))
    })?;
    Ok((function, metadata))
}

pub struct Planner<E, const SCALAR: bool> {
    /// Until `describe`
    metadata: RefCell<Vec<u8>>,
    call: Call<Vec<u8>>,
    extension: PhantomData<fn() -> E>,
}

impl<E: Extension, const SCALAR: bool> Planner<E, SCALAR> {
    fn create(metadata: Vec<u8>) -> Self {
        Self {
            metadata: RefCell::new(metadata),
            call: Call::default(),
            extension: PhantomData,
        }
    }

    fn start(&self) -> Described {
        described(self.call.start(|| {
            let (function, metadata) = metadata::<E, SCALAR>(self.metadata.take())?;
            Ok(Box::pin(async move {
                Ok((function.describe_call)(metadata).await?.encode())
            }))
        }))
    }

    fn resume(&self) -> Described {
        described(self.call.resume())
    }
}

fn described(progress: Progress<Vec<u8>>) -> Described {
    match progress {
        Progress::Done(description) => Described::Done(description),
        Progress::Waiting(waits) => Described::Waiting(waits),
        Progress::Failed(message) => Described::Failed(message),
    }
}

pub struct Executor<E, const SCALAR: bool> {
    /// Until `run`
    metadata: RefCell<Vec<u8>>,
    call: Call<()>,
    slot: Rc<Slot>,
    extension: PhantomData<fn() -> E>,
}

impl<E: Extension, const SCALAR: bool> Executor<E, SCALAR> {
    fn create(metadata: Vec<u8>) -> Self {
        Self {
            metadata: RefCell::new(metadata),
            call: Call::default(),
            slot: Rc::default(),
            extension: PhantomData,
        }
    }

    fn start(&self) -> RunResult {
        self.result(self.call.start(|| {
            let (function, metadata) = metadata::<E, SCALAR>(self.metadata.take())?;
            Ok((function.run)(metadata, Scheduler::new(self.slot.clone())))
        }))
    }

    /// `run` goes on, after it waited or because its task is finished.
    fn resume(&self) -> RunResult {
        self.slot.finish_task();
        self.result(self.call.resume())
    }

    fn result(&self, progress: Progress<()>) -> RunResult {
        match progress {
            Progress::Done(()) => RunResult::Done,
            // Also if `run` waits for something else at the same time: it looks for that when the task is finished
            Progress::Waiting(waits) => match self.slot.take_task() {
                Some(task) => RunResult::Task(task),
                None => RunResult::Waiting(waits),
            },
            Progress::Failed(message) => RunResult::Failed(message),
        }
    }
}

macro_rules! export_kind {
    ($interface:ident, $scalar:literal) => {
        impl<E: Extension> $interface::Guest for E {
            type Planner = Planner<E, $scalar>;
            type Executor = Executor<E, $scalar>;
        }

        impl<E: Extension> $interface::GuestPlanner for Planner<E, $scalar> {
            fn new(metadata: Vec<u8>) -> Self {
                Self::create(metadata)
            }

            fn describe(&self) -> Described {
                self.start()
            }

            fn describe_resume(&self) -> Described {
                self.resume()
            }
        }

        impl<E: Extension> $interface::GuestExecutor for Executor<E, $scalar> {
            fn new(metadata: Vec<u8>) -> Self {
                Self::create(metadata)
            }

            fn run(&self) -> RunResult {
                self.start()
            }

            fn run_resume(&self) -> RunResult {
                self.resume()
            }
        }
    };
}

export_kind!(scalar_function, true);
export_kind!(table_function, false);
