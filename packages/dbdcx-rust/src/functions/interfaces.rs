//! The interfaces `scalar-function` and `table-function` of `spec/functions/functions.wit`, for every [`Extension`].
//! Both have the same shape: a planner, and an executor that returns one task after the other. Dropping a resource cancels
//! its call.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::rc::Rc;

use super::model::Metadata;
use super::tasks::{Scheduler, Slot};
use super::{Extension, Registration};
use crate::bindings::dbdcx::functions::types::{Described, NextResult};
use crate::bindings::dbdcx::runtime::types::Buffer;
use crate::bindings::exports::dbdcx::functions::{scalar_function, table_function};
use crate::runtime::Error;
use crate::runtime::memory::{self, Document};
use crate::runtime::task::{Call, Progress};

/// The metadata of a call and the function that it names. The metadata are copied: nothing keeps the buffer.
fn metadata<E: Extension, const SCALAR: bool>(buffer: Buffer) -> Result<(&'static Registration, Metadata), Error> {
    let bytes = memory::read(buffer.offset, buffer.length as usize)
        .ok_or_else(|| Error::new("the metadata are not in an allocation of the heap"))?;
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
    metadata: Buffer,
    call: Call<Document>,
    /// Until the planner is dropped
    description: RefCell<Option<Document>>,
    extension: PhantomData<fn() -> E>,
}

impl<E: Extension, const SCALAR: bool> Planner<E, SCALAR> {
    fn create(metadata: Buffer) -> Self {
        Self {
            metadata,
            call: Call::default(),
            description: RefCell::new(None),
            extension: PhantomData,
        }
    }

    fn start(&self) -> Described {
        self.described(self.call.start(|| {
            let (function, metadata) = metadata::<E, SCALAR>(self.metadata)?;
            Ok(Box::pin(async move {
                let description = (function.describe_call)(metadata).await?;
                Document::new(&description.encode()).ok_or_else(|| Error::new("no memory for the description"))
            }))
        }))
    }

    fn resume(&self) -> Described {
        self.described(self.call.resume())
    }

    fn described(&self, progress: Progress<Document>) -> Described {
        match progress {
            Progress::Done(document) => {
                let buffer = document.buffer();
                self.description.replace(Some(document));
                Described::Done(buffer)
            }
            Progress::Waiting(waits) => Described::Waiting(waits),
            Progress::Failed(message) => Described::Failed(message),
        }
    }
}

pub struct Executor<E, const SCALAR: bool> {
    metadata: Buffer,
    call: Call<()>,
    slot: Rc<Slot>,
    extension: PhantomData<fn() -> E>,
}

impl<E: Extension, const SCALAR: bool> Executor<E, SCALAR> {
    fn create(metadata: Buffer) -> Self {
        Self {
            metadata,
            call: Call::default(),
            slot: Rc::default(),
            extension: PhantomData,
        }
    }

    /// `run` begins, or goes on because its task is finished.
    fn start(&self) -> NextResult {
        self.result(match self.slot.finish_task() {
            Ok(true) => self.call.resume(),
            Ok(false) => self.call.start(|| {
                let (function, metadata) = metadata::<E, SCALAR>(self.metadata)?;
                Ok((function.run)(metadata, Scheduler::new(self.slot.clone())))
            }),
            Err(Error(message)) => Progress::Failed(message),
        })
    }

    fn resume(&self) -> NextResult {
        match self.slot.is_running() {
            true => NextResult::Failed("a task runs, so there is no call to resume".into()),
            false => self.result(self.call.resume()),
        }
    }

    fn result(&self, progress: Progress<()>) -> NextResult {
        match progress {
            Progress::Done(()) => NextResult::Done,
            // Also if `run` waits for something else at the same time: it looks for that when the task is finished
            Progress::Waiting(waits) => match self.slot.take_task() {
                Some(task) => NextResult::Task(task),
                None => NextResult::Waiting(waits),
            },
            Progress::Failed(message) => NextResult::Failed(message),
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
            fn new(metadata: Buffer) -> Self {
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
            fn new(metadata: Buffer) -> Self {
                Self::create(metadata)
            }

            fn next(&self) -> NextResult {
                self.start()
            }

            fn next_resume(&self) -> NextResult {
                self.resume()
            }
        }
    };
}

export_kind!(scalar_function, true);
export_kind!(table_function, false);
