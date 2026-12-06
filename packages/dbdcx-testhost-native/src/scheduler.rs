//! The reference scheduler: instances on host threads, morsels as jobs, native I/O on tokio.
//!
//! Every instance runs on its own scoped thread and takes jobs from one queue. A job is one step: a new morsel, a
//! resumption or the end of a local. Suspended morsels are not jobs: they wait in the heap until their reason is
//! gone. Outputs are taken at once (`-1`), yields go to the back of the queue (`-3`), and HTTP waits are handed to
//! tokio, which queues the resumption when the request is ready (`-2`). So any instance may resume any morsel, and
//! more morsels can wait on I/O than there are instances.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use wasmtime::{Result, bail, ensure};

use crate::functions::{OP_FINISH_LOCAL, OP_WORK, Step, StepKind};
use crate::http::HttpHost;
use crate::{Instance, Report, ReservedThread, Status, Worker};
use dbdcx_testhost_core::Engine;

/// The owner and the attached instances of a worker.
pub struct Pool<'w> {
    worker: &'w Worker,
    pub owner: Instance,
    attached: Vec<(Instance, ReservedThread)>,
}

impl<'w> Pool<'w> {
    pub fn new(worker: &'w Worker, attached: usize) -> Result<Self> {
        let mut owner = worker.owner()?;
        let mut instances = Vec::new();
        for _ in 0..attached {
            let thread = worker.reserve(&mut owner, 256 * 1024)?;
            instances.push((worker.attach(&thread)?, thread));
        }
        Ok(Self {
            worker,
            owner,
            attached: instances,
        })
    }

    /// The owner first, then the attached instances.
    pub fn instances_mut(&mut self) -> Vec<&mut Instance> {
        std::iter::once(&mut self.owner)
            .chain(self.attached.iter_mut().map(|(instance, _)| instance))
            .collect()
    }

    /// Runs the exit path of every reserved thread and joins it.
    pub fn release(mut self) -> Result<()> {
        for (instance, thread) in std::mem::take(&mut self.attached) {
            self.worker.release(&mut self.owner, instance, thread)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct RunOptions {
    /// Locals per work step: the morsels in flight.
    pub locals: usize,
    /// Sets the yield flag of every instance at this interval.
    pub yield_interval: Option<Duration>,
}

/// What happened while running a call site.
#[derive(Clone, Debug, Default)]
pub struct Run {
    pub outputs: Vec<Vec<u8>>,
    pub reports: Vec<Report>,
    /// Steps that ended with each status
    pub http_waits: usize,
    pub yields: usize,
    /// Resumptions on another instance than the one the morsel suspended on
    pub migrations: usize,
}

#[derive(Clone, Copy, Debug)]
enum Job {
    Work {
        local: u32,
    },
    Resume {
        local: u32,
        operation: u32,
        continuation: u32,
        suspended_on: usize,
    },
    Finish {
        local: u32,
    },
}

struct State {
    jobs: VecDeque<Job>,
    /// Locals that have not been dropped
    active: usize,
    error: Option<String>,
    run: Run,
}

struct Queue {
    state: Mutex<State>,
    changed: Condvar,
}

impl Queue {
    fn push(&self, job: Job) {
        self.state.lock().unwrap().jobs.push_back(job);
        self.changed.notify_one();
    }

    /// The next job, or None when the step is over or failed.
    fn next(&self) -> Option<Job> {
        let mut state = self.state.lock().unwrap();
        loop {
            if state.error.is_some() || state.active == 0 {
                return None;
            }
            if let Some(job) = state.jobs.pop_front() {
                return Some(job);
            }
            state = self.changed.wait(state).unwrap();
        }
    }

    fn fail(&self, error: String) {
        self.state.lock().unwrap().error.get_or_insert(error);
        self.changed.notify_all();
    }
}

/// Runs a call site of work steps to completion and drops it.
pub fn run_call_site(
    pool: &mut Pool,
    metadata: &[u8],
    runtime: &tokio::runtime::Runtime,
    options: &RunOptions,
) -> Result<Run> {
    let shared = pool.owner.create_shared(metadata)?;
    let mut step = pool.owner.start(shared)?;
    let mut run = Run::default();
    loop {
        run_work_step(pool, shared, &step, metadata, runtime, options, &mut run)?;
        match pool.owner.finish_step(shared, step.id)? {
            Some(next) => step = next,
            None => break,
        }
    }
    pool.owner.drop_shared(shared)?;
    Ok(run)
}

fn run_work_step(
    pool: &mut Pool,
    shared: u32,
    step: &Step,
    metadata: &[u8],
    runtime: &tokio::runtime::Runtime,
    options: &RunOptions,
    run: &mut Run,
) -> Result<()> {
    ensure!(
        step.kind == StepKind::Work,
        "the reference scheduler runs work steps only, got {step:?}"
    );
    ensure!(options.locals > 0, "a work step needs a local");
    let mut jobs = VecDeque::new();
    for _ in 0..options.locals {
        jobs.push_back(Job::Work {
            local: pool.owner.create_local(shared, step.id, metadata)?,
        });
    }
    let queue = Arc::new(Queue {
        state: Mutex::new(State {
            active: jobs.len(),
            jobs,
            error: None,
            run: std::mem::take(run),
        }),
        changed: Condvar::new(),
    });
    let http = pool.worker.http().clone();
    let heap = pool.worker.heap().clone();
    let instances = pool.instances_mut();
    let flags: Vec<u32> = instances.iter().map(|instance| instance.yield_flag()).collect();
    let stop = AtomicBool::new(false);

    std::thread::scope(|scope| {
        if let Some(interval) = options.yield_interval {
            let (heap, flags, stop) = (&heap, &flags, &stop);
            scope.spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    std::thread::sleep(interval);
                    for flag in flags.iter().filter(|flag| **flag != 0) {
                        let _ = heap.write_u32(*flag, 1);
                    }
                }
            });
        }
        let threads: Vec<_> = instances
            .into_iter()
            .enumerate()
            .map(|(index, instance)| {
                let (queue, http) = (queue.clone(), http.clone());
                scope.spawn(move || {
                    if let Err(error) = instance_loop(index, instance, &queue, &http, runtime.handle()) {
                        queue.fail(format!("instance {index}: {error:#}"));
                    }
                })
            })
            .collect();
        for thread in threads {
            let _ = thread.join();
        }
        stop.store(true, Ordering::Relaxed);
    });

    let mut state = queue.state.lock().unwrap();
    *run = std::mem::take(&mut state.run);
    if let Some(error) = state.error.take() {
        bail!(error);
    }
    Ok(())
}

fn instance_loop(
    index: usize,
    instance: &mut Instance,
    queue: &Arc<Queue>,
    http: &Arc<HttpHost>,
    runtime: &tokio::runtime::Handle,
) -> Result<()> {
    while let Some(job) = queue.next() {
        let (local, operation, status) = match job {
            Job::Work { local } => (local, OP_WORK, instance.step_raw(OP_WORK, local, 0, 0)?),
            Job::Finish { local } => (local, OP_FINISH_LOCAL, instance.step_raw(OP_FINISH_LOCAL, local, 0, 0)?),
            Job::Resume {
                local,
                operation,
                continuation,
                suspended_on,
            } => {
                if suspended_on != index {
                    queue.state.lock().unwrap().run.migrations += 1;
                }
                (local, operation, instance.resume(continuation)?)
            }
        };
        match status {
            Status::Error(message) => bail!("local {local}: {message}"),
            Status::Done { report, .. } => {
                let done = report.as_ref().is_some_and(|report| report.done);
                if let Some(report) = report {
                    queue.state.lock().unwrap().run.reports.push(report);
                }
                if operation == OP_FINISH_LOCAL {
                    instance.drop_local(local)?;
                    queue.state.lock().unwrap().active -= 1;
                    queue.changed.notify_all();
                } else if done {
                    queue.push(Job::Finish { local });
                } else {
                    queue.push(Job::Work { local });
                }
            }
            Status::Output { continuation, output } => {
                queue.state.lock().unwrap().run.outputs.push(output);
                queue.push(Job::Resume {
                    local,
                    operation,
                    continuation,
                    suspended_on: index,
                });
            }
            Status::Yield { continuation } => {
                queue.state.lock().unwrap().run.yields += 1;
                queue.push(Job::Resume {
                    local,
                    operation,
                    continuation,
                    suspended_on: index,
                });
            }
            Status::Http { continuation, request } => {
                queue.state.lock().unwrap().run.http_waits += 1;
                let (ready, queue) = (http.ready(request), queue.clone());
                runtime.spawn(async move {
                    ready.await;
                    queue.push(Job::Resume {
                        local,
                        operation,
                        continuation,
                        suspended_on: index,
                    });
                });
            }
        }
    }
    Ok(())
}

/// The pool as an engine of the host core, for its coroutine scheduler: instance 0 is the owner.
impl Engine for Pool<'_> {
    fn heap(&self) -> &dyn dbdcx_testhost_core::Heap {
        self.worker.heap()
    }

    fn instances(&self) -> usize {
        1 + self.attached.len()
    }

    fn call_step(
        &mut self,
        instance: usize,
        operation: u32,
        handle: u32,
        input: u32,
        length: u32,
    ) -> dbdcx_testhost_core::Result<i32> {
        self.instance(instance)?
            .call_step(operation, handle, input, length)
            .map_err(dbdcx_testhost_core::Error::other)
    }

    fn result_record(&self, instance: usize) -> u32 {
        self.instance_ref(instance).map_or(0, |instance| instance.result)
    }

    fn alloc(&mut self, instance: usize, size: u32) -> dbdcx_testhost_core::Result<u32> {
        self.instance(instance)?
            .call::<u32, u32>("dbdcx_worker_alloc", size)
            .map_err(dbdcx_testhost_core::Error::other)
    }

    fn free(&mut self, instance: usize, pointer: u32) -> dbdcx_testhost_core::Result<()> {
        self.instance(instance)?
            .call::<u32, ()>("dbdcx_worker_free", pointer)
            .map_err(dbdcx_testhost_core::Error::other)
    }

    fn yield_flag(&self, instance: usize) -> u32 {
        self.instance_ref(instance).map_or(0, Instance::yield_flag)
    }
}

impl Pool<'_> {
    fn instance(&mut self, index: usize) -> dbdcx_testhost_core::Result<&mut Instance> {
        match index {
            0 => Ok(&mut self.owner),
            index => self
                .attached
                .get_mut(index - 1)
                .map(|(instance, _)| instance)
                .ok_or_else(|| dbdcx_testhost_core::Error::new(format!("no instance {index}"))),
        }
    }

    fn instance_ref(&self, index: usize) -> Option<&Instance> {
        match index {
            0 => Some(&self.owner),
            index => self.attached.get(index - 1).map(|(instance, _)| instance),
        }
    }
}
