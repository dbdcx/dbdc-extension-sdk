//! The host side of `dbdcx:runtime/tasks` and `dbdcx:functions/execution`, for one call at a time: the task that runs, its
//! work, and what the executor and the workers asked for, until the scheduler does it.
//!
//! Everything that a host may have to wait for is pending until the scheduler did it between two calls. So an extension
//! that does not wait fails here, although the host could answer at once. A mistake of the extension is an error, which
//! traps and so fails the call.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use crate::Value::{self, I32, I64};
use crate::canonical::{Lower, lift_list, lift_string};
use crate::functions::Input;
use crate::interfaces::functions::execution::{BatchState, CallState};
use crate::interfaces::functions::types::Report;
use crate::interfaces::runtime::tasks::MorselState;
use crate::interfaces::runtime::types::Buffer;
use crate::{Error, Heap, Result};

/// Who calls: a worker by its number, or [`MAIN`].
pub type Caller = u32;

/// The executor, or the planner while the call is planned.
pub const MAIN: Caller = 0;

/// What the workers of a task share, with copies of the bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Work {
    Once,
    Morsels(Vec<Vec<u8>>),
    Input(u32),
}

/// A task that the executor returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Task {
    pub body: u32,
    pub state: Vec<u8>,
    pub work: Work,
    /// 0 for any number
    pub max_workers: u32,
}

/// A worker that the host has to start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewWorker {
    pub worker: Caller,
    pub body: u32,
    pub state: Arc<[u8]>,
}

/// What the function may do.
#[derive(Clone, Debug, Default)]
pub enum Phase {
    /// There are no tasks
    #[default]
    Planning,
    Running {
        /// A scalar function answers every batch with one column
        scalar: bool,
        /// How each input is read, and its batches
        inputs: Vec<(Input, Vec<Vec<u8>>)>,
    },
}

struct InputState {
    input: Input,
    batches: VecDeque<Vec<u8>>,
    /// Whether a task reads it, or did
    read: bool,
    /// Whether a worker got its end
    ended: bool,
}

/// The work that is left of a task.
enum Left {
    Once,
    Morsels(VecDeque<Vec<u8>>),
    /// The batches are in the [`InputState`]
    Input(usize),
}

/// The task that runs.
struct RunningTask {
    body: u32,
    state: Arc<[u8]>,
    left: Left,
    /// The most workers at a time
    most: usize,
    started: usize,
    active: usize,
    results: Vec<Vec<u8>>,
}

/// What somebody asked for: None until the host did it.
type Answer<T> = Option<T>;

#[derive(Default)]
struct CallerState {
    /// The batch or the morsel that it asked for, or the end
    asked: Option<Answer<Option<Buffer>>>,
    /// How many of them it got
    got: usize,
    /// Whether it got the end
    ended: bool,
    /// Whether a scalar function owes a column for its last batch
    owes: bool,
    /// The output that it offered, and whether the host took it
    offered: Option<(Buffer, bool)>,
    /// Whether the host took the report
    reported: Option<bool>,
}

/// The functions of `tasks` and `execution` for a call.
#[derive(Default)]
pub struct ExecutionTable {
    scalar: bool,
    running: bool,
    inputs: Vec<InputState>,
    task: Option<RunningTask>,
    /// The results of the last task in the memory of the executor
    results: VecDeque<Buffer>,
    callers: BTreeMap<Caller, CallerState>,
    last_worker: Caller,
    reports: Vec<Report>,
}

fn mistake<T>(message: impl Into<String>) -> Result<T> {
    Err(Error::new(message))
}

/// Takes the answer if it is there. Err: nobody asked.
fn resume<T: Copy>(asked: &mut Option<(T, bool)>, name: &str) -> Result<CallState> {
    match *asked {
        None => mistake(format!("{name} has nothing to resume")),
        Some((_, false)) => Ok(CallState::Pending),
        Some((_, true)) => {
            *asked = None;
            Ok(CallState::Done)
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// For the scheduler

impl ExecutionTable {
    /// Begins a call, or planning one.
    pub fn begin(&mut self, phase: Phase) {
        *self = Self::default();
        if let Phase::Running { scalar, inputs } = phase {
            (self.running, self.scalar) = (true, scalar);
            let inputs = inputs.into_iter().map(|(input, batches)| InputState {
                input,
                batches: batches.into(),
                read: false,
                ended: false,
            });
            self.inputs = inputs.collect();
        }
    }

    /// Begins a task.
    pub fn schedule(&mut self, task: Task) -> Result<()> {
        let mut most = match task.max_workers {
            0 => usize::MAX,
            workers => workers as usize,
        };
        let left = match task.work {
            Work::Once => {
                most = 1;
                Left::Once
            }
            Work::Morsels(morsels) => Left::Morsels(morsels.into()),
            Work::Input(input) => {
                let index = input as usize;
                let Some(state) = self.inputs.get(index) else {
                    return mistake(format!("the function has no input {input}"));
                };
                if state.read {
                    return mistake(format!("a task read input {input} already"));
                }
                if !state.input.breaking {
                    self.check_breaking("read a pipelined input")?;
                }
                if self.inputs[index].input.serial {
                    most = 1;
                }
                self.inputs[index].read = true;
                Left::Input(index)
            }
        };
        self.results.clear();
        self.task = Some(RunningTask {
            body: task.body,
            state: task.state.into(),
            left,
            most,
            started: 0,
            active: 0,
            results: vec![],
        });
        Ok(())
    }

    /// Whether the task has work that nobody took.
    fn has_work(&self, task: &RunningTask) -> bool {
        match &task.left {
            Left::Once => task.started == 0,
            Left::Morsels(morsels) => !morsels.is_empty(),
            Left::Input(input) => self.inputs.get(*input).is_some_and(|input| !input.batches.is_empty()),
        }
    }

    /// Lets another worker join the task, if there is something to do for it. A task has at least one worker, also without
    /// work.
    pub fn join(&mut self) -> Option<NewWorker> {
        let task = self.task.as_ref()?;
        if task.active >= task.most || (task.started > 0 && !self.has_work(task)) {
            return None;
        }
        self.last_worker += 1;
        let (worker, task) = (self.last_worker, self.task.as_mut()?);
        (task.started, task.active) = (task.started + 1, task.active + 1);
        Some(NewWorker {
            worker,
            body: task.body,
            state: task.state.clone(),
        })
    }

    /// Records the end of a worker.
    pub fn leave(&mut self, worker: Caller, result: Option<Vec<u8>>) -> Result<()> {
        let state = self.callers.remove(&worker).unwrap_or_default();
        let Some(task) = &mut self.task else {
            return mistake("there is no task");
        };
        if !state.ended && !matches!(task.left, Left::Once) {
            return mistake("a worker is done before it got the end of its work");
        }
        if state.owes {
            return mistake("the scalar function did not answer every batch");
        }
        task.active -= 1;
        task.results.push(result.unwrap_or_default());
        Ok(())
    }

    /// The results of the workers once the task is finished, for the executor. The scheduler copies them into its memory,
    /// calls [`deliver_results`](Self::deliver_results), and then resumes the executor.
    pub fn finish_task(&mut self) -> Option<Vec<Vec<u8>>> {
        let finished = |task: &RunningTask| task.started > 0 && task.active == 0 && !self.has_work(task);
        self.task.as_ref().is_some_and(finished).then_some(())?;
        self.task.take().map(|task| task.results)
    }

    pub fn deliver_results(&mut self, results: Vec<Buffer>) {
        self.results = results.into();
    }

    /// What was reported since the last call.
    pub fn take_reports(&mut self) -> Vec<Report> {
        std::mem::take(&mut self.reports)
    }

    /// The next batch or morsel for a worker that asked for it, or the end; None if it has its answer already. With `most`,
    /// the worker has to leave after so many of them, although there may be more. The scheduler copies it into the memory
    /// of the worker and calls [`deliver_work`](Self::deliver_work).
    pub fn next_work(&mut self, worker: Caller, most: Option<usize>) -> Option<Option<Vec<u8>>> {
        let state = self.callers.get(&worker)?;
        if !matches!(state.asked, Some(None)) {
            return None;
        }
        if most.is_some_and(|most| state.got >= most) {
            return Some(None);
        }
        Some(match &mut self.task.as_mut()?.left {
            Left::Once => None,
            Left::Morsels(morsels) => morsels.pop_front(),
            Left::Input(input) => {
                let input = self.inputs.get_mut(*input)?;
                let batch = input.batches.pop_front();
                input.ended |= batch.is_none();
                batch
            }
        })
    }

    pub fn deliver_work(&mut self, worker: Caller, work: Option<Buffer>) {
        let scalar = self.scalar;
        let state = self.state(worker);
        state.owes = scalar && work.is_some();
        state.got += usize::from(work.is_some());
        state.asked = Some(Some(work));
    }

    /// The output that a worker offers. The scheduler copies it and calls [`take_output`](Self::take_output).
    pub fn offered(&self, worker: Caller) -> Option<Buffer> {
        let offered = self.callers.get(&worker)?.offered;
        offered.filter(|(_, taken)| !taken).map(|(buffer, _)| buffer)
    }

    pub fn take_output(&mut self, worker: Caller) {
        if let Some((_, taken)) = &mut self.state(worker).offered {
            *taken = true;
        }
    }

    pub fn take_report(&mut self, caller: Caller) {
        if let Some(taken) = &mut self.state(caller).reported {
            *taken = true;
        }
    }

    /// Checks what a call must have done at its end.
    pub fn end(&self) -> Result<()> {
        if self.scalar && self.inputs.iter().any(|input| !input.batches.is_empty()) {
            return mistake("the scalar function did not answer every batch");
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// For the extension

impl ExecutionTable {
    fn state(&mut self, caller: Caller) -> &mut CallerState {
        self.callers.entry(caller).or_default()
    }

    /// The breaking inputs come first: nothing else is read or emitted before their end.
    fn check_breaking(&self, what: &str) -> Result<()> {
        let open = self
            .inputs
            .iter()
            .position(|state| state.input.breaking && !state.ended);
        match open {
            None => Ok(()),
            Some(input) => mistake(format!(
                "the function must not {what} before the end of its breaking input {input}"
            )),
        }
    }

    /// Only workers get work and emit, and only of the kind that their task has.
    fn check_worker(&self, caller: Caller, name: &str) -> Result<()> {
        let fits = |task: &RunningTask| match name {
            "take-morsel" => matches!(task.left, Left::Morsels(_)),
            "produce-batch" => matches!(task.left, Left::Input(_)),
            _ => true,
        };
        match &self.task {
            Some(task) if caller != MAIN && fits(task) => Ok(()),
            Some(_) if caller != MAIN => mistake(format!("{name} does not fit the work of the task")),
            _ => mistake(format!("{name} is only for workers")),
        }
    }

    /// Takes the batch or the morsel that a worker asked for, or the end; None while it is pending.
    fn take_work(&mut self, worker: Caller) -> Option<Option<Buffer>> {
        let state = self.state(worker);
        let work = state.asked.flatten()?;
        state.asked = None;
        state.ended |= work.is_none();
        Some(work)
    }

    /// Calls a function of `tasks`; returns its result, or 0 if it is in the memory.
    pub fn call_tasks(&mut self, heap: &dyn Heap, caller: Caller, name: &str, arguments: &[Value]) -> Result<u32> {
        match (name, arguments) {
            ("take-morsel", &[I32(result)]) => {
                self.check_worker(caller, name)?;
                self.state(caller).asked.get_or_insert(None);
                let state = match self.take_work(caller) {
                    None => MorselState::Pending,
                    Some(morsel) => morsel.map_or(MorselState::End, MorselState::Ready),
                };
                state.lower(heap, result)?;
            }
            ("take-result", &[I32(result)]) => {
                if caller != MAIN {
                    return mistake("take-result is only for the executor");
                }
                self.results.pop_front().lower(heap, result)?;
            }
            _ => {
                return mistake(format!(
                    "the host has no function {name} with the arguments {arguments:?}"
                ));
            }
        }
        Ok(0)
    }

    /// The same for `execution`.
    pub fn call_execution(&mut self, heap: &dyn Heap, caller: Caller, name: &str, arguments: &[Value]) -> Result<u32> {
        match (name, arguments) {
            ("produce-batch", &[I32(result)]) => {
                self.check_worker(caller, name)?;
                let state = self.state(caller);
                if state.owes {
                    return mistake("a scalar function answers a batch before it asks for the next one");
                }
                if state.asked.replace(None).is_some() {
                    return mistake("produce-batch is pending already");
                }
                BatchState::Pending.lower(heap, result)?;
                Ok(0)
            }
            ("produce-batch-resume", &[I32(result)]) => {
                if self.state(caller).asked.is_none() {
                    return mistake("produce-batch has nothing to resume");
                }
                let state = match self.take_work(caller) {
                    None => BatchState::Pending,
                    Some(batch) => batch.map_or(BatchState::End, BatchState::Ready),
                };
                state.lower(heap, result)?;
                Ok(0)
            }
            ("consume-batch", &[I32(offset), I32(length)]) => {
                self.check_worker(caller, name)?;
                self.check_breaking("emit")?;
                let scalar = self.scalar;
                let state = self.state(caller);
                if state.offered.is_some() {
                    return mistake("consume-batch is pending already");
                }
                if scalar && !std::mem::replace(&mut state.owes, false) {
                    return mistake("a scalar function emits one column per batch");
                }
                state.offered = Some((Buffer { offset, length }, false));
                Ok(CallState::Pending as u32)
            }
            ("consume-batch-resume", &[]) => {
                resume(&mut self.state(caller).offered, "consume-batch").map(|state| state as u32)
            }
            ("report-metrics", arguments) => {
                if !self.running {
                    return mistake("report-metrics is called while the call is planned");
                }
                let report = lift_report(heap, arguments)?;
                let state = self.state(caller);
                if state.reported.is_some() {
                    return mistake("report-metrics is pending already");
                }
                state.reported = Some(false);
                self.reports.push(report);
                Ok(CallState::Pending as u32)
            }
            ("report-metrics-resume", &[]) => {
                let mut reported = self.state(caller).reported.map(|taken| ((), taken));
                let state = resume(&mut reported, "report-metrics")?;
                self.state(caller).reported = reported.map(|((), taken)| taken);
                Ok(state as u32)
            }
            _ => mistake(format!(
                "the host has no function {name} with the arguments {arguments:?}"
            )),
        }
    }
}

/// A `report` as core values: every field in order, options with their case first.
fn lift_report(heap: &dyn Heap, arguments: &[Value]) -> Result<Report> {
    let &[
        I64(progress),
        I32(has_estimate),
        I64(estimate),
        I32(metrics),
        I32(metrics_length),
        I32(has_status),
        I32(status),
        I32(status_length),
    ] = arguments
    else {
        return mistake(format!("report-metrics has the arguments {arguments:?}"));
    };
    Ok(Report {
        progress,
        estimated_total: (has_estimate != 0).then_some(estimate),
        metrics: lift_list(heap, metrics, metrics_length)?,
        status: match has_status {
            0 => None,
            _ => Some(lift_string(heap, status, status_length)?),
        },
    })
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    struct Bytes(RefCell<Vec<u8>>);

    impl Heap for Bytes {
        fn read(&self, offset: u32, length: u32) -> Result<Vec<u8>> {
            Ok(self.0.borrow()[offset as usize..][..length as usize].to_vec())
        }

        fn write(&self, offset: u32, bytes: &[u8]) -> Result<()> {
            self.0.borrow_mut()[offset as usize..][..bytes.len()].copy_from_slice(bytes);
            Ok(())
        }
    }

    /// Where the functions write their results.
    const RESULT: u32 = 8;
    const SOMEWHERE: Buffer = Buffer { offset: 32, length: 1 };

    struct Host {
        table: ExecutionTable,
        heap: Bytes,
    }

    impl Host {
        fn new(scalar: bool, inputs: &[(bool, bool, usize)]) -> Self {
            let inputs = inputs
                .iter()
                .map(|(breaking, serial, batches)| {
                    let (breaking, serial) = (*breaking, *serial);
                    (Input { breaking, serial }, vec![vec![7]; *batches])
                })
                .collect();
            let mut table = ExecutionTable::default();
            table.begin(Phase::Running { scalar, inputs });
            let heap = Bytes(RefCell::new(vec![0; 64]));
            Self { table, heap }
        }

        fn schedule(&mut self, work: Work, max_workers: u32) -> Result<()> {
            self.table.schedule(Task {
                body: 5,
                state: vec![1, 2],
                work,
                max_workers,
            })
        }

        fn join(&mut self) -> Caller {
            self.table.join().unwrap().worker
        }

        fn tasks(&mut self, caller: Caller, name: &str) -> Result<u32> {
            self.table.call_tasks(&self.heap, caller, name, &[I32(RESULT)])
        }

        fn execution(&mut self, caller: Caller, name: &str, arguments: &[u32]) -> Result<u32> {
            let arguments: Vec<_> = arguments.iter().copied().map(I32).collect();
            self.table.call_execution(&self.heap, caller, name, &arguments)
        }

        /// The case of the state in the memory.
        fn case(&self) -> u8 {
            self.heap.0.borrow()[RESULT as usize]
        }

        /// Asks for a batch or a morsel like a correct extension; returns whether there is one.
        fn work(&mut self, worker: Caller, morsels: bool, most: Option<usize>) -> Result<bool> {
            match morsels {
                true => self.tasks(worker, "take-morsel")?,
                false => self.execution(worker, "produce-batch", &[RESULT])?,
            };
            assert_eq!(self.case(), 0, "pending");
            let Some(work) = self.table.next_work(worker, most) else {
                return mistake("not asked");
            };
            self.table.deliver_work(worker, work.map(|_| SOMEWHERE));
            match morsels {
                true => self.tasks(worker, "take-morsel")?,
                false => self.execution(worker, "produce-batch-resume", &[RESULT])?,
            };
            Ok(self.case() == 1)
        }

        /// Reads the input of the task to its end; returns the number of batches.
        fn read(&mut self, worker: Caller) -> Result<usize> {
            let mut batches = 0;
            while self.work(worker, false, None)? {
                batches += 1;
            }
            Ok(batches)
        }
    }

    fn message<T: std::fmt::Debug>(result: Result<T>) -> String {
        result.unwrap_err().0
    }

    #[test]
    fn everything_is_pending_until_the_host_did_it() {
        let mut host = Host::new(false, &[(false, false, 1)]);
        host.schedule(Work::Input(0), 0).unwrap();
        let worker = host.join();
        host.execution(worker, "produce-batch", &[RESULT]).unwrap();
        assert_eq!(host.case(), 0);
        host.execution(worker, "produce-batch-resume", &[RESULT]).unwrap();
        assert_eq!(host.case(), 0, "resumed early");
        assert!(message(host.execution(worker, "produce-batch", &[RESULT])).contains("pending already"));

        assert_eq!(host.execution(worker, "consume-batch", &[40, 2]), Ok(0));
        assert_eq!(host.execution(worker, "consume-batch-resume", &[]), Ok(0));
        assert_eq!(host.table.offered(worker), Some(Buffer { offset: 40, length: 2 }));
        assert!(message(host.execution(worker, "consume-batch", &[40, 2])).contains("pending already"));
        host.table.take_output(worker);
        assert_eq!(host.table.offered(worker), None, "it is taken once");
        assert_eq!(host.execution(worker, "consume-batch-resume", &[]), Ok(1));
        assert!(message(host.execution(worker, "consume-batch-resume", &[])).contains("nothing to resume"));
    }

    #[test]
    fn workers_join_while_there_is_work() {
        let mut host = Host::new(false, &[]);
        assert_eq!(host.table.join(), None, "no task");
        host.schedule(Work::Morsels(vec![vec![1], vec![2], vec![3]]), 0)
            .unwrap();
        let first = host.table.join().unwrap();
        assert_eq!((first.body, &first.state[..]), (5, &[1, 2][..]));
        assert!(host.work(first.worker, true, None).unwrap());
        let second = host.join();
        assert!(host.work(second, true, None).unwrap());

        // The host wants a worker back, and another one goes on with the rest
        assert!(!host.work(first.worker, true, Some(1)).unwrap());
        host.table.leave(first.worker, Some(vec![1])).unwrap();
        let third = host.join();
        assert!(host.work(third, true, None).unwrap());
        assert_eq!(host.table.join(), None, "nothing is left for a fourth");
        assert!(!host.work(third, true, None).unwrap());
        host.table.leave(third, None).unwrap();
        assert_eq!(host.table.finish_task(), None, "the second one still works");
        assert!(!host.work(second, true, None).unwrap());
        host.table.leave(second, Some(vec![2])).unwrap();
        assert_eq!(host.table.finish_task(), Some(vec![vec![1], vec![], vec![2]]));

        host.table.deliver_results(vec![SOMEWHERE]);
        assert!(message(host.tasks(third, "take-result")).contains("only for the executor"));
        host.tasks(MAIN, "take-result").unwrap();
        assert_eq!(host.case(), 1);
        host.tasks(MAIN, "take-result").unwrap();
        assert_eq!(host.case(), 0, "there are no more");
    }

    #[test]
    fn the_task_limits_its_workers() {
        let morsels = || Work::Morsels(vec![vec![1], vec![2], vec![3]]);
        // (the work, the limit of the task, its workers)
        for (work, limit, workers) in [(morsels(), 2, 2), (Work::Once, 0, 1), (Work::Input(0), 0, 1)] {
            let mut host = Host::new(false, &[(true, true, 3)]);
            host.schedule(work, limit).unwrap();
            let joined = std::iter::from_fn(|| host.table.join()).count();
            assert_eq!(joined, workers);
        }
    }

    #[test]
    fn a_task_without_work_has_one_worker() {
        let mut host = Host::new(false, &[]);
        host.schedule(Work::Morsels(vec![]), 0).unwrap();
        assert_eq!(host.table.finish_task(), None);
        let worker = host.join();
        assert_eq!(host.table.join(), None);
        assert!(!host.work(worker, true, None).unwrap());
        host.table.leave(worker, None).unwrap();
        assert_eq!(host.table.finish_task(), Some(vec![vec![]]));
    }

    #[test]
    fn workers_do_what_their_task_is_for() {
        let mut host = Host::new(false, &[(false, false, 1)]);
        assert!(message(host.execution(MAIN, "consume-batch", &[40, 2])).contains("only for workers"));
        host.schedule(Work::Once, 0).unwrap();
        assert!(message(host.execution(MAIN, "consume-batch", &[40, 2])).contains("only for workers"));
        let worker = host.join();
        assert!(message(host.tasks(worker, "take-morsel")).contains("does not fit"));
        assert!(message(host.execution(worker, "produce-batch", &[RESULT])).contains("does not fit"));
        host.execution(worker, "consume-batch", &[40, 2]).unwrap();
        host.table.leave(worker, None).unwrap();

        host.schedule(Work::Morsels(vec![vec![1]]), 0).unwrap();
        let worker = host.join();
        assert!(host.work(worker, true, None).unwrap());
        let error = host.table.leave(worker, None);
        assert!(
            message(error).contains("before it got the end"),
            "others may have left already"
        );
    }

    #[test]
    fn breaking_inputs_come_first() {
        let mut host = Host::new(false, &[(false, false, 2), (true, false, 3)]);
        assert!(message(host.schedule(Work::Input(0), 0)).contains("breaking input 1"));
        assert!(message(host.schedule(Work::Input(2), 0)).contains("no input 2"));
        host.schedule(Work::Input(1), 0).unwrap();
        let worker = host.join();
        assert!(message(host.execution(worker, "consume-batch", &[40, 2])).contains("must not emit"));
        assert_eq!(host.read(worker), Ok(3));
        host.table.leave(worker, None).unwrap();
        host.table.finish_task().unwrap();
        assert!(message(host.schedule(Work::Input(1), 0)).contains("read input 1 already"));
        host.schedule(Work::Input(0), 0).unwrap();
        let worker = host.join();
        assert_eq!(host.read(worker), Ok(2));
        host.execution(worker, "consume-batch", &[40, 2]).unwrap();
    }

    #[test]
    fn a_scalar_function_answers_every_batch() {
        let mut host = Host::new(true, &[(false, false, 1)]);
        assert!(message(host.table.end()).contains("did not answer"));
        host.schedule(Work::Input(0), 0).unwrap();
        let worker = host.join();
        assert!(message(host.execution(worker, "consume-batch", &[40, 2])).contains("one column per batch"));
        assert!(host.work(worker, false, None).unwrap());
        assert!(message(host.execution(worker, "produce-batch", &[RESULT])).contains("answers a batch"));
        host.execution(worker, "consume-batch", &[40, 2]).unwrap();
        assert!(!host.work(worker, false, None).unwrap());
        host.table.leave(worker, None).unwrap();
        host.table.end().unwrap();
    }

    #[test]
    fn planning_neither_works_nor_reports() {
        let mut host = Host::new(false, &[]);
        host.table.begin(Phase::Planning);
        assert!(message(host.tasks(MAIN, "take-morsel")).contains("only for workers"));
        assert!(message(host.execution(MAIN, "consume-batch", &[40, 2])).contains("only for workers"));
        let report = [I64(0), I32(0), I64(0), I32(0), I32(0), I32(0), I32(0), I32(0)];
        let reported = host.table.call_execution(&host.heap, MAIN, "report-metrics", &report);
        assert!(message(reported).contains("is planned"));
    }
}
