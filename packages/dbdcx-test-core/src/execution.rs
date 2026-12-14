//! The host side of `dbdcx:runtime/tasks` and `dbdcx:functions/execution`, for one call at a time: what `run` and its
//! tasks asked for, until the scheduler does it.
//!
//! Everything that a host may have to wait for is pending until the scheduler did it between two calls. So an extension
//! that does not wait fails here, although the host could answer at once. A mistake of the extension is an error, which
//! traps and so fails the call.

use std::collections::{BTreeMap, VecDeque};

use crate::Value::{self, I32, I64};
use crate::canonical::{Lower, lift_list, lift_string};
use crate::functions::Input;
use crate::interfaces::functions::execution::BatchState;
use crate::interfaces::functions::types::Report;
use crate::interfaces::runtime::tasks::{SharedState, TaskState};
use crate::interfaces::runtime::types::Buffer;
use crate::{Error, Heap, Result};

/// Who calls: a task by its handle, or [`MAIN`].
pub type Caller = u32;

/// `run`, or `describe` while the call is planned.
pub const MAIN: Caller = 0;

/// A task that the host has to start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Spawned {
    pub task: Caller,
    pub body: u32,
    pub argument: Vec<u8>,
}

/// What the function may do.
#[derive(Clone, Debug, Default)]
pub enum Phase {
    /// It must neither read, emit nor spawn
    #[default]
    Planning,
    Running {
        /// A scalar function answers every batch with one column
        scalar: bool,
        parallelism: u32,
        /// How each input is read, and its batches
        inputs: Vec<(Input, Vec<Vec<u8>>)>,
    },
}

struct InputState {
    input: Input,
    batches: VecDeque<Vec<u8>>,
    /// Whether a reader got its end
    ended: bool,
    /// The last one that asked
    reader: Option<Caller>,
}

/// What somebody asked for: None until the host did it.
type Answer<T> = Option<T>;

#[derive(Default)]
struct CallerState {
    spawned_by: Option<Caller>,
    /// The tasks that it spawned, also indirectly, and that are not finished
    unfinished: usize,
    /// The inputs that it asked for; the answer is a batch or the end
    asked: BTreeMap<u32, Answer<Option<Buffer>>>,
    /// Whether a scalar function owes a column for its last batch
    owes: bool,
    /// The output that it offered, and whether the host took it
    offered: Option<(Buffer, bool)>,
    /// Whether the host took the report
    reported: Option<bool>,
}

#[derive(Default)]
struct TaskEntry {
    /// The result, once the task is finished
    result: Answer<Option<Vec<u8>>>,
    /// The result in the memory of the one who spawned it
    delivered: Answer<Option<Buffer>>,
}

/// Shared state on an instance that asked for it.
#[derive(Clone, Copy)]
enum Copied {
    Asked,
    There(Buffer),
    Taken,
}

/// The functions of `tasks` and `execution` for a call.
#[derive(Default)]
pub struct ExecutionTable {
    scalar: bool,
    running: bool,
    parallelism: u32,
    inputs: Vec<InputState>,
    callers: BTreeMap<Caller, CallerState>,
    /// The tasks whose handle the extension has not dropped
    handles: BTreeMap<u32, TaskEntry>,
    spawned: VecDeque<Spawned>,
    reports: Vec<Report>,
    last_task: Caller,
    /// By number
    shared: BTreeMap<u32, Vec<u8>>,
    /// By instance and number
    copied: BTreeMap<(usize, u32), Copied>,
    /// Never used again, also by the next call
    last_shared: u32,
}

fn mistake<T>(message: impl Into<String>) -> Result<T> {
    Err(Error::new(message))
}

/// Takes the answer if it is there. Err: nobody asked.
fn resume<T: Copy>(asked: &mut Option<(T, bool)>, name: &str) -> Result<bool> {
    match *asked {
        None => mistake(format!("{name} has nothing to resume")),
        Some((_, false)) => Ok(false),
        Some((_, true)) => {
            *asked = None;
            Ok(true)
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// For the scheduler

impl ExecutionTable {
    /// Begins a call, or planning one.
    pub fn begin(&mut self, phase: Phase) {
        *self = Self {
            last_shared: self.last_shared,
            ..Self::default()
        };
        if let Phase::Running {
            scalar,
            parallelism,
            inputs,
        } = phase
        {
            (self.running, self.scalar, self.parallelism) = (true, scalar, parallelism);
            let inputs = inputs.into_iter().map(|(input, batches)| InputState {
                input,
                batches: batches.into(),
                ended: false,
                reader: None,
            });
            self.inputs = inputs.collect();
        }
    }

    /// The tasks that were spawned since the last call.
    pub fn take_spawned(&mut self) -> Vec<Spawned> {
        self.spawned.drain(..).collect()
    }

    /// What was reported since the last call.
    pub fn take_reports(&mut self) -> Vec<Report> {
        std::mem::take(&mut self.reports)
    }

    /// Records the end of a task.
    pub fn finish(&mut self, task: Caller, result: Option<Vec<u8>>) {
        if let Some(entry) = self.handles.get_mut(&task) {
            entry.result = Some(result);
        }
        let mut ancestor = self.callers.get(&task).and_then(|state| state.spawned_by);
        while let Some(caller) = ancestor {
            let state = self.callers.entry(caller).or_default();
            state.unfinished -= 1;
            ancestor = state.spawned_by;
        }
    }

    /// Whether a task is finished; also if the extension dropped it meanwhile.
    pub fn is_finished(&self, task: Caller) -> bool {
        self.handles.get(&task).is_none_or(|entry| entry.result.is_some())
    }

    /// Whether everything is finished that the caller spawned.
    pub fn is_idle(&self, caller: Caller) -> bool {
        self.callers.get(&caller).is_none_or(|state| state.unfinished == 0)
    }

    /// The next batch of an input for a caller that asked for it, or the end; None if it has its answer already. The
    /// scheduler copies it into the memory of the caller and calls [`deliver_batch`](Self::deliver_batch).
    pub fn next_batch(&mut self, caller: Caller, input: u32) -> Option<Option<Vec<u8>>> {
        let asked = self.callers.get(&caller)?.asked.get(&input)?;
        if asked.is_some() {
            return None;
        }
        let state = self.inputs.get_mut(input as usize)?;
        let batch = state.batches.pop_front();
        state.ended |= batch.is_none();
        Some(batch)
    }

    pub fn deliver_batch(&mut self, caller: Caller, input: u32, batch: Option<Buffer>) {
        let state = self.callers.entry(caller).or_default();
        state.owes = self.scalar && batch.is_some();
        state.asked.insert(input, Some(batch));
    }

    /// The result of a finished task, if it has one that is not delivered yet.
    pub fn result(&mut self, task: Caller) -> Option<Option<Vec<u8>>> {
        let entry = self.handles.get_mut(&task)?;
        match entry.delivered {
            None => entry.result.clone(),
            Some(_) => None,
        }
    }

    pub fn deliver_result(&mut self, task: Caller, result: Option<Buffer>) {
        if let Some(entry) = self.handles.get_mut(&task) {
            entry.delivered = Some(result);
        }
    }

    /// The output that a caller offers. The scheduler copies it and calls [`take_output`](Self::take_output).
    pub fn offered(&self, caller: Caller) -> Option<Buffer> {
        let offered = self.callers.get(&caller)?.offered;
        offered.filter(|(_, taken)| !taken).map(|(buffer, _)| buffer)
    }

    pub fn take_output(&mut self, caller: Caller) {
        if let Some((_, taken)) = &mut self.callers.entry(caller).or_default().offered {
            *taken = true;
        }
    }

    pub fn take_report(&mut self, caller: Caller) {
        if let Some(taken) = &mut self.callers.entry(caller).or_default().reported {
            *taken = true;
        }
    }

    /// Shared state that an instance asked for and has not got yet. The scheduler copies it into its memory and calls
    /// [`deliver_shared`](Self::deliver_shared).
    pub fn shared(&self, instance: usize, state: u32) -> Option<Vec<u8>> {
        match self.copied.get(&(instance, state)) {
            Some(Copied::Asked) => self.shared.get(&state).cloned(),
            _ => None,
        }
    }

    pub fn deliver_shared(&mut self, instance: usize, state: u32, bytes: Buffer) {
        self.copied.insert((instance, state), Copied::There(bytes));
    }

    /// Checks what a call must have done at its end.
    pub fn end(&self) -> Result<()> {
        let left: usize = self.inputs.iter().map(|input| input.batches.len()).sum();
        if self.scalar && (left > 0 || self.callers.values().any(|state| state.owes)) {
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

    fn check_running(&self, name: &str) -> Result<()> {
        match self.running {
            true => Ok(()),
            false => mistake(format!("{name} is called while the call is planned")),
        }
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

    /// Calls a function of `tasks`; returns its result, or 0 if it has none or it is in the memory.
    pub fn call_tasks(
        &mut self,
        heap: &dyn Heap,
        (instance, caller): (usize, Caller),
        name: &str,
        arguments: &[Value],
    ) -> Result<u32> {
        self.check_running(name)?;
        match (name, arguments) {
            ("spawn", &[I32(body), I32(argument), I32(length)]) => {
                self.last_task += 1;
                let task = self.last_task;
                self.spawned.push_back(Spawned {
                    task,
                    body,
                    argument: heap.read(argument, length)?,
                });
                self.handles.insert(task, TaskEntry::default());
                self.state(task).spawned_by = Some(caller);
                let mut ancestor = Some(caller);
                while let Some(caller) = ancestor {
                    let state = self.state(caller);
                    state.unfinished += 1;
                    ancestor = state.spawned_by;
                }
                return Ok(task);
            }
            ("[method]pending-task.get", &[I32(task), I32(result)]) => {
                let Some(entry) = self.handles.get(&task) else {
                    return mistake(format!("there is no task {task}"));
                };
                let state = match entry.delivered {
                    None => TaskState::Pending,
                    Some(result) => TaskState::Finished(result),
                };
                if entry.delivered.is_some() {
                    // The result belongs to the extension now
                    self.handles.insert(task, TaskEntry::default());
                }
                state.lower(heap, result)?;
            }
            ("[resource-drop]pending-task", &[I32(task)]) => {
                self.handles.remove(&task);
            }
            ("share", &[I32(state), I32(length)]) => {
                self.last_shared += 1;
                self.shared.insert(self.last_shared, heap.read(state, length)?);
                return Ok(self.last_shared);
            }
            ("get-shared", &[I32(state), I32(result)]) => {
                if !self.shared.contains_key(&state) {
                    return mistake(format!("there is no shared state {state}"));
                }
                let copied = self.copied.entry((instance, state)).or_insert(Copied::Asked);
                let answer = match *copied {
                    Copied::Asked => SharedState::Pending,
                    Copied::There(bytes) => {
                        *copied = Copied::Taken;
                        SharedState::Ready(bytes)
                    }
                    Copied::Taken => SharedState::Taken,
                };
                answer.lower(heap, result)?;
            }
            ("finished", &[]) => return Ok(self.is_idle(caller).into()),
            ("parallelism", &[]) => return Ok(self.parallelism),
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
        self.check_running(name)?;
        match (name, arguments) {
            ("produce-batch", &[I32(input), I32(result)]) => {
                self.ask(caller, input)?;
                BatchState::Pending.lower(heap, result)?;
                Ok(0)
            }
            ("produce-batch-resume", &[I32(input), I32(result)]) => {
                let state = self.state(caller);
                let answer = match state.asked.get(&input) {
                    None => return mistake(format!("produce-batch of input {input} has nothing to resume")),
                    Some(None) => BatchState::Pending,
                    Some(Some(answer)) => {
                        let answer = answer.map_or(BatchState::End, BatchState::Ready);
                        state.asked.remove(&input);
                        answer
                    }
                };
                answer.lower(heap, result)?;
                Ok(0)
            }
            ("consume-batch", &[I32(offset), I32(length)]) => {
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
                Ok(0)
            }
            ("consume-batch-resume", &[]) => resume(&mut self.state(caller).offered, "consume-batch").map(u32::from),
            ("report-metrics", arguments) => {
                let report = lift_report(heap, arguments)?;
                let state = self.state(caller);
                if state.reported.is_some() {
                    return mistake("report-metrics is pending already");
                }
                state.reported = Some(false);
                self.reports.push(report);
                Ok(0)
            }
            ("report-metrics-resume", &[]) => {
                let mut reported = self.state(caller).reported.map(|taken| ((), taken));
                let taken = resume(&mut reported, "report-metrics")?;
                self.state(caller).reported = reported.map(|((), taken)| taken);
                Ok(taken.into())
            }
            _ => mistake(format!(
                "the host has no function {name} with the arguments {arguments:?}"
            )),
        }
    }

    fn ask(&mut self, caller: Caller, input: u32) -> Result<()> {
        let Some(state) = self.inputs.get(input as usize) else {
            return mistake(format!("the function has no input {input}"));
        };
        if !state.input.breaking {
            self.check_breaking("read a pipelined input")?;
        }
        if state.input.serial && state.reader.is_some_and(|reader| reader != caller) {
            return mistake(format!("input {input} is serial, but has several readers"));
        }
        if self.state(caller).owes {
            return mistake("a scalar function answers a batch before it asks for the next one");
        }
        if self.state(caller).asked.insert(input, None).is_some() {
            return mistake(format!("produce-batch of input {input} is pending already"));
        }
        self.inputs[input as usize].reader = Some(caller);
        Ok(())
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
            table.begin(Phase::Running {
                scalar,
                parallelism: 2,
                inputs,
            });
            let heap = Bytes(RefCell::new(vec![0; 64]));
            Self { table, heap }
        }

        fn tasks(&mut self, caller: Caller, name: &str, arguments: &[u32]) -> Result<u32> {
            let arguments: Vec<_> = arguments.iter().copied().map(I32).collect();
            self.table.call_tasks(&self.heap, (0, caller), name, &arguments)
        }

        fn execution(&mut self, caller: Caller, name: &str, arguments: &[u32]) -> Result<u32> {
            let arguments: Vec<_> = arguments.iter().copied().map(I32).collect();
            self.table.call_execution(&self.heap, caller, name, &arguments)
        }

        /// The case of the state in the memory.
        fn case(&self) -> u8 {
            self.heap.0.borrow()[RESULT as usize]
        }

        /// Reads an input to its end like a correct extension; returns the number of batches.
        fn read(&mut self, caller: Caller, input: u32) -> Result<usize> {
            let mut batches = 0;
            loop {
                self.execution(caller, "produce-batch", &[input, RESULT])?;
                let Some(batch) = self.table.next_batch(caller, input) else {
                    return mistake("not asked");
                };
                let buffer = batch.map(|_| Buffer { offset: 32, length: 1 });
                self.table.deliver_batch(caller, input, buffer);
                self.execution(caller, "produce-batch-resume", &[input, RESULT])?;
                match self.case() {
                    1 => batches += 1,
                    2 => return Ok(batches),
                    case => panic!("unexpected case {case}"),
                }
            }
        }
    }

    fn message<T: std::fmt::Debug>(result: Result<T>) -> String {
        result.unwrap_err().0
    }

    #[test]
    fn everything_is_pending_until_the_host_did_it() {
        let mut host = Host::new(false, &[(false, false, 1)]);
        host.execution(MAIN, "produce-batch", &[0, RESULT]).unwrap();
        assert_eq!(host.case(), 0);
        host.execution(MAIN, "produce-batch-resume", &[0, RESULT]).unwrap();
        assert_eq!(host.case(), 0, "resumed early");
        assert!(message(host.execution(MAIN, "produce-batch", &[0, RESULT])).contains("pending already"));

        assert_eq!(host.execution(MAIN, "consume-batch", &[40, 2]), Ok(0));
        assert_eq!(host.execution(MAIN, "consume-batch-resume", &[]), Ok(0));
        assert_eq!(host.table.offered(MAIN), Some(Buffer { offset: 40, length: 2 }));
        assert!(message(host.execution(MAIN, "consume-batch", &[40, 2])).contains("pending already"));
        host.table.take_output(MAIN);
        assert_eq!(host.table.offered(MAIN), None, "it is taken once");
        assert_eq!(host.execution(MAIN, "consume-batch-resume", &[]), Ok(1));
        assert!(message(host.execution(MAIN, "consume-batch-resume", &[])).contains("nothing to resume"));
    }

    #[test]
    fn an_instance_gets_shared_state_once() {
        let mut host = Host::new(false, &[]);
        host.heap.write(40, &[1, 2, 3]).unwrap();
        // Also a task can share
        let state = host.tasks(1, "share", &[40, 3]).unwrap();
        host.heap.write(40, &[0; 3]).unwrap();
        for _ in 0..2 {
            host.tasks(MAIN, "get-shared", &[state, RESULT]).unwrap();
            assert_eq!(host.case(), 0, "pending");
        }
        assert_eq!(host.table.shared(1, state), None, "another instance did not ask");
        assert_eq!(
            host.table.shared(0, state),
            Some(vec![1, 2, 3]),
            "as it was when it was shared"
        );
        host.table.deliver_shared(0, state, Buffer { offset: 32, length: 3 });
        assert_eq!(host.table.shared(0, state), None);
        host.tasks(MAIN, "get-shared", &[state, RESULT]).unwrap();
        assert_eq!(host.case(), 1, "ready");
        host.tasks(2, "get-shared", &[state, RESULT]).unwrap();
        assert_eq!(host.case(), 2, "taken");
        assert!(message(host.tasks(MAIN, "get-shared", &[state + 1, RESULT])).contains("no shared state"));

        host.table.begin(Phase::Running {
            scalar: false,
            parallelism: 1,
            inputs: vec![],
        });
        assert!(message(host.tasks(MAIN, "get-shared", &[state, RESULT])).contains("no shared state"));
        assert_ne!(
            host.tasks(MAIN, "share", &[40, 3]).unwrap(),
            state,
            "numbers are not used again"
        );
    }

    #[test]
    fn tasks_of_tasks_are_waited_for() {
        let mut host = Host::new(false, &[]);
        let child = host.tasks(MAIN, "spawn", &[5, 32, 2]).unwrap();
        let grandchild = host.tasks(child, "spawn", &[6, 32, 0]).unwrap();
        let spawned = host.table.take_spawned();
        assert_eq!(
            (spawned[0].body, spawned[0].argument.len(), spawned[1].task),
            (5, 2, grandchild)
        );
        host.table.finish(child, Some(vec![1]));
        assert!(host.table.is_finished(child) && !host.table.is_idle(MAIN) && !host.table.is_idle(child));
        host.tasks(MAIN, "[method]pending-task.get", &[child, RESULT]).unwrap();
        assert_eq!(host.case(), 0, "the result is not in the memory yet");
        assert_eq!(host.table.result(child), Some(Some(vec![1])));
        host.table.deliver_result(child, Some(Buffer { offset: 32, length: 1 }));
        assert_eq!(host.table.result(child), None);
        host.tasks(MAIN, "[method]pending-task.get", &[child, RESULT]).unwrap();
        assert_eq!(host.case(), 1);
        host.table.finish(grandchild, None);
        assert_eq!(host.tasks(MAIN, "finished", &[]), Ok(1));
    }

    #[test]
    fn breaking_inputs_come_first() {
        let mut host = Host::new(false, &[(false, false, 2), (true, false, 3)]);
        assert!(message(host.execution(MAIN, "produce-batch", &[0, RESULT])).contains("breaking input 1"));
        assert!(message(host.execution(MAIN, "consume-batch", &[40, 2])).contains("must not emit"));
        assert!(message(host.execution(MAIN, "produce-batch", &[2, RESULT])).contains("no input 2"));
        assert_eq!(host.read(MAIN, 1), Ok(3));
        assert_eq!(host.read(1, 0), Ok(2), "by a task");
        host.execution(MAIN, "consume-batch", &[40, 2]).unwrap();
    }

    #[test]
    fn a_serial_input_has_one_reader() {
        let mut host = Host::new(false, &[(true, true, 2)]);
        assert_eq!(host.read(1, 0), Ok(2));
        assert!(message(host.execution(2, "produce-batch", &[0, RESULT])).contains("is serial"));
    }

    #[test]
    fn a_scalar_function_answers_every_batch() {
        let mut host = Host::new(true, &[(false, false, 1)]);
        assert!(message(host.table.end().map(|()| 0)).contains("did not answer"));
        assert!(message(host.execution(1, "consume-batch", &[40, 2])).contains("one column per batch"));
        host.execution(1, "produce-batch", &[0, RESULT]).unwrap();
        host.table.next_batch(1, 0).unwrap();
        host.table.deliver_batch(1, 0, Some(Buffer { offset: 32, length: 1 }));
        host.execution(1, "produce-batch-resume", &[0, RESULT]).unwrap();
        assert!(message(host.execution(1, "produce-batch", &[0, RESULT])).contains("answers a batch"));
        assert!(host.table.end().is_err());
        host.execution(1, "consume-batch", &[40, 2]).unwrap();
        host.table.end().unwrap();
    }

    #[test]
    fn planning_neither_reads_nor_emits_nor_spawns() {
        let mut host = Host::new(false, &[]);
        host.table.begin(Phase::Planning);
        assert!(message(host.tasks(MAIN, "spawn", &[5, 32, 0])).contains("is planned"));
        assert!(message(host.execution(MAIN, "consume-batch", &[40, 2])).contains("is planned"));
    }
}
