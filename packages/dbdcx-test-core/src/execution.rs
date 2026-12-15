//! The host side of `dbdcx:runtime/tasks` and `dbdcx:functions/execution`, for one call at a time: the task that runs, its
//! work, and what the executor, the workers and the morsel generator returned, until the scheduler does it.
//!
//! Everything that a host may have to wait for is pending until the scheduler did it between two calls. So an extension
//! that does not wait fails here, although the host could answer at once. A mistake of the extension is an error, which
//! traps and so fails the call.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use crate::Value::{self, I32, I64};
use crate::canonical::{Lower, lift_list, lift_string};
use crate::functions::Input;
use crate::interfaces::functions::execution::CallState;
use crate::interfaces::functions::types::Report;
use crate::interfaces::runtime::types::{Buffer, Wait};
use crate::{Error, Heap, Result};

/// Who calls: a worker or the morsel generator by its number, or [`MAIN`].
pub type Caller = u32;

/// The executor, or the planner while the call is planned.
pub const MAIN: Caller = 0;

/// The code and the state of a morsel generator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MorselGenerator {
    pub body: u32,
    pub state: Vec<u8>,
}

/// What the workers of a task share, with copies of the bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Work {
    Once,
    Morsels(MorselGenerator),
    Input(u32),
}

/// A task that the executor returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Task {
    pub body: u32,
    pub state: Vec<u8>,
    pub work: Work,
    /// Whether the workers produce output
    pub produces_output: bool,
    /// 0 for any number
    pub max_workers: u32,
}

/// A worker or a morsel generator that the host has to start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewWorker {
    pub caller: Caller,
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

/// The morsels of a task, from its generator.
struct Generated {
    /// The generator until it is started, then its number
    generator: Result<Caller, MorselGenerator>,
    morsels: VecDeque<Vec<u8>>,
    /// Whether the generator is done
    ended: bool,
}

/// The work that is left of a task.
enum Left {
    Once,
    Morsels(Generated),
    /// The batches are in the [`InputState`]
    Input(usize),
}

/// The task that runs.
struct RunningTask {
    body: u32,
    state: Arc<[u8]>,
    left: Left,
    output: bool,
    /// The most workers at a time
    most: usize,
    started: usize,
    active: usize,
    results: Vec<Vec<u8>>,
}

#[derive(Default)]
struct CallerState {
    /// Whether it waits for a morsel
    waits: bool,
    /// How many morsels it got
    got: usize,
    /// Whether it got the end
    ended: bool,
    /// Whether a scalar function owes a column for its last batch
    owes: bool,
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
    last_caller: Caller,
    reports: Vec<Report>,
}

fn mistake<T>(message: impl Into<String>) -> Result<T> {
    Err(Error::new(message))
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
            Work::Morsels(generator) => Left::Morsels(Generated {
                generator: Err(generator),
                morsels: VecDeque::new(),
                ended: false,
            }),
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
                Left::Input(index)
            }
        };
        if task.produces_output {
            self.check_breaking("produce output")?;
        }
        if let Left::Input(index) = left {
            self.inputs[index].read = true;
        }
        self.results.clear();
        self.task = Some(RunningTask {
            body: task.body,
            state: task.state.into(),
            left,
            output: task.produces_output,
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
            Left::Morsels(generated) => !generated.ended || !generated.morsels.is_empty(),
            Left::Input(input) => self.inputs.get(*input).is_some_and(|input| !input.batches.is_empty()),
        }
    }

    fn next_caller(&mut self) -> Caller {
        self.last_caller += 1;
        self.last_caller
    }

    /// How many workers wait for a morsel.
    fn waiting(&self) -> usize {
        self.callers.values().filter(|state| state.waits).count()
    }

    /// Whether another worker would have something to do: work that nobody took and no worker waits for.
    fn wants_worker(&self, task: &RunningTask) -> bool {
        match &task.left {
            Left::Morsels(generated) => {
                generated.morsels.len() > self.waiting() || (!generated.ended && self.waiting() == 0)
            }
            _ => self.has_work(task),
        }
    }

    /// Lets another worker join the task, if there is something to do for it. A task has at least one worker, also without
    /// work.
    pub fn join(&mut self) -> Option<NewWorker> {
        let task = self.task.as_ref()?;
        if task.active >= task.most || (task.started > 0 && !self.wants_worker(task)) {
            return None;
        }
        let caller = self.next_caller();
        let task = self.task.as_mut()?;
        (task.started, task.active) = (task.started + 1, task.active + 1);
        Some(NewWorker {
            caller,
            body: task.body,
            state: task.state.clone(),
        })
    }

    /// The morsel generator of the task, once.
    pub fn start_generator(&mut self) -> Option<NewWorker> {
        let caller = self.last_caller + 1;
        let Some(RunningTask {
            left: Left::Morsels(generated),
            ..
        }) = &mut self.task
        else {
            return None;
        };
        let MorselGenerator { body, state } = generated.generator.as_ref().err()?.clone();
        generated.generator = Ok(caller);
        self.last_caller = caller;
        Some(NewWorker {
            caller,
            body,
            state: state.into(),
        })
    }

    /// Whether this is the morsel generator of the task.
    pub fn is_generator(&self, caller: Caller) -> bool {
        matches!(&self.task, Some(RunningTask { left: Left::Morsels(generated), .. }) if generated.generator == Ok(caller))
    }

    fn generated_by(&mut self, caller: Caller) -> Option<&mut Generated> {
        match &mut self.task.as_mut()?.left {
            Left::Morsels(generated) if generated.generator == Ok(caller) => Some(generated),
            _ => None,
        }
    }

    /// Whether the generator should produce another morsel: workers wait for more than there are, or there are fewer
    /// than `ahead` besides.
    pub fn wants_morsel(&self, ahead: usize) -> bool {
        let Some(RunningTask {
            left: Left::Morsels(generated),
            ..
        }) = &self.task
        else {
            return false;
        };
        !generated.ended && generated.morsels.len() < self.waiting() + ahead
    }

    /// Records a morsel of the generator.
    pub fn generated(&mut self, caller: Caller, morsel: Vec<u8>) -> Result<()> {
        match self.generated_by(caller) {
            Some(generated) => generated.morsels.push_back(morsel),
            None => return mistake("only the morsel generator of the task generates morsels"),
        }
        Ok(())
    }

    /// Records the end of a worker or of the generator.
    pub fn leave(&mut self, caller: Caller, result: Option<Vec<u8>>) -> Result<()> {
        if let Some(generated) = self.generated_by(caller) {
            generated.ended = true;
            return Ok(());
        }
        let state = self.callers.remove(&caller).unwrap_or_default();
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

    /// Checks what a call returned besides its end: its output, and what it waits for.
    pub fn returned(&mut self, caller: Caller, waits: &[Wait], output: Option<&[u8]>) -> Result<()> {
        let worker = caller != MAIN && self.task.is_some() && !self.is_generator(caller);
        if output.is_some() {
            match &self.task {
                Some(task) if worker && task.output => {}
                _ => return mistake("only the workers of a task that produces output give it"),
            }
            let scalar = self.scalar;
            let state = self.state(caller);
            if scalar && !std::mem::replace(&mut state.owes, false) {
                return mistake("a scalar function gives one column per batch");
            }
        }
        if waits.contains(&Wait::Morsel) {
            if !worker {
                return mistake("only workers wait for morsels");
            }
            if matches!(self.task.as_ref().map(|task| &task.left), Some(Left::Once)) {
                return mistake("a worker waits for a morsel, but its task has none");
            }
            let state = self.state(caller);
            if state.ended {
                return mistake("a worker waits for a morsel after it got the end");
            }
            if state.owes {
                return mistake("a scalar function answers a batch before it waits for the next one");
            }
            state.waits = true;
        }
        Ok(())
    }

    /// Whether a worker waits for a morsel and the host can give it one, or the end. With `most`, the worker has to leave
    /// after so many of them, although there may be more.
    pub fn has_morsel(&self, worker: Caller, most: Option<usize>) -> bool {
        let Some(state) = self.callers.get(&worker).filter(|state| state.waits) else {
            return false;
        };
        most.is_some_and(|most| state.got >= most)
            || match self.task.as_ref().map(|task| &task.left) {
                Some(Left::Morsels(generated)) => generated.ended || !generated.morsels.is_empty(),
                Some(Left::Input(_)) => true,
                _ => false,
            }
    }

    /// Takes the next morsel for a worker that waits for one, or the end; None if there is none yet. The scheduler copies
    /// it into the memory of the worker and gives it with `consume`.
    pub fn next_morsel(&mut self, worker: Caller, most: Option<usize>) -> Option<Option<Vec<u8>>> {
        if !self.has_morsel(worker, most) {
            return None;
        }
        let state = self.callers.get(&worker)?;
        let morsel = match &mut self.task.as_mut()?.left {
            _ if most.is_some_and(|most| state.got >= most) => None,
            Left::Once => return None,
            Left::Morsels(generated) => generated.morsels.pop_front(),
            Left::Input(input) => {
                let input = self.inputs.get_mut(*input)?;
                let batch = input.batches.pop_front();
                input.ended |= batch.is_none();
                batch
            }
        };
        let scalar = self.scalar;
        let state = self.state(worker);
        state.waits = false;
        state.owes = scalar && morsel.is_some();
        state.got += usize::from(morsel.is_some());
        state.ended |= morsel.is_none();
        Some(morsel)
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

    /// The breaking inputs come first: nothing else is read or given before their end.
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

    /// Calls a function of `tasks`; returns its result, or 0 if it is in the memory.
    pub fn call_tasks(&mut self, heap: &dyn Heap, caller: Caller, name: &str, arguments: &[Value]) -> Result<u32> {
        match (name, arguments) {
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
            ("report-metrics-resume", &[]) => match self.state(caller).reported {
                None => mistake("report-metrics has nothing to resume"),
                Some(false) => Ok(CallState::Pending as u32),
                Some(true) => {
                    self.state(caller).reported = None;
                    Ok(CallState::Done as u32)
                }
            },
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

    fn generated() -> Work {
        Work::Morsels(MorselGenerator {
            body: 6,
            state: vec![3],
        })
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

        fn schedule(&mut self, work: Work, output: bool, max_workers: u32) -> Result<()> {
            self.table.schedule(Task {
                body: 5,
                state: vec![1, 2],
                work,
                produces_output: output,
                max_workers,
            })
        }

        fn join(&mut self) -> Caller {
            self.table.join().unwrap().caller
        }

        /// Starts the generator and lets it produce these morsels.
        fn generate(&mut self, morsels: &[u8]) -> Caller {
            let generator = self.table.start_generator().unwrap();
            assert_eq!((generator.body, &generator.state[..]), (6, &[3][..]));
            for morsel in morsels {
                self.table.generated(generator.caller, vec![*morsel]).unwrap();
            }
            generator.caller
        }

        /// Waits for a morsel like a correct extension and gets it; returns whether it is one, or None while there is
        /// none.
        fn take(&mut self, worker: Caller, most: Option<usize>) -> Result<Option<bool>> {
            self.table.returned(worker, &[Wait::Morsel], None)?;
            Ok(self.table.next_morsel(worker, most).map(|morsel| morsel.is_some()))
        }

        /// Reads the input of the task to its end; returns the number of batches.
        fn read(&mut self, worker: Caller) -> Result<usize> {
            let mut batches = 0;
            while self.take(worker, None)? == Some(true) {
                batches += 1;
            }
            Ok(batches)
        }

        fn output(&mut self, worker: Caller) -> Result<()> {
            self.table.returned(worker, &[], Some(&[9]))
        }
    }

    fn message<T: std::fmt::Debug>(result: Result<T>) -> String {
        result.unwrap_err().0
    }

    #[test]
    fn workers_get_what_the_generator_produced() {
        let mut host = Host::new(false, &[]);
        assert_eq!(host.table.join(), None, "no task");
        host.schedule(generated(), false, 0).unwrap();
        let generator = host.generate(&[]);
        assert_eq!(host.table.start_generator(), None, "it is started once");
        let first = host.table.join().unwrap();
        assert_eq!((first.body, &first.state[..]), (5, &[1, 2][..]));
        assert!(!host.table.wants_morsel(0), "nobody waits");
        assert_eq!(host.take(first.caller, None), Ok(None));
        assert!(host.table.wants_morsel(0));
        assert_eq!(host.table.join(), None, "a worker waits for the next morsel already");
        host.table.generated(generator, vec![1]).unwrap();
        assert!(!host.table.wants_morsel(0), "it has one for the worker");
        assert_eq!(host.table.next_morsel(first.caller, None), Some(Some(vec![1])));

        // The host wants a worker back, and another one goes on with the rest
        let second = host.join();
        host.table.generated(generator, vec![2]).unwrap();
        assert_eq!(host.take(first.caller, Some(1)), Ok(Some(false)));
        host.table.leave(first.caller, Some(vec![1])).unwrap();
        assert_eq!(host.take(second, None), Ok(Some(true)));
        assert_eq!(host.take(second, None), Ok(None), "the generator is not done");
        host.table.leave(generator, None).unwrap();
        assert!(!host.table.wants_morsel(0));
        assert_eq!(host.table.next_morsel(second, None), Some(None));
        assert_eq!(host.table.join(), None, "nothing is left for a third");
        host.table.leave(second, Some(vec![2])).unwrap();
        assert_eq!(host.table.finish_task(), Some(vec![vec![1], vec![2]]));

        host.table.deliver_results(vec![SOMEWHERE]);
        let take = |host: &mut Host, caller| host.table.call_tasks(&host.heap, caller, "take-result", &[I32(RESULT)]);
        assert!(message(take(&mut host, second)).contains("only for the executor"));
        take(&mut host, MAIN).unwrap();
        assert_eq!(host.heap.0.borrow()[RESULT as usize], 1);
        take(&mut host, MAIN).unwrap();
        assert_eq!(host.heap.0.borrow()[RESULT as usize], 0, "there are no more");
    }

    #[test]
    fn the_task_limits_its_workers() {
        // (the work, the limit of the task, its workers)
        for (work, limit, workers) in [(generated(), 2, 2), (Work::Once, 0, 1), (Work::Input(0), 0, 1)] {
            let mut host = Host::new(false, &[(true, true, 3)]);
            host.schedule(work, false, limit).unwrap();
            let joined = std::iter::from_fn(|| host.table.join()).count();
            assert_eq!(joined, workers);
        }
    }

    #[test]
    fn a_task_without_work_has_one_worker() {
        let mut host = Host::new(false, &[]);
        host.schedule(generated(), false, 0).unwrap();
        let generator = host.generate(&[]);
        host.table.leave(generator, None).unwrap();
        assert_eq!(host.table.finish_task(), None);
        let worker = host.join();
        assert_eq!(host.table.join(), None);
        assert_eq!(host.take(worker, None), Ok(Some(false)));
        host.table.leave(worker, None).unwrap();
        assert_eq!(host.table.finish_task(), Some(vec![vec![]]));
    }

    #[test]
    fn workers_do_what_their_task_is_for() {
        let mut host = Host::new(false, &[(false, false, 1)]);
        assert!(message(host.output(MAIN)).contains("produces output"));
        host.schedule(Work::Once, false, 0).unwrap();
        let worker = host.join();
        assert!(message(host.output(worker)).contains("produces output"));
        assert!(message(host.take(worker, None)).contains("has none"));
        host.table.leave(worker, None).unwrap();

        host.schedule(generated(), true, 0).unwrap();
        let generator = host.generate(&[1]);
        assert!(message(host.output(generator)).contains("produces output"));
        assert!(message(host.take(generator, None)).contains("only workers"));
        let worker = host.join();
        host.output(worker).unwrap();
        assert_eq!(host.take(worker, None), Ok(Some(true)));
        let error = host.table.leave(worker, None);
        assert!(
            message(error).contains("before it got the end"),
            "others may have left already"
        );
    }

    #[test]
    fn breaking_inputs_come_first() {
        let mut host = Host::new(false, &[(false, false, 2), (true, false, 3)]);
        assert!(message(host.schedule(Work::Input(0), false, 0)).contains("breaking input 1"));
        assert!(message(host.schedule(Work::Input(1), true, 0)).contains("must not produce output"));
        assert!(message(host.schedule(Work::Input(2), false, 0)).contains("no input 2"));
        host.schedule(Work::Input(1), false, 0).unwrap();
        let worker = host.join();
        assert_eq!(host.read(worker), Ok(3));
        assert!(message(host.take(worker, None)).contains("after it got the end"));
        host.table.leave(worker, None).unwrap();
        host.table.finish_task().unwrap();
        assert!(message(host.schedule(Work::Input(1), false, 0)).contains("read input 1 already"));
        host.schedule(Work::Input(0), true, 0).unwrap();
        let worker = host.join();
        assert_eq!(host.read(worker), Ok(2));
        host.output(worker).unwrap();
    }

    #[test]
    fn a_scalar_function_answers_every_batch() {
        let mut host = Host::new(true, &[(false, false, 1)]);
        assert!(message(host.table.end()).contains("did not answer"));
        host.schedule(Work::Input(0), true, 0).unwrap();
        let worker = host.join();
        assert!(message(host.output(worker)).contains("one column per batch"));
        assert_eq!(host.take(worker, None), Ok(Some(true)));
        assert!(message(host.take(worker, None)).contains("answers a batch"));
        // The column, and the wait for the next batch
        host.table.returned(worker, &[Wait::Morsel], Some(&[9])).unwrap();
        assert_eq!(host.table.next_morsel(worker, None), Some(None));
        host.table.leave(worker, None).unwrap();
        host.table.end().unwrap();
    }

    #[test]
    fn reports_are_pending_until_the_host_took_them() {
        let mut host = Host::new(false, &[]);
        let report = [I64(0), I32(0), I64(0), I32(0), I32(0), I32(0), I32(0), I32(0)];
        let call = |host: &mut Host, name: &str, arguments: &[Value]| {
            host.table.call_execution(&host.heap, MAIN, name, arguments)
        };
        assert!(message(call(&mut host, "report-metrics-resume", &[])).contains("nothing to resume"));
        assert_eq!(call(&mut host, "report-metrics", &report), Ok(0));
        assert!(message(call(&mut host, "report-metrics", &report)).contains("pending already"));
        assert_eq!(call(&mut host, "report-metrics-resume", &[]), Ok(0));
        host.table.take_report(MAIN);
        assert_eq!(call(&mut host, "report-metrics-resume", &[]), Ok(1));
        assert_eq!(host.table.take_reports().len(), 1);

        host.table.begin(Phase::Planning);
        assert!(message(call(&mut host, "report-metrics", &report)).contains("is planned"));
    }
}
