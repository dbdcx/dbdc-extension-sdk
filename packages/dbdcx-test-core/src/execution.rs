//! The host side of `dbdcx:runtime/work` and `dbdcx:functions/execution`, for one call at a time: the submitted work,
//! its morsels, and what the executor, workers and morsel generator returned.
//!
//! Everything that a host may have to wait for is pending until the scheduler did it between two calls. So an extension
//! that does not wait fails here, although the host could answer at once. A mistake of the extension is an error, which
//! traps and so fails the call.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use crate::functions::Input;
use crate::types::{MorselState, Report, Wait};
use crate::{Error, Result};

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

/// Where the workers get their morsels.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MorselSource {
    Once,
    Morsels(MorselGenerator),
    Input(u32),
}

/// Work that the executor submitted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Work {
    pub body: u32,
    pub state: Vec<u8>,
    pub morsel_source: MorselSource,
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
    /// The executor has not submitted any work.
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
    /// Whether a submission reads this input, or has already read it
    read: bool,
    /// Whether a worker got its end
    ended: bool,
}

/// Morsels from a generator.
struct Generated {
    /// The generator until it is started, then its number
    generator: Result<Caller, MorselGenerator>,
    morsels: VecDeque<Vec<u8>>,
    /// Whether the generator is done
    ended: bool,
}

/// Morsels left for the current submission.
enum Left {
    Once,
    Morsels(Generated),
    /// The batches are in the [`InputState`]
    Input(usize),
}

/// The work that runs.
struct RunningWork {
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
    /// The morsel that the host set aside for it, or the end
    given: Option<Option<Vec<u8>>>,
}

/// The functions of `work` and `execution` for a call.
#[derive(Default)]
pub struct ExecutionTable {
    scalar: bool,
    running: bool,
    inputs: Vec<InputState>,
    work: Option<RunningWork>,
    /// The results of the last work, for the executor
    results: VecDeque<Vec<u8>>,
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

    /// Starts a submission.
    pub fn schedule(&mut self, work: Work) -> Result<()> {
        let mut most = match work.max_workers {
            0 => usize::MAX,
            workers => workers as usize,
        };
        let left = match work.morsel_source {
            MorselSource::Once => {
                most = 1;
                Left::Once
            }
            MorselSource::Morsels(generator) => Left::Morsels(Generated {
                generator: Err(generator),
                morsels: VecDeque::new(),
                ended: false,
            }),
            MorselSource::Input(input) => {
                let index = input as usize;
                let Some(state) = self.inputs.get(index) else {
                    return mistake(format!("the function has no input {input}"));
                };
                if state.read {
                    return mistake(format!("input {input} was already assigned to earlier work"));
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
        if work.produces_output {
            self.check_breaking("produce output")?;
        }
        if let Left::Input(index) = left {
            self.inputs[index].read = true;
        }
        self.results.clear();
        self.work = Some(RunningWork {
            body: work.body,
            state: work.state.into(),
            left,
            output: work.produces_output,
            most,
            started: 0,
            active: 0,
            results: vec![],
        });
        Ok(())
    }

    /// Whether there is more for a worker to do.
    fn has_work(&self, work: &RunningWork) -> bool {
        match &work.left {
            Left::Once => work.started == 0,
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

    /// Whether another worker would have something to do: morsels that nobody took and no worker waits for.
    fn wants_worker(&self, work: &RunningWork) -> bool {
        match &work.left {
            Left::Morsels(generated) => {
                generated.morsels.len() > self.waiting() || (!generated.ended && self.waiting() == 0)
            }
            _ => self.has_work(work),
        }
    }

    /// Lets another worker join if there is something for it to do. A submission has at least one worker, even
    /// without morsels.
    pub fn join(&mut self) -> Option<NewWorker> {
        let work = self.work.as_ref()?;
        if work.active >= work.most || (work.started > 0 && !self.wants_worker(work)) {
            return None;
        }
        let caller = self.next_caller();
        let work = self.work.as_mut()?;
        (work.started, work.active) = (work.started + 1, work.active + 1);
        Some(NewWorker {
            caller,
            body: work.body,
            state: work.state.clone(),
        })
    }

    /// The morsel generator of the work, once.
    pub fn start_generator(&mut self) -> Option<NewWorker> {
        let caller = self.last_caller + 1;
        let Some(RunningWork {
            left: Left::Morsels(generated),
            ..
        }) = &mut self.work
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

    /// Whether this is the morsel generator of the work.
    pub fn is_generator(&self, caller: Caller) -> bool {
        matches!(&self.work, Some(RunningWork { left: Left::Morsels(generated), .. }) if generated.generator == Ok(caller))
    }

    fn generated_by(&mut self, caller: Caller) -> Option<&mut Generated> {
        match &mut self.work.as_mut()?.left {
            Left::Morsels(generated) if generated.generator == Ok(caller) => Some(generated),
            _ => None,
        }
    }

    /// Whether the generator should produce another morsel: workers wait for more than there are, or there are fewer
    /// than `ahead` besides.
    pub fn wants_morsel(&self, ahead: usize) -> bool {
        let Some(RunningWork {
            left: Left::Morsels(generated),
            ..
        }) = &self.work
        else {
            return false;
        };
        !generated.ended && generated.morsels.len() < self.waiting() + ahead
    }

    /// Records a morsel of the generator.
    pub fn generated(&mut self, caller: Caller, morsel: Vec<u8>) -> Result<()> {
        match self.generated_by(caller) {
            Some(generated) => generated.morsels.push_back(morsel),
            None => return mistake("only the morsel generator of the work generates morsels"),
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
        let Some(work) = &mut self.work else {
            return mistake("there is no work");
        };
        if !state.ended && !matches!(work.left, Left::Once) {
            return mistake("a worker is done before it got the end of its work");
        }
        if state.owes {
            return mistake("the scalar function did not answer every batch");
        }
        work.active -= 1;
        work.results.push(result.unwrap_or_default());
        Ok(())
    }

    /// Whether the work is finished: then the executor goes on, and takes the results of the workers.
    pub fn finish_work(&mut self) -> bool {
        let finished = |work: &RunningWork| work.started > 0 && work.active == 0 && !self.has_work(work);
        if !self.work.as_ref().is_some_and(finished) {
            return false;
        }
        self.results = self.work.take().map(|work| work.results).unwrap_or_default().into();
        true
    }

    /// What was reported since the last call.
    pub fn take_reports(&mut self) -> Vec<Report> {
        std::mem::take(&mut self.reports)
    }

    /// Checks what a call returned besides its end: its output, and what it waits for.
    pub fn returned(&mut self, caller: Caller, waits: &[Wait], output: Option<&[u8]>) -> Result<()> {
        let worker = caller != MAIN && self.work.is_some() && !self.is_generator(caller);
        if output.is_some() {
            match &self.work {
                Some(work) if worker && work.output => {}
                _ => return mistake("only workers whose work produces output may emit it"),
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
            if matches!(self.work.as_ref().map(|work| &work.left), Some(Left::Once)) {
                return mistake("a worker waits for a morsel, but its work has none");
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
            || match self.work.as_ref().map(|work| &work.left) {
                Some(Left::Morsels(generated)) => generated.ended || !generated.morsels.is_empty(),
                Some(Left::Input(_)) => true,
                _ => false,
            }
    }

    /// Sets the next morsel aside for a worker that waits for one, or the end; false if there is none yet. Then the
    /// scheduler resumes the worker, which takes it with `produce-morsel`.
    pub fn give_morsel(&mut self, worker: Caller, most: Option<usize>) -> bool {
        self.next_morsel(worker, most).is_some()
    }

    fn next_morsel(&mut self, worker: Caller, most: Option<usize>) -> Option<()> {
        if !self.has_morsel(worker, most) {
            return None;
        }
        let state = self.callers.get(&worker)?;
        let morsel = match &mut self.work.as_mut()?.left {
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
        state.given = Some(morsel);
        Some(())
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

    /// `work.produce-morsel() -> morsel-state`
    pub fn produce_morsel(&mut self, caller: Caller) -> Result<MorselState> {
        let worker = caller != MAIN && self.work.is_some() && !self.is_generator(caller);
        if !worker {
            return mistake("produce-morsel is only for workers");
        }
        if matches!(self.work.as_ref().map(|work| &work.left), Some(Left::Once)) {
            return mistake("produce-morsel requires a morsel source");
        }
        Ok(match self.state(caller).given.take() {
            None => MorselState::Pending,
            Some(Some(morsel)) => MorselState::Ready(morsel),
            Some(None) => MorselState::End,
        })
    }

    /// `work.take-result() -> option<list<u8>>`
    pub fn take_result(&mut self, caller: Caller) -> Result<Option<Vec<u8>>> {
        if caller != MAIN {
            return mistake("take-result is only for the executor");
        }
        Ok(self.results.pop_front())
    }

    /// `execution.report-metrics(report)`
    pub fn report_metrics(&mut self, report: Report) -> Result<()> {
        if !self.running {
            return mistake("report-metrics is called while the call is planned");
        }
        self.reports.push(report);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Host {
        table: ExecutionTable,
    }

    fn generated() -> MorselSource {
        MorselSource::Morsels(MorselGenerator {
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
            Self { table }
        }

        fn schedule(&mut self, morsel_source: MorselSource, output: bool, max_workers: u32) -> Result<()> {
            self.table.schedule(Work {
                body: 5,
                state: vec![1, 2],
                morsel_source,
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
            if !self.table.give_morsel(worker, most) {
                return Ok(None);
            }
            Ok(Some(self.table.produce_morsel(worker)? != MorselState::End))
        }

        /// Reads the input of the work to its end; returns the number of batches.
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
        assert_eq!(host.table.join(), None, "no work");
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
        assert!(host.table.give_morsel(first.caller, None));
        assert_eq!(host.table.produce_morsel(first.caller), Ok(MorselState::Ready(vec![1])));

        // The host wants a worker back, and another one goes on with the rest
        let second = host.join();
        host.table.generated(generator, vec![2]).unwrap();
        assert_eq!(host.take(first.caller, Some(1)), Ok(Some(false)));
        host.table.leave(first.caller, Some(vec![1])).unwrap();
        assert_eq!(host.take(second, None), Ok(Some(true)));
        assert_eq!(host.take(second, None), Ok(None), "the generator is not done");
        host.table.leave(generator, None).unwrap();
        assert!(!host.table.wants_morsel(0));
        assert!(host.table.give_morsel(second, None));
        assert_eq!(host.table.produce_morsel(second), Ok(MorselState::End));
        assert_eq!(host.table.join(), None, "nothing is left for a third");
        host.table.leave(second, Some(vec![2])).unwrap();
        assert!(host.table.finish_work());
        assert!(message(host.table.take_result(second)).contains("only for the executor"));
        assert_eq!(host.table.take_result(MAIN), Ok(Some(vec![1])));
        assert_eq!(host.table.take_result(MAIN), Ok(Some(vec![2])));
        assert_eq!(host.table.take_result(MAIN), Ok(None), "there are no more");
    }

    #[test]
    fn the_submission_limits_its_workers() {
        // (morsel source, worker limit, workers)
        for (morsel_source, limit, workers) in [
            (generated(), 2, 2),
            (MorselSource::Once, 0, 1),
            (MorselSource::Input(0), 0, 1),
        ] {
            let mut host = Host::new(false, &[(true, true, 3)]);
            host.schedule(morsel_source, false, limit).unwrap();
            let joined = std::iter::from_fn(|| host.table.join()).count();
            assert_eq!(joined, workers);
        }
    }

    #[test]
    fn work_without_morsels_has_one_worker() {
        let mut host = Host::new(false, &[]);
        host.schedule(generated(), false, 0).unwrap();
        let generator = host.generate(&[]);
        host.table.leave(generator, None).unwrap();
        assert!(!host.table.finish_work());
        let worker = host.join();
        assert_eq!(host.table.join(), None);
        assert_eq!(host.take(worker, None), Ok(Some(false)));
        host.table.leave(worker, None).unwrap();
        assert!(host.table.finish_work());
        assert_eq!(host.table.take_result(MAIN), Ok(Some(vec![])));
    }

    #[test]
    fn workers_do_what_their_submission_allows() {
        let mut host = Host::new(false, &[(false, false, 1)]);
        assert!(message(host.output(MAIN)).contains("produces output"));
        host.schedule(MorselSource::Once, false, 0).unwrap();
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
        assert!(message(host.schedule(MorselSource::Input(0), false, 0)).contains("breaking input 1"));
        assert!(message(host.schedule(MorselSource::Input(1), true, 0)).contains("must not produce output"));
        assert!(message(host.schedule(MorselSource::Input(2), false, 0)).contains("no input 2"));
        host.schedule(MorselSource::Input(1), false, 0).unwrap();
        let worker = host.join();
        assert_eq!(host.read(worker), Ok(3));
        assert!(message(host.take(worker, None)).contains("after it got the end"));
        host.table.leave(worker, None).unwrap();
        assert!(host.table.finish_work());
        assert!(message(host.schedule(MorselSource::Input(1), false, 0)).contains("input 1 was already assigned"));
        host.schedule(MorselSource::Input(0), true, 0).unwrap();
        let worker = host.join();
        assert_eq!(host.read(worker), Ok(2));
        host.output(worker).unwrap();
    }

    #[test]
    fn a_scalar_function_answers_every_batch() {
        let mut host = Host::new(true, &[(false, false, 1)]);
        assert!(message(host.table.end()).contains("did not answer"));
        host.schedule(MorselSource::Input(0), true, 0).unwrap();
        let worker = host.join();
        assert!(message(host.output(worker)).contains("one column per batch"));
        assert_eq!(host.take(worker, None), Ok(Some(true)));
        assert!(message(host.take(worker, None)).contains("answers a batch"));
        // The column, and the wait for the next batch
        host.table.returned(worker, &[Wait::Morsel], Some(&[9])).unwrap();
        assert!(host.table.give_morsel(worker, None));
        assert_eq!(host.table.produce_morsel(worker), Ok(MorselState::End));
        host.table.leave(worker, None).unwrap();
        host.table.end().unwrap();
    }

    #[test]
    fn only_a_running_call_reports() {
        let mut host = Host::new(false, &[]);
        host.table.report_metrics(Report::default()).unwrap();
        assert_eq!(host.table.take_reports().len(), 1);
        host.table.begin(Phase::Planning);
        assert!(message(host.table.report_metrics(Report::default())).contains("is planned"));
    }
}
