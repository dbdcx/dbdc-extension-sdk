//! Logging (runtime contract, Logging): the events of the planner, the executor and a worker, in order, with who logged
//! them.

mod common;

use dbdcx_test_core::execution::MAIN;
use dbdcx_test_core::functions::{Value, table_metadata};
use dbdcx_test_core::types::LogLevel;
use dbdcx_test_native::RuntimeOptions;
use dbdcx_test_native::pool::Pool;

use common::{GatedPages, load, try_run};

#[test]
fn the_planner_the_executor_and_workers_log() {
    let runtime = load("logging", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let call = table_metadata("log", &[Value::Text(Some("naïve"))]).unwrap();
    try_run(&pool, &GatedPages::new(0), &call, 1, &[]).unwrap();
    let logs = runtime.imports().logs().unwrap().clone();
    let events: Vec<_> = logs
        .iter()
        .map(|log| (log.level, log.topic.as_str(), log.json.as_str()))
        .collect();
    assert_eq!(
        events,
        [
            (LogLevel::Info, "planning", r#"{"message":"for \"naïve\""}"#),
            (LogLevel::Warning, "running", r#"{"text":"naïve"}"#),
            (LogLevel::Trace, "working", r#"{"message":"on naïve"}"#),
            (LogLevel::Trace, "working", r#"{"message":"still"}"#),
            (LogLevel::Error, "failed", r#"{"text":"naïve","retries":2}"#),
        ]
    );
    assert_eq!((logs[0].caller, logs[1].caller), (MAIN, MAIN));
    let worker = logs[2].caller;
    assert_ne!(worker, MAIN);
    assert!(logs[2..].iter().all(|log| log.caller == worker));
}
