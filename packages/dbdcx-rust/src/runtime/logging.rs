//! The log of the host (`dbdcx:runtime/logging`): events with a topic and JSON, for those who run the host.
//!
//! What the extension and its dependencies log with the macros of the `log` crate goes there too: the target is the topic,
//! and the JSON is `{"message": "<text>"}`, e.g. `dbdcx::log::warn!(target: "request-retried", "after {status}")`.

use std::fmt::Write;

use log::{LevelFilter, Log, Metadata, Record};

pub use crate::bindings::dbdcx::runtime::logging::Level;

/// Adds an event to the log of the host: `topic` says what happened, e.g. `request-retried`, and `json` what there is to
/// know about it, a JSON object, e.g. `{"url": "https://example.com/", "status": 503}`. The host logs invalid JSON as a
/// string.
pub fn log(level: Level, topic: &str, json: &str) {
    crate::bindings::dbdcx::runtime::logging::log(level, topic, json);
}

/// The host keeps or drops an event by its level, so every one goes there.
struct HostLog;

impl Log for HostLog {
    fn enabled(&self, _: &Metadata) -> bool {
        true
    }

    fn log(&self, record: &Record) {
        let level = match record.level() {
            log::Level::Error => Level::Error,
            log::Level::Warn => Level::Warning,
            log::Level::Info => Level::Info,
            // Both are for debugging, which the host has a setting for
            log::Level::Debug | log::Level::Trace => Level::Trace,
        };
        log(level, record.target(), &message_json(&record.args().to_string()));
    }

    fn flush(&self) {}
}

/// `{"message": "<text>"}`
fn message_json(text: &str) -> String {
    let mut json = String::from(r#"{"message":""#);
    for c in text.chars() {
        match c {
            '"' => json.push_str(r#"\""#),
            '\\' => json.push_str(r"\\"),
            '\n' => json.push_str(r"\n"),
            c if c < ' ' => {
                let _ = write!(json, r"\u{:04x}", c as u32);
            }
            c => json.push(c),
        }
    }
    json.push_str(r#""}"#);
    json
}

/// Makes the host the logger of the instance, before its first call.
pub(crate) fn install() {
    if log::set_logger(&HostLog).is_ok() {
        log::set_max_level(LevelFilter::Trace);
    }
}

#[cfg(test)]
mod tests {
    use super::message_json;

    #[test]
    fn messages_are_json_strings() {
        assert_eq!(message_json("naïve"), r#"{"message":"naïve"}"#);
        assert_eq!(message_json("a \"b\"\\\n\t"), r#"{"message":"a \"b\"\\\n\u0009"}"#);
    }
}
