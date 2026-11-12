//! Structured logging: one JSON object per line on stderr, so the ops
//! platform can parse without regexing prose. `XKAFKA_LOG` sets the
//! threshold — `error|warn|info|debug`, default `info`. `debug` is the
//! bucket for connection-close noise and test-injection traces that
//! must stay off in production.

use std::fmt::Display;
use std::io::Write;
use std::sync::OnceLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Error,
    Warn,
    Info,
    Debug,
}

impl Level {
    pub fn error() -> Level { Level::Error }
}

impl Level {
    fn as_str(self) -> &'static str {
        match self {
            Level::Error => "error",
            Level::Warn => "warn",
            Level::Info => "info",
            Level::Debug => "debug",
        }
    }
}

/// Pure parser so the env mapping stays testable.
pub(crate) fn parse_level(text: &str) -> Option<Level> {
    match text.trim() {
        "error" => Some(Level::Error),
        "warn" | "warning" => Some(Level::Warn),
        "info" => Some(Level::Info),
        "debug" => Some(Level::Debug),
        _ => None,
    }
}

/// The process threshold; read once, default info. Unknown values
/// degrade to the default rather than silencing the broker.
pub(crate) fn threshold() -> Level {
    static THRESHOLD: OnceLock<Level> = OnceLock::new();
    *THRESHOLD.get_or_init(|| {
        std::env::var("XKAFKA_LOG")
            .ok()
            .and_then(|value| parse_level(&value))
            .unwrap_or(Level::Info)
    })
}

pub(crate) fn should_emit(level: Level) -> bool {
    level <= threshold()
}

/// One JSON line: `{"ts_ms":...,"level":"warn","event":"disk_low",
/// "path":"/var/x"}`. Timestamps are epoch milliseconds (std has no
/// ISO formatting; the ops layer converts).
pub(crate) fn write_line<W: Write>(
    out: &mut W,
    ts_ms: u64,
    level: Level,
    event: &str,
    fields: &[(&str, String)],
) -> std::io::Result<()> {
    let mut json = String::with_capacity(96 + fields.len() * 24);
    json.push_str("{\"ts_ms\":");
    json.push_str(&ts_ms.to_string());
    json.push_str(",\"level\":");
    escape_into(&mut json, level.as_str());
    json.push_str(",\"event\":");
    escape_into(&mut json, event);
    for (key, value) in fields {
        json.push(',');
        escape_into(&mut json, key);
        json.push(':');
        escape_into(&mut json, value);
    }
    json.push_str("}\n");
    out.write_all(json.as_bytes())
}

/// JSON string escaping for the (trusted keys, untrusted values) pairs.
fn escape_into(out: &mut String, text: &str) {
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            ch if (ch as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", ch as u32));
            }
            ch => out.push(ch),
        }
    }
    out.push('"');
}

pub fn emit_stderr(level: Level, event: &str, fields: &[(&str, String)]) {
    if !should_emit(level) {
        return;
    }
    let ts_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0);
    let mut stderr = std::io::stderr().lock();
    // Logging must never take the broker down: ignore write failures.
    let _ = write_line(&mut stderr, ts_ms, level, event, fields);
}

#[macro_export]
macro_rules! xlog_error {
    ($event:literal $(, $key:literal, $val:expr)* $(,)?) => {
        $crate::log::emit_stderr($crate::log::Level::Error, $event,
            &[$(($key, $val.to_string())),*])
    };
}
#[macro_export]
macro_rules! xlog_warn {
    ($event:literal $(, $key:literal, $val:expr)* $(,)?) => {
        $crate::log::emit_stderr($crate::log::Level::Warn, $event,
            &[$(($key, $val.to_string())),*])
    };
}
#[macro_export]
macro_rules! xlog_info {
    ($event:literal $(, $key:literal, $val:expr)* $(,)?) => {
        $crate::log::emit_stderr($crate::log::Level::Info, $event,
            &[$(($key, $val.to_string())),*])
    };
}
#[macro_export]
macro_rules! xlog_debug {
    ($event:literal $(, $key:literal, $val:expr)* $(,)?) => {
        $crate::log::emit_stderr($crate::log::Level::Debug, $event,
            &[$(($key, $val.to_string())),*])
    };
}

// Field values must be Display once, before the macro stringifies them.
#[allow(dead_code)]
fn assert_display_bound<T: Display>(_: &T) {}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(level: Level, event: &str, fields: &[(&str, String)]) -> String {
        let mut out = Vec::new();
        write_line(&mut out, 1_700_000_000_000, level, event, fields).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn line_shape_is_stable_json() {
        let text = line(
            Level::Warn,
            "disk_low",
            &[("path", "/var/lib/xkafka".into()), ("free_bytes", "0".into())],
        );
        assert_eq!(
            text,
            "{\"ts_ms\":1700000000000,\"level\":\"warn\",\"event\":\"disk_low\",\"path\":\"/var/lib/xkafka\",\"free_bytes\":\"0\"}\n"
        );
    }

    #[test]
    fn values_are_json_escaped() {
        let text = line(Level::Error, "bad", &[("msg", "quote\" back\\slash\nnl".into())]);
        assert!(text.contains("\"msg\":\"quote\\\" back\\\\slash\\nnl\""), "{text}");
        // Control characters become \u escapes.
        let control = line(Level::Error, "x", &[("c", "\u{1}".into())]);
        assert!(control.contains("\\u0001"), "{control}");
    }

    #[test]
    fn parse_level_covers_the_thresholds() {
        assert_eq!(parse_level("error"), Some(Level::Error));
        assert_eq!(parse_level("warn"), Some(Level::Warn));
        assert_eq!(parse_level("info"), Some(Level::Info));
        assert_eq!(parse_level("debug"), Some(Level::Debug));
        assert_eq!(parse_level("loud"), None);
        // Emit ordering: error always passes a warn threshold, debug
        // never does.
        assert!(Level::Error <= Level::Warn);
        assert!(!(Level::Debug <= Level::Warn));
    }

    #[test]
    fn empty_event_has_no_fields() {
        let text = line(Level::Info, "broker_started", &[]);
        assert_eq!(text, "{\"ts_ms\":1700000000000,\"level\":\"info\",\"event\":\"broker_started\"}\n");
    }
}
