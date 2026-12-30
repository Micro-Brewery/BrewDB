use std::fmt::Write;
use std::time::SystemTime;

use super::Level;
use crate::current_thread::ThreadStatus;

#[derive(Debug)]
pub enum Value {
    Text(String),
    Signed(i64),
    Unsigned(u64),
    Float(f64),
    Bool(bool),
}

macro_rules! values {
    ($variant:ident, $($ty:ty),+) => {$(
        impl From<$ty> for Value {
            fn from(value: $ty) -> Self {
                Self::$variant(value.into())
            }
        }
    )+};
}
values!(Text, String, &str, &String);
values!(Signed, i8, i16, i32, i64);
values!(Unsigned, u8, u16, u32, u64);
values!(Float, f32, f64);
values!(Bool, bool);

impl From<usize> for Value {
    fn from(value: usize) -> Self {
        Self::Unsigned(value as u64)
    }
}

#[derive(Debug)]
pub struct Field(&'static str, Value);

impl Field {
    // Never keep sensitive values in the queue. Callers must still keep
    // arbitrary secrets out of messages and unrecognized field names.
    pub fn new(key: &'static str, value: impl Into<Value>) -> Self {
        const SENSITIVE: &[&str] = &[
            "password",
            "passwd",
            "token",
            "secret",
            "credential",
            "cookie",
            "key",
            "sql",
            "statement",
            "query_text",
            "dsn",
            "auth",
            "path",
            "uri",
            "url",
            "sensitive",
        ];
        let redact = SENSITIVE.iter().any(|word| {
            key.as_bytes()
                .windows(word.len())
                .any(|w| w.eq_ignore_ascii_case(word.as_bytes()))
        });
        Self(
            key,
            if redact {
                "[REDACTED]".into()
            } else {
                value.into()
            },
        )
    }
}

pub(super) struct Record {
    pub time: SystemTime,
    pub level: Level,
    pub target: &'static str,
    pub event_code: Option<&'static str>,
    pub message: String,
    pub status: ThreadStatus,
    pub fields: Vec<Field>,
}

fn quoted(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() || matches!(c, '\u{2028}' | '\u{2029}') => {
                write!(out, "\\u{:04x}", c as u32).unwrap();
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

impl Record {
    pub(super) fn render(&self, json: bool, out: &mut String) {
        out.clear();
        let ms = self
            .time
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        if json {
            write!(
                out,
                "{{\"timestamp_ms\":{ms},\"level\":\"{}\",\"target\":",
                self.level.name()
            )
            .unwrap();
        } else {
            write!(out, "{ms} {} target=", self.level.name()).unwrap();
        }
        quoted(out, self.target);
        if let Some(code) = self.event_code {
            out.push_str(if json {
                ",\"event_code\":"
            } else {
                " event_code="
            });
            quoted(out, code);
        }
        if let Some(query_id) = self.status.query_id {
            out.push_str(if json { ",\"query_id\":" } else { " query_id=" });
            write!(out, "\"{}\"", query_id).unwrap();
        }
        if let Some(id) = self.status.task_id {
            out.push_str(if json { ",\"task_id\":" } else { " task_id=" });
            write!(out, "{}", id.0).unwrap();
        }
        if let Some(id) = self.status.worker_id {
            out.push_str(if json {
                ",\"worker_id\":"
            } else {
                " worker_id="
            });
            write!(out, "{}", id.0).unwrap();
        }
        out.push_str(if json { ",\"message\":" } else { " message=" });
        quoted(out, &self.message);
        if json {
            out.push_str(",\"fields\":{");
        }
        for (i, Field(key, value)) in self.fields.iter().enumerate() {
            if json {
                if i > 0 {
                    out.push(',');
                }
                quoted(out, key);
                out.push(':');
            } else {
                write!(out, " {key}=").unwrap();
            }
            match value {
                Value::Text(s) => quoted(out, s),
                Value::Unsigned(n) => write!(out, "{n}").unwrap(),
                Value::Signed(n) => write!(out, "{n}").unwrap(),
                Value::Bool(b) => write!(out, "{b}").unwrap(),
                Value::Float(x) if x.is_finite() => write!(out, "{x}").unwrap(),
                Value::Float(_) => out.push_str("null"),
            }
        }
        if json {
            out.push_str("}}");
        }
        out.push('\n');
    }
}
