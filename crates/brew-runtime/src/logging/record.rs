use crate::current_thread::{CurrentThread, ThreadStatus};
use brew_common::logging::{LogField, LogRecord, LogValue};
use std::fmt::Write;
use std::time::SystemTime;

pub(super) struct Record {
    time: SystemTime,
    status: ThreadStatus,
    pub event: LogRecord,
}
impl Record {
    pub(super) fn capture(mut event: LogRecord) -> Self {
        event.fields.retain_mut(|LogField(key, value)| {
            if matches!(*key, "query_id" | "task_id" | "worker_id") {
                return false;
            }
            if sensitive(key) {
                *value = LogValue::Text("[REDACTED]".into());
            }
            true
        });
        Self {
            time: SystemTime::now(),
            status: CurrentThread::status(),
            event,
        }
    }
}

fn sensitive(key: &str) -> bool {
    // Test only patterns whose first byte matches. The shortest has three
    // bytes. Scan every offset so mixed-case names and suffixes stay covered.
    let bytes = key.as_bytes();
    for (i, &first) in bytes.iter().enumerate().take(bytes.len().saturating_sub(2)) {
        let hits = |word: &str| {
            bytes[i..]
                .get(..word.len())
                .is_some_and(|part| part.eq_ignore_ascii_case(word.as_bytes()))
        };
        if match first.to_ascii_lowercase() {
            b'a' => hits("auth"),
            b'c' => hits("credential") || hits("cookie"),
            b'd' => hits("dsn"),
            b'k' => hits("key"),
            b'p' => hits("password") || hits("passwd") || hits("path"),
            b'q' => hits("query_text"),
            b's' => hits("secret") || hits("sql") || hits("statement") || hits("sensitive"),
            b't' => hits("token"),
            b'u' => hits("uri") || hits("url"),
            _ => false,
        } {
            return true;
        }
    }
    false
}

fn quoted(out: &mut String, s: &str) {
    out.push('"');
    if s.bytes()
        .all(|b| (32..=126).contains(&b) && !matches!(b, b'"' | b'\\'))
    {
        out.push_str(s);
        out.push('"');
        return;
    }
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
                self.event.level.name()
            )
            .unwrap();
        } else {
            write!(out, "{ms} {} target=", self.event.level.name()).unwrap();
        }
        quoted(out, self.event.target);
        if let Some(code) = self.event.event_code {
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
        quoted(out, &self.event.message);
        if json {
            out.push_str(",\"fields\":{");
        }
        for (i, LogField(key, value)) in self.event.fields.iter().enumerate() {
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
                LogValue::Text(s) => quoted(out, s),
                LogValue::Unsigned(n) => write!(out, "{n}").unwrap(),
                LogValue::Signed(n) => write!(out, "{n}").unwrap(),
                LogValue::Bool(b) => write!(out, "{b}").unwrap(),
                LogValue::Float(x) if x.is_finite() => write!(out, "{x}").unwrap(),
                LogValue::Float(_) => out.push_str("null"),
            }
        }
        if json {
            out.push_str("}}");
        }
        out.push('\n');
    }
}

#[cfg(test)]
mod tests {
    use super::{quoted, sensitive};
    #[test]
    fn mask_case_insensitive_substrings_and_escape_controls() {
        for key in [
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
        ] {
            assert!(sensitive(&format!("x_{}_2", key.to_ascii_uppercase())));
        }
        assert!(!sensitive("cached"));
        let mut text = String::new();
        quoted(&mut text, "simple line");
        quoted(&mut text, "\"\\\n\u{7f}\u{2028}中");
        assert_eq!(text, r#""simple line""\"\\\n\u007f\u2028中""#);
    }
}
