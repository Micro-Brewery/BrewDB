//! Storage and transaction configuration.
use crate::txn::log::CommitSync;
use brew_common::config::{ConfigKey, DATABASE, RegistryBuilder, boolean_of, text_of};
use brew_common::{Error, Result};
use std::time::Duration;

/// When the rows a commit wrote are seen by the other connections.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Visibility {
    /// Once the commit is as durable as `commit_sync` asks, which is when it returns. The writer
    /// lock is held through the wait, so every commit has a sync of its own.
    Durable,
    /// As soon as the commit's block is queued in the log. The writer lock is let go before the
    /// wait, so commits from several connections share one sync, and a crash can lose rows
    /// another connection read. The commit itself still returns only once durable.
    Committed,
}

pub const MOST_LANES: usize = 16;

/// The depth a clustered table is put back in order past until a statement says otherwise,
/// `engine-v4/14-reads-stay-fast.md` section 14.6.
const DEFAULT_RECLUSTER_DEPTH: f64 = 2.0;

/// How long a write waits for a held row until a statement says otherwise, the second section
/// 8.4 of the concurrency spec gives it.
const DEFAULT_LOCK_TIMEOUT: Duration = Duration::from_secs(1);

/// The length of time a `lock_timeout` value names. A bare number is milliseconds, the unit
/// Postgres reads one in, and `us`, `ms`, `s` and `min` say otherwise.
fn duration_named(word: &str) -> Option<Duration> {
    let word = word.trim().to_ascii_lowercase();
    let at = word.find(|c: char| !c.is_ascii_digit()).unwrap_or(word.len());
    let (number, unit) = word.split_at(at);
    let number = number.parse::<u64>().ok()?;
    match unit.trim() {
        "" | "ms" => Some(Duration::from_millis(number)),
        "us" => Some(Duration::from_micros(number)),
        "s" => Some(Duration::from_secs(number)),
        "min" => number.checked_mul(60).map(Duration::from_secs),
        _ => None,
    }
}

/// How `current_setting` writes a `lock_timeout`, in the largest unit that keeps it whole.
fn duration_name(timeout: Duration) -> String {
    let micros = timeout.as_micros();
    if micros == 0 {
        "0".to_string()
    } else if micros.is_multiple_of(1_000_000) {
        format!("{}s", micros / 1_000_000)
    } else if micros.is_multiple_of(1_000) {
        format!("{}ms", micros / 1_000)
    } else {
        format!("{micros}us")
    }
}

/// The commit setting a word names. `barrier` orders the log behind `F_BARRIERFSYNC` on macOS and
/// is `full` elsewhere, and `off` is `none`, the word SQLite's `synchronous` uses for it.
fn sync_named(word: &str) -> Option<CommitSync> {
    match word.trim().to_ascii_lowercase().as_str() {
        "full" | "on" => Some(CommitSync::Full),
        "barrier" => Some(CommitSync::Barrier),
        "os" | "normal" => Some(CommitSync::Os),
        "none" | "off" => Some(CommitSync::None),
        _ => None,
    }
}

/// The word a commit setting is read back as.
fn sync_name(sync: CommitSync) -> &'static str {
    match sync {
        CommitSync::Full => "full",
        CommitSync::Barrier => "barrier",
        CommitSync::Os => "os",
        CommitSync::None => "none",
    }
}
pub const COMMIT_SYNC: ConfigKey<CommitSync> = ConfigKey::new("commit_sync");
pub const LOCK_TIMEOUT: ConfigKey<Duration> = ConfigKey::new("lock_timeout");
pub const VISIBILITY: ConfigKey<Visibility> = ConfigKey::new("visibility");
pub const LOG_LANES: ConfigKey<Option<usize>> = ConfigKey::new("log_lanes");
pub const BACKGROUND_CHECKPOINT: ConfigKey<bool> = ConfigKey::new("background_checkpoint");
pub const RECLUSTER_DEPTH: ConfigKey<f64> = ConfigKey::new("recluster_depth");
pub fn register(r: &mut RegistryBuilder) -> Result<()> {
    r.register(
        COMMIT_SYNC,
        DATABASE,
        &[],
        CommitSync::Full,
        |value| {
            let written = text_of(value);
            let sync = sync_named(&written).ok_or_else(|| {
                Error::invalid_input(format!("commit_sync is full, os or none, not {written}"))
            })?;
            Ok(sync)
        },
        |v| sync_name(*v).to_string(),
    )?;
    r.register(
        LOCK_TIMEOUT,
        DATABASE,
        &[],
        DEFAULT_LOCK_TIMEOUT,
        |value| {
            let timeout = {
                let written = text_of(value);
                duration_named(&written).ok_or_else(|| {
                    Error::invalid_input(format!(
                        "lock_timeout is a length of time like 0, 500ms or 1s, not {written}"
                    ))
                })?
            };
            Ok(timeout)
        },
        |v| duration_name(*v),
    )?;
    r.register(
        VISIBILITY,
        DATABASE,
        &[],
        Visibility::Durable,
        |value| {
            let written = text_of(value);
            let visibility = match written.trim().to_ascii_lowercase().as_str() {
                "durable" => Visibility::Durable,
                "committed" => Visibility::Committed,
                _ => {
                    return Err(Error::invalid_input(format!(
                        "visibility is durable or committed, not {written}"
                    )));
                }
            };
            Ok(visibility)
        },
        |v| {
            match v {
                Visibility::Durable => "durable",
                Visibility::Committed => "committed",
            }
            .to_string()
        },
    )?;
    r.register(
        LOG_LANES,
        DATABASE,
        &[],
        None,
        |value| {
            let written = text_of(value);
            let lanes = match written.trim().to_ascii_lowercase().as_str() {
                "auto" => None,
                number => Some(
                    number
                        .parse::<usize>()
                        .ok()
                        .filter(|lanes| (1..=MOST_LANES).contains(lanes))
                        .ok_or_else(|| {
                        Error::invalid_input(format!(
                            "log_lanes is auto or a number from 1 to {}, not {written}",
                            MOST_LANES
                        ))
                    })?,
                ),
            };
            Ok(lanes)
        },
        |v| v.map_or_else(|| "auto".to_string(), |n| n.to_string()),
    )?;
    r.register(BACKGROUND_CHECKPOINT, DATABASE, &[], true, boolean_of, ToString::to_string)?;
    r.register(
        RECLUSTER_DEPTH,
        DATABASE,
        &[],
        DEFAULT_RECLUSTER_DEPTH,
        |value| {
            let depth = {
                let written = text_of(value);
                written
                    .trim()
                    .parse::<f64>()
                    .ok()
                    .filter(|depth| depth.is_finite() && (*depth == 0.0 || *depth >= 1.0))
                    .ok_or_else(|| {
                        Error::invalid_input(format!(
                            "recluster_depth is 0, for never, or a depth of 1 or more, not \
                                 {written}"
                        ))
                    })?
            };
            Ok(depth)
        },
        ToString::to_string,
    )?;
    r.register(
        ConfigKey::new("graph_links"),
        DATABASE,
        &["graph.links"],
        String::new(),
        |v| {
            let text = text_of(v);
            crate::graph_model::parse_links(&text)?;
            Ok(text)
        },
        Clone::clone,
    )
}
