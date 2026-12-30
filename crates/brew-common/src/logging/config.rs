use crate::{
    BrewError, BrewResult, ConfigMutability::StartupFrozen, ConfigOptions, config_namespace,
};

config_namespace! {
    /// Startup settings for the process logger.
    pub struct LogConfig, prefix = "log", validate = validate_log {
        pub level: String, default = "info".into(), mutability = StartupFrozen,
            description = "Maximum verbosity: off, error, warn, info, debug or trace";
        pub format: String, default = "json".into(), mutability = StartupFrozen,
            description = "Process log encoding: json or text";
        pub filter: String, default = String::new(), mutability = StartupFrozen,
            description = "Comma-separated module=level overrides, longest module wins";
    }
}

config_namespace! {
    /// Queue capacity in records.
    pub struct LogQueueConfig, prefix = "log.queue", validate = validate_queue {
        pub capacity: usize, default = 4096, mutability = StartupFrozen,
            description = "Maximum queued process log records (1..=65536)";
    }
}

impl LogConfig {
    /// Install both namespaces atomically before applying startup overrides.
    pub fn register(options: &mut ConfigOptions) -> BrewResult<()> {
        if options.extension::<Self>().is_some() || options.extension::<LogQueueConfig>().is_some()
        {
            return Err(BrewError::already_exists(
                "log namespace already registered",
            ));
        }
        let mut next = options.clone();
        next.register_extension(Self::default())?;
        next.register_extension(LogQueueConfig::default())?;
        *options = next;
        Ok(())
    }
}

fn validate_queue(cfg: &LogQueueConfig) -> BrewResult<()> {
    if !(1..=65_536).contains(&cfg.capacity) {
        return Err(BrewError::invalid_input(
            "log.queue.capacity outside 1..=65536",
        ));
    }
    Ok(())
}

fn validate_log(cfg: &LogConfig) -> BrewResult<()> {
    Filter::parse(cfg).map(|_| ())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Off,
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl Level {
    fn parse(s: &str) -> BrewResult<Self> {
        Ok(match s.trim() {
            "off" => Self::Off,
            "error" => Self::Error,
            "warn" => Self::Warn,
            "info" => Self::Info,
            "debug" => Self::Debug,
            "trace" => Self::Trace,
            _ => return Err(BrewError::invalid_input("invalid log level")),
        })
    }

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::Error => "ERROR",
            Self::Warn => "WARN",
            Self::Info => "INFO",
            Self::Debug => "DEBUG",
            Self::Trace => "TRACE",
        }
    }
}

pub(super) struct Filter {
    level: Level,
    modules: Vec<(String, Level)>,
}

impl Filter {
    pub(super) fn parse(cfg: &LogConfig) -> BrewResult<Self> {
        if !matches!(cfg.format.as_str(), "json" | "text") {
            return Err(BrewError::invalid_input("invalid log format"));
        }
        let mut modules = Vec::new();
        if !cfg.filter.trim().is_empty() {
            for rule in cfg.filter.split(',') {
                let invalid =
                    || BrewError::invalid_input("expected unique module=level in log.filter");
                let (module, level) = rule.split_once('=').ok_or_else(invalid)?;
                let module = module.trim();
                if !module.split("::").all(|s| {
                    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                }) || modules.iter().any(|(m, _)| m == module)
                {
                    return Err(invalid());
                }
                modules.push((module.to_owned(), Level::parse(level)?));
            }
        }
        modules.sort_unstable_by_key(|(prefix, _)| std::cmp::Reverse(prefix.len()));
        Ok(Self {
            level: Level::parse(&cfg.level)?,
            modules,
        })
    }

    #[inline]
    pub(super) fn allows(&self, level: Level, target: &str) -> bool {
        let limit = self
            .modules
            .iter()
            .find(|(prefix, _)| {
                target
                    .strip_prefix(prefix)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with("::"))
            })
            .map_or(self.level, |(_, limit)| *limit);
        level <= limit
    }
}
