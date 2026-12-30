//! Unified error taxonomy [`BrewError`] and [`ErrorKind`].
//!
//! Provides deterministic mappings from [`ErrorKind`] to PostgreSQL `SQLSTATE`
//! codes and BrewTap V1 numeric error codes (`docs/zh/design/server.md` §4.3.2
//! and `docs/zh/design/workspace.md` §4.2).

use std::fmt;
use std::sync::Arc;

use crate::id::{AttemptId, QueryId, TableId, TxnId};

/// Result alias using [`BrewError`].
pub type BrewResult<T> = Result<T, BrewError>;

/// Execution lifecycle stage where an error occurred.
///
/// Distinguishes protocol/auth pre-engine rejections (which must not abort an
/// open explicit SQL transaction) from engine execution errors (which transition
/// an explicit transaction from `InTransaction` to `Failed`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum ErrorStage {
    /// Protocol framing, handshake, authentication, or pre-engine admission failure.
    PreEngine,
    /// Accepted SQL / engine / storage / transaction execution failure.
    #[default]
    Execution,
}

/// Stable semantic error classification shared across all BrewDB layers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    /// SQL lexical or grammatical syntax error (`42601` / `1001`).
    Syntax,
    /// Name resolution, ambiguity, or catalog binding error (`42P01` / `1002`).
    Binding,
    /// Data type mismatch or invalid literal cast (`42804` / `1003`).
    Type,
    /// Unsupported feature, protocol operation, format version, or unknown action (`0A000` / `1004`).
    Unsupported,
    /// Invalid API argument, configuration value, or parameter (`22023` / `1005`).
    InvalidInput,
    /// Target object, config key, or resource does not exist (`42704` / `1006`).
    NotFound,
    /// Target object or catalog entry already exists (`42P07` / `1007`).
    AlreadyExists,
    /// Primary key uniqueness, `NOT NULL`, `CHECK`, `SingleJoin` cardinality, or RBAC cycle violation (`23505` / `2001`).
    ConstraintViolation,
    /// Serializable write conflict (I12), `ApplyError::Lost`, or table version conflict (`40001` / `2002`, retryable).
    WriteConflict,
    /// Write-unit or maintenance-unit lease generation was fenced by a newer holder (`40001` / `2003`, retryable).
    Fenced,
    /// Uncertain commit outcome (unresolved Head CAS or missing 2PC intent).
    /// **Never blindly retryable** (`retryable == false`); caller must verify state before retrying (`40000` / `2004`).
    CommitOutcomeUnknown,
    /// Read query exceeded Cellar retention window `T` (`40001` / `3001`, retryable on a fresh snapshot).
    QueryExpired,
    /// Committed state references a missing data, DV, PK SST, or blob object (`58P01` / `3002`, invariant I4).
    DataFileMissing,
    /// Referenced storage object cannot be read or failed ETag validation (`58030` / `3003`).
    DataFileUnreadable,
    /// Underlying local filesystem or object store I/O error (`58030` / `3004`).
    IoError,
    /// Memory budget hard limit (92%), pin limit, spill disk, or connection cap exhausted (`53200` / `4001`).
    ResourceExhausted,
    /// Query or operation explicitly cancelled or client disconnected (`57014` / `4002`).
    Cancelled,
    /// Request total deadline or Head confirmation deadline `G` exceeded (`57014` / `4003`).
    Timeout,
    /// Authentication failure or TLS policy violation (`28P01` / `5001`).
    Authentication,
    /// Authorization failure or write attempt against read-only `system` database (`42501` / `5002`).
    PermissionDenied,
    /// Fail-Closed checksum, BLAKE3/CRC32C, or structural corruption detected (`XX001` / `6001`).
    Corruption,
    /// Unexpected internal invariant violation (`XX000` / `6000`).
    Internal,
}

impl ErrorKind {
    /// Complete slice of all [`ErrorKind`] variants for exhaustive validation.
    pub const ALL: &'static [Self] = &[
        Self::Syntax,
        Self::Binding,
        Self::Type,
        Self::Unsupported,
        Self::InvalidInput,
        Self::NotFound,
        Self::AlreadyExists,
        Self::ConstraintViolation,
        Self::WriteConflict,
        Self::Fenced,
        Self::CommitOutcomeUnknown,
        Self::QueryExpired,
        Self::DataFileMissing,
        Self::DataFileUnreadable,
        Self::IoError,
        Self::ResourceExhausted,
        Self::Cancelled,
        Self::Timeout,
        Self::Authentication,
        Self::PermissionDenied,
        Self::Corruption,
        Self::Internal,
    ];

    /// Deterministic default PostgreSQL `SQLSTATE` code for this error kind.
    pub const fn sqlstate(self) -> &'static str {
        match self {
            Self::Syntax => "42601",
            Self::Binding => "42P01",
            Self::Type => "42804",
            Self::Unsupported => "0A000",
            Self::InvalidInput => "22023",
            Self::NotFound => "42704",
            Self::AlreadyExists => "42P07",
            Self::ConstraintViolation => "23505",
            Self::WriteConflict => "40001",
            Self::Fenced => "40001",
            Self::CommitOutcomeUnknown => "40000",
            Self::QueryExpired => "40001",
            Self::DataFileMissing => "58P01",
            Self::DataFileUnreadable => "58030",
            Self::IoError => "58030",
            Self::ResourceExhausted => "53200",
            Self::Cancelled => "57014",
            Self::Timeout => "57014",
            Self::Authentication => "28P01",
            Self::PermissionDenied => "42501",
            Self::Corruption => "XX001",
            Self::Internal => "XX000",
        }
    }

    /// Deterministic unique BrewTap V1 numeric error code (aligned with `server.md` §4.3.2).
    pub const fn brewtap_code(self) -> u32 {
        match self {
            Self::Syntax => 1001,
            Self::Binding => 1002,
            Self::Type => 1003,
            Self::Unsupported => 1004,
            Self::InvalidInput => 1005,
            Self::NotFound => 1006,
            Self::AlreadyExists => 1007,
            Self::ConstraintViolation => 2001,
            Self::WriteConflict => 2002,
            Self::Fenced => 2003,
            Self::CommitOutcomeUnknown => 2004,
            Self::QueryExpired => 3001,
            Self::DataFileMissing => 3002,
            Self::DataFileUnreadable => 3003,
            Self::IoError => 3004,
            Self::ResourceExhausted => 4001,
            Self::Cancelled => 4002,
            Self::Timeout => 4003,
            Self::Authentication => 5001,
            Self::PermissionDenied => 5002,
            Self::Internal => 6000,
            Self::Corruption => 6001,
        }
    }

    /// Stable machine-readable uppercase name matching BrewTap protocol tables (`server.md` §4.3.2).
    pub const fn name(self) -> &'static str {
        match self {
            Self::Syntax => "SYNTAX_ERROR",
            Self::Binding => "BINDING_ERROR",
            Self::Type => "TYPE_ERROR",
            Self::Unsupported => "UNSUPPORTED",
            Self::InvalidInput => "INVALID_INPUT",
            Self::NotFound => "NOT_FOUND",
            Self::AlreadyExists => "ALREADY_EXISTS",
            Self::ConstraintViolation => "CONSTRAINT_VIOLATION",
            Self::WriteConflict => "WRITE_CONFLICT",
            Self::Fenced => "FENCED",
            Self::CommitOutcomeUnknown => "COMMIT_OUTCOME_UNKNOWN",
            Self::QueryExpired => "QUERY_EXPIRED",
            Self::DataFileMissing => "DATA_FILE_MISSING",
            Self::DataFileUnreadable => "DATA_FILE_UNREADABLE",
            Self::IoError => "STORAGE_IO_ERROR",
            Self::ResourceExhausted => "RESOURCE_EXHAUSTED",
            Self::Cancelled => "CANCELLED",
            Self::Timeout => "TIMEOUT",
            Self::Authentication => "AUTH_FAILED",
            Self::PermissionDenied => "PERMISSION_DENIED",
            Self::Corruption => "DATA_CORRUPTION",
            Self::Internal => "INTERNAL_ERROR",
        }
    }

    /// Whether an operation failing with this error may be safely retried on a fresh snapshot.
    ///
    /// Note: [`ErrorKind::CommitOutcomeUnknown`] is **strictly non-retryable** (`false`)
    /// until the caller verifies whether the original attempt landed.
    pub const fn is_retryable(self) -> bool {
        matches!(
            self,
            Self::WriteConflict | Self::Fenced | Self::QueryExpired
        )
    }
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Validates that `sqlstate` is strictly a 5-character ASCII alphanumeric PostgreSQL SQLSTATE.
#[inline]
pub const fn is_valid_sqlstate(sqlstate: &str) -> bool {
    let bytes = sqlstate.as_bytes();
    if bytes.len() != 5 {
        return false;
    }
    let mut i = 0;
    while i < 5 {
        if !bytes[i].is_ascii_alphanumeric() {
            return false;
        }
        i += 1;
    }
    true
}

/// Structured diagnostic metadata attached to a [`BrewError`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ErrorMetadata {
    pub txn_id: Option<TxnId>,
    pub attempt_id: Option<AttemptId>,
    pub query_id: Option<QueryId>,
    pub table_ids: Vec<TableId>,
    pub object_key: Option<String>,
    pub context: Vec<String>,
}

#[derive(Debug, Clone)]
struct BrewErrorInner {
    kind: ErrorKind,
    message: String,
    stage: ErrorStage,
    sqlstate_override: Option<&'static str>,
    metadata: ErrorMetadata,
    io_error_kind: Option<std::io::ErrorKind>,
    source: Option<Arc<dyn std::error::Error + Send + Sync>>,
}

/// Unified BrewDB error type.
///
/// Heap-boxes its inner details so `Result<T, BrewError>` keeps a single-pointer stack footprint.
#[derive(Debug, Clone)]
pub struct BrewError(Box<BrewErrorInner>);

impl BrewError {
    /// Creates a new error with the given [`ErrorKind`] and message.
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        let stage = match kind {
            ErrorKind::Authentication => ErrorStage::PreEngine,
            _ => ErrorStage::Execution,
        };
        Self(Box::new(BrewErrorInner {
            kind,
            message: message.into(),
            stage,
            sqlstate_override: None,
            metadata: ErrorMetadata::default(),
            io_error_kind: None,
            source: None,
        }))
    }

    pub fn syntax(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::Syntax, msg)
    }

    pub fn binding(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::Binding, msg)
    }

    pub fn type_error(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::Type, msg)
    }

    pub fn unsupported(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::Unsupported, msg)
    }

    pub fn invalid_input(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::InvalidInput, msg)
    }

    pub fn not_found(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::NotFound, msg)
    }

    pub fn already_exists(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::AlreadyExists, msg)
    }

    pub fn constraint_violation(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::ConstraintViolation, msg)
    }

    pub fn write_conflict(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::WriteConflict, msg)
    }

    pub fn fenced(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::Fenced, msg)
    }

    pub fn commit_outcome_unknown(
        txn_id: TxnId,
        attempt_id: Option<AttemptId>,
        msg: impl Into<String>,
    ) -> Self {
        let mut err = Self::new(ErrorKind::CommitOutcomeUnknown, msg).with_txn_id(txn_id);
        if let Some(aid) = attempt_id {
            err = err.with_attempt_id(aid);
        }
        err
    }

    pub fn query_expired(table_id: TableId, msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::QueryExpired, msg).with_table_id(table_id)
    }

    pub fn data_file_missing(object_key: impl Into<String>, msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::DataFileMissing, msg).with_object_key(object_key)
    }

    pub fn data_file_unreadable(object_key: impl Into<String>, msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::DataFileUnreadable, msg).with_object_key(object_key)
    }

    pub fn io_error(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::IoError, msg)
    }

    pub fn resource_exhausted(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::ResourceExhausted, msg)
    }

    /// Convenience constructor for memory-budget exhaustion (`SQLSTATE 53200`).
    pub fn memory_limit_exceeded(msg: impl Into<String>) -> Self {
        let mut err = Self::new(ErrorKind::ResourceExhausted, msg);
        err.0.sqlstate_override = Some("53200");
        err
    }

    pub fn cancelled(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::Cancelled, msg)
    }

    pub fn timeout(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::Timeout, msg)
    }

    pub fn authentication(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::Authentication, msg)
    }

    pub fn permission_denied(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::PermissionDenied, msg)
    }

    pub fn corruption(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::Corruption, msg)
    }

    pub fn internal(msg: impl Into<String>) -> Self {
        Self::new(ErrorKind::Internal, msg)
    }

    #[inline]
    pub fn kind(&self) -> ErrorKind {
        self.0.kind
    }

    #[inline]
    pub fn message(&self) -> &str {
        &self.0.message
    }

    #[inline]
    pub fn stage(&self) -> ErrorStage {
        self.0.stage
    }

    /// Returns the preserved [`std::io::ErrorKind`] if this error originated from an I/O error.
    #[inline]
    pub fn io_error_kind(&self) -> Option<std::io::ErrorKind> {
        self.0.io_error_kind
    }

    /// Returns the underlying cause error if attached.
    #[inline]
    pub fn source_arc(&self) -> Option<&Arc<dyn std::error::Error + Send + Sync>> {
        self.0.source.as_ref()
    }

    /// Returns `true` if encountering this error inside an explicit SQL transaction
    /// must transition the session transaction state to `Failed`.
    #[inline]
    pub fn aborts_explicit_transaction(&self) -> bool {
        self.0.stage == ErrorStage::Execution
    }

    #[inline]
    pub fn is_retryable(&self) -> bool {
        self.0.kind.is_retryable()
    }

    /// Returns the PostgreSQL `SQLSTATE` code (override if set, otherwise kind default).
    #[inline]
    pub fn sqlstate(&self) -> &'static str {
        self.0
            .sqlstate_override
            .unwrap_or_else(|| self.0.kind.sqlstate())
    }

    /// Returns the deterministic BrewTap V1 numeric error code.
    #[inline]
    pub fn brewtap_code(&self) -> u32 {
        self.0.kind.brewtap_code()
    }

    #[inline]
    pub fn metadata(&self) -> &ErrorMetadata {
        &self.0.metadata
    }

    /// Appends an additional diagnostic context frame.
    pub fn with_context(mut self, ctx: impl Into<String>) -> Self {
        self.0.metadata.context.push(ctx.into());
        self
    }

    /// Attaches an underlying source error preserved through [`std::error::Error::source`].
    pub fn with_source(mut self, source: impl std::error::Error + Send + Sync + 'static) -> Self {
        self.0.source = Some(Arc::new(source));
        self
    }

    /// Overrides the error lifecycle stage (e.g. `PreEngine` for wire/admission rejections).
    pub fn with_stage(mut self, stage: ErrorStage) -> Self {
        self.0.stage = stage;
        self
    }

    /// Overrides the default `SQLSTATE` with a more specific standard PostgreSQL code
    /// (e.g. `42703` undefined column or `23502` not-null violation).
    ///
    /// Strictly validates that `sqlstate` is 5 ASCII alphanumeric characters; rejects
    /// malformed codes with [`ErrorKind::InvalidInput`].
    pub fn with_sqlstate(mut self, sqlstate: &'static str) -> Result<Self, Self> {
        if !is_valid_sqlstate(sqlstate) {
            return Err(Self::invalid_input(format!(
                "invalid SQLSTATE `{sqlstate}`: must be exactly 5 ASCII alphanumeric characters"
            )));
        }
        self.0.sqlstate_override = Some(sqlstate);
        Ok(self)
    }

    pub fn with_txn_id(mut self, txn_id: TxnId) -> Self {
        self.0.metadata.txn_id = Some(txn_id);
        self
    }

    pub fn with_attempt_id(mut self, attempt_id: AttemptId) -> Self {
        self.0.metadata.attempt_id = Some(attempt_id);
        self
    }

    pub fn with_query_id(mut self, query_id: QueryId) -> Self {
        self.0.metadata.query_id = Some(query_id);
        self
    }

    pub fn with_table_id(mut self, table_id: TableId) -> Self {
        self.0.metadata.table_ids.push(table_id);
        self
    }

    pub fn with_object_key(mut self, key: impl Into<String>) -> Self {
        self.0.metadata.object_key = Some(key.into());
        self
    }
}

impl fmt::Display for BrewError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "[{} / {}] {}",
            self.kind(),
            self.sqlstate(),
            self.message()
        )?;
        for ctx in &self.0.metadata.context {
            write!(f, "; context: {ctx}")?;
        }
        if let Some(query_id) = self.0.metadata.query_id {
            write!(f, " (query_id={query_id})")?;
        }
        if let Some(txn_id) = self.0.metadata.txn_id {
            write!(f, " (txn_id={txn_id})")?;
        }
        if let Some(attempt_id) = self.0.metadata.attempt_id {
            write!(f, " (attempt_id={attempt_id})")?;
        }
        if !self.0.metadata.table_ids.is_empty() {
            write!(f, " (tables=")?;
            for (i, table_id) in self.0.metadata.table_ids.iter().enumerate() {
                if i > 0 {
                    write!(f, ",")?;
                }
                write!(f, "{table_id}")?;
            }
            write!(f, ")")?;
        }
        if let Some(key) = &self.0.metadata.object_key {
            write!(f, " (object={key})")?;
        }
        Ok(())
    }
}

impl std::error::Error for BrewError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0
            .source
            .as_deref()
            .map(|e| e as &(dyn std::error::Error + 'static))
    }
}

impl From<std::io::Error> for BrewError {
    fn from(err: std::io::Error) -> Self {
        let io_kind = err.kind();
        let kind = match io_kind {
            std::io::ErrorKind::TimedOut => ErrorKind::Timeout,
            std::io::ErrorKind::PermissionDenied => ErrorKind::PermissionDenied,
            std::io::ErrorKind::Interrupted => ErrorKind::Cancelled,
            std::io::ErrorKind::OutOfMemory => ErrorKind::ResourceExhausted,
            std::io::ErrorKind::InvalidData => ErrorKind::Corruption,
            std::io::ErrorKind::InvalidInput => ErrorKind::InvalidInput,
            _ => ErrorKind::IoError,
        };
        let mut brew_err = Self::new(kind, err.to_string());
        brew_err.0.io_error_kind = Some(io_kind);
        brew_err.0.source = Some(Arc::new(err));
        brew_err
    }
}
