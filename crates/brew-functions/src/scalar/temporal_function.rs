//! Temporal definitions bind the session zone without retaining a planner or engine.
use crate::registry::{ScalarFunctionBinding, ScalarFunctionFactory};
use brew_common::{LogicalType, Result, SessionTimeZone};
use brew_expr::function::{FunctionDescriptor, ScalarFunction, Signature};
use brew_vector::Vector;
use std::sync::Arc;
#[derive(Debug)]
pub(crate) struct TemporalDefinition {
    pub name: &'static str,
}
#[derive(Debug)]
struct TemporalFunction {
    name: &'static str,
    returns: LogicalType,
    zone: SessionTimeZone,
    lowering: bool,
}
fn uses_session_zone(name: &str, signature: &Signature) -> bool {
    matches!(name, "timezone" | "make_timestamptz")
        || crate::scalar::pg_format::formats(name)
        || signature.returns == LogicalType::TimestampTz
        || signature.arguments.contains(&LogicalType::TimestampTz)
}

impl TemporalDefinition {
    fn selected(
        &self,
        signature: &Signature,
        zone: SessionTimeZone,
    ) -> Option<ScalarFunctionBinding> {
        if matches!(self.name, "+" | "-" | "*" | "/")
            && crate::scalar::family_signature::temporal(self.name, &signature.arguments).is_none()
        {
            return None;
        }
        if matches!(self.name, "isinf" | "isfinite")
            && !matches!(
                signature.arguments.as_slice(),
                [LogicalType::Date | LogicalType::Timestamp | LogicalType::TimestampTz]
            )
        {
            return None;
        }
        let mut descriptor = match crate::scalar::family_signature::definitions()
            .iter()
            .find(|d| d.name == self.name)
        {
            Some(definition) => definition.descriptor(
                brew_expr::function::FunctionKind::Scalar,
                signature,
                crate::scalar::family_signature::ALIASES,
            ),
            None => FunctionDescriptor::scalar(
                self.name,
                signature.arguments.clone(),
                signature.returns.clone(),
            ),
        };
        descriptor.null_behavior = brew_expr::function::NullBehavior::Strict;
        let zoned = uses_session_zone(self.name, signature);
        let lowering = zone.is_utc() || !zoned;
        if zoned {
            descriptor.volatility = brew_expr::function::Volatility::Stable;
        }
        Some(ScalarFunctionBinding {
            descriptor,
            implementation: Arc::new(TemporalFunction {
                name: self.name,
                returns: signature.returns.clone(),
                zone,
                lowering,
            }),
        })
    }
}
impl ScalarFunctionFactory for TemporalDefinition {
    fn resolve(&self, arguments: &[LogicalType]) -> Result<Option<Signature>> {
        if let Some((arguments, returns)) =
            crate::scalar::family_signature::temporal(self.name, arguments)
        {
            return Ok(Some(Signature { arguments, returns }));
        }
        crate::scalar::family_signature::definitions()
            .iter()
            .position(|d| d.name == self.name)
            .map(|at| crate::scalar::family_signature::definitions()[at].resolve(arguments))
            .transpose()
    }
    fn bind(&self, signature: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        Ok(self.selected(signature, SessionTimeZone::default()))
    }
    fn bind_scoped(
        &self,
        signature: &Signature,
        context: crate::registry::ScalarBindContext<'_>,
    ) -> Result<Option<ScalarFunctionBinding>> {
        // UTC and non-zoned DATE/TIMESTAMP calls are value-only specializations and share the signature cache.
        if context.session.session_time_zone().is_utc() || !uses_session_zone(self.name, signature)
        {
            return Ok(None);
        }

        Ok(self.selected(signature, context.session.session_time_zone()))
    }
}
impl ScalarFunction for TemporalFunction {
    fn evaluate(&self, call: brew_expr::function::ScalarFunctionArgs<'_>) -> Result<Vector> {
        let brew_expr::function::ScalarFunctionArgs { arguments, rows, written, .. } = call;
        if rows == 0 {
            return Vector::from_values(self.returns.clone(), &[]);
        }
        if let Some(answer) =
            crate::scalar::zoned::call_in_time_zone(self.name, arguments, &self.returns, self.zone)
        {
            return answer;
        }
        crate::scalar::temporal::call(self.name, arguments, &self.returns, written)
    }
    fn handles_strict_nulls(&self) -> bool {
        true
    }
    fn supports_compiled_vcall(&self) -> bool {
        true
    }
    fn builtin_lowering(&self) -> Option<&str> {
        self.lowering.then_some(self.name)
    }
}

pub(crate) const NAMES: &[&str] = &[
    "age",
    "date_diff",
    "date_part",
    "date_sub",
    "date_trunc",
    "datediff",
    "datesub",
    "dayname",
    "epoch_ms",
    "epoch_ns",
    "epoch_us",
    "last_day",
    "make_date",
    "make_time",
    "make_timestamp",
    "make_timestamp_ms",
    "make_timestamp_ns",
    "make_timestamptz",
    "monthname",
    "nanosecond",
    "normalized_interval",
    "strftime",
    "strptime",
    "time_bucket",
    "timezone",
    "to_centuries",
    "to_days",
    "to_decades",
    "to_hours",
    "to_microseconds",
    "to_millennia",
    "to_milliseconds",
    "to_minutes",
    "to_months",
    "to_quarters",
    "to_seconds",
    "to_timestamp",
    "to_weeks",
    "to_years",
    "try_strptime",
];
