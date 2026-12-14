//! JSON definitions preserve type-aware builders and the session's rendering zone.
use crate::registry::{ScalarFunctionBinding, ScalarFunctionFactory};
use brew_common::{Error, LogicalType, Result, SessionTimeZone, Value};
use brew_expr::function::{FunctionDescriptor, ScalarFunction, Signature};
use brew_vector::{Form, Vector};
use std::sync::Arc;
#[derive(Debug)]
pub(crate) struct JsonDefinition {
    pub name: &'static str,
}
#[derive(Debug)]
struct JsonFunction {
    name: &'static str,
    returns: LogicalType,
    zone: SessionTimeZone,
}
impl JsonDefinition {
    fn selected(&self, signature: &Signature, zone: SessionTimeZone) -> ScalarFunctionBinding {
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
        if signature
            .arguments
            .iter()
            .any(|ty| crate::common::cast::reads_time_zone(ty, &LogicalType::Varchar))
        {
            descriptor.volatility = brew_expr::function::Volatility::Stable;
        }
        ScalarFunctionBinding {
            descriptor,
            implementation: Arc::new(JsonFunction {
                name: self.name,
                returns: signature.returns.clone(),
                zone,
            }),
        }
    }
}
impl ScalarFunctionFactory for JsonDefinition {
    fn resolve(&self, arguments: &[LogicalType]) -> Result<Option<Signature>> {
        crate::scalar::family_signature::definitions()
            .iter()
            .position(|d| d.name == self.name)
            .map(|at| crate::scalar::family_signature::definitions()[at].resolve(arguments))
            .transpose()
    }
    fn resolve_field(
        &self,
        arguments: crate::registry::FunctionBindArgs<'_>,
    ) -> Result<Option<crate::registry::ResolvedSignature>> {
        arguments.validate()?;
        let Some(mut signature) = self.resolve(arguments.types)? else { return Ok(None) };
        if arguments.types.len() == 2 && crate::scalar::json::NAMES.contains(&self.name) {
            signature.returns =
                crate::scalar::return_type::json_path(self.name, arguments, signature.returns)?;
        }
        Ok(Some(crate::registry::ResolvedSignature {
            signature,
            nullability: brew_expr::function::Nullability::Unknown,
        }))
    }
    fn bind(&self, signature: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        Ok(Some(self.selected(signature, SessionTimeZone::default())))
    }
    fn bind_scoped(
        &self,
        signature: &Signature,
        context: crate::registry::ScalarBindContext<'_>,
    ) -> Result<Option<ScalarFunctionBinding>> {
        // UTC is a value-only specialization and may share the signature cache.
        if context.session.session_time_zone().is_utc()
            || (!crate::scalar::json::BUILDERS.contains(&self.name)
                && self.name != crate::scalar::pg_json_build::TIME)
        {
            return Ok(None);
        }

        Ok(Some(self.selected(signature, context.session.session_time_zone())))
    }
}
impl JsonFunction {
    fn value(&self, args: &[Value]) -> Result<Value> {
        if let Some(value) = crate::scalar::json::call(self.name, args, &self.returns)? {
            return Ok(value);
        }
        if let Some(value) = crate::scalar::pg_json::call(self.name, args)? {
            return Ok(value);
        }
        if let Some(value) = crate::scalar::pg_jsonb_subscript::call(self.name, args)? {
            return Ok(value);
        }
        if let Some(value) = crate::scalar::pg_json_build::writer(self.name, args)? {
            return Ok(value);
        }
        if self.name == crate::scalar::pg_json_build::TIME {
            return crate::scalar::pg_json_build::time(args, self.zone);
        }
        Err(Error::internal(format!("unrecognized JSON definition {}", self.name)))
    }
}
impl ScalarFunction for JsonFunction {
    fn evaluate(&self, call: brew_expr::function::ScalarFunctionArgs<'_>) -> Result<Vector> {
        let args = call.arguments;
        let rows = call.rows;
        if rows == 0 {
            return Vector::from_values(self.returns.clone(), &[]);
        }
        if let Some(answer) = crate::scalar::json::build_vectors(self.name, args, Some(self.zone)) {
            let answer = answer?;
            return if args.is_empty() {
                Ok(Vector::constant(self.returns.clone(), answer.try_value_at(0)?, rows))
            } else {
                Ok(answer)
            };
        }
        let constant = args.iter().all(|a| a.form() == Form::Constant);
        if !constant {
            let left = args.first().map_or(Form::Flat, |a| a.form());
            crate::common::fallback::record(
                crate::common::fallback::Kernel::Scalar,
                left,
                args.get(1).map_or(left, |a| a.form()),
            );
        }
        let mut values = Vec::with_capacity(if constant { 1 } else { rows });
        let mut operands = Vec::with_capacity(args.len());
        // row at a time: preserve the counted value fallback for unspecialized layouts.
        for row in 0..if constant { 1 } else { rows } {
            operands.clear();
            for a in args {
                operands.push(a.try_value_at(row)?);
            }
            values.push(self.value(&operands)?);
        }
        if constant {
            Ok(Vector::constant(self.returns.clone(), values.remove(0), rows))
        } else {
            Vector::from_values(self.returns.clone(), &values)
        }
    }
    fn handles_strict_nulls(&self) -> bool {
        true
    }
    fn builtin_lowering(&self) -> Option<&str> {
        (!crate::scalar::json::BUILDERS.contains(&self.name)
            && self.name != crate::scalar::pg_json_build::TIME)
            .then_some(self.name)
    }
    fn supports_compiled_vcall(&self) -> bool {
        true
    }
}

pub(crate) const NAMES: &[&str] = &[
    "->>",
    "array_to_json",
    "from_json",
    "from_json_strict",
    "json",
    "json_array",
    "json_array_length",
    "json_contains",
    "json_deep_merge",
    "json_exists",
    "json_extract",
    "json_extract_path",
    "json_extract_path_text",
    "json_extract_string",
    "json_insert",
    "json_keys",
    "json_merge_patch",
    "json_merge_patch_diff",
    "json_normalize",
    "json_object",
    "json_pretty",
    "json_quote",
    "json_remove",
    "json_replace",
    "json_set",
    "json_strip_nulls",
    "json_structure",
    "json_transform",
    "json_transform_strict",
    "json_type",
    "json_valid",
    "json_value",
    "row_to_json",
    "to_json",
];
