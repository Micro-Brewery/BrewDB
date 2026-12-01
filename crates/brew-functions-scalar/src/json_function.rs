//! JSON definitions preserve type-aware builders and the session's rendering zone.
use brew_common::{Error, LogicalType, Result, SessionTimeZone, Value};
use brew_expr::function::{
    FunctionDescriptor, ScalarFunction, ScalarFunctionBinding, ScalarFunctionFactory, Signature,
};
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
        let mut descriptor = FunctionDescriptor::scalar(
            self.name,
            signature.arguments.clone(),
            signature.returns.clone(),
        );
        descriptor.aliases = crate::family_signature::ALIASES
            .iter()
            .filter(|(_, name)| *name == self.name)
            .map(|(alias, _)| (*alias).to_owned())
            .collect();
        if signature
            .arguments
            .iter()
            .any(|ty| brew_functions_common::cast::reads_time_zone(ty, &LogicalType::Varchar))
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
        crate::family_signature::definitions()
            .iter()
            .position(|d| d.name == self.name)
            .map(|at| crate::family_signature::resolve(at, arguments))
            .transpose()
    }
    fn bind(&self, signature: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        Ok(Some(self.selected(signature, SessionTimeZone::default())))
    }
    fn bind_scoped(
        &self,
        signature: &Signature,
        context: brew_expr::function::ScalarBindContext<'_>,
    ) -> Result<Option<ScalarFunctionBinding>> {
        // UTC is a value-only specialization and may share the signature cache.
        if context.session.session_time_zone().is_utc()
            || (!crate::json::BUILDERS.contains(&self.name)
                && self.name != crate::pgjsonbuild::TIME)
        {
            return Ok(None);
        }

        Ok(Some(self.selected(signature, context.session.session_time_zone())))
    }
}
impl JsonFunction {
    fn value(&self, args: &[Value]) -> Result<Value> {
        if let Some(value) = crate::json::call(self.name, args, &self.returns)? {
            return Ok(value);
        }
        if let Some(value) = crate::pgjson::call(self.name, args)? {
            return Ok(value);
        }
        if let Some(value) = crate::pgjsonbsubs::call(self.name, args)? {
            return Ok(value);
        }
        if let Some(value) = crate::pgjsonbuild::writer(self.name, args)? {
            return Ok(value);
        }
        if self.name == crate::pgjsonbuild::TIME {
            return crate::pgjsonbuild::time(args, self.zone);
        }
        Err(Error::internal(format!("unrecognized JSON definition {}", self.name)))
    }
}
impl ScalarFunction for JsonFunction {
    fn evaluate(&self, args: &[&Vector], rows: usize) -> Result<Vector> {
        if rows == 0 {
            return Vector::from_values(self.returns.clone(), &[]);
        }
        if let Some(answer) = crate::json::build_vectors(self.name, args, Some(self.zone)) {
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
            brew_functions_common::fallback::record(
                brew_functions_common::fallback::Kernel::Scalar,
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
        (!crate::json::BUILDERS.contains(&self.name) && self.name != crate::pgjsonbuild::TIME)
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
