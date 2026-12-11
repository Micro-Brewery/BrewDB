//! A complete nested definition selects its signature, semantic contract and batch implementation.
use crate::nested::aggregate::ListAggregate;
use brew_common::{LogicalType, Result};
use brew_expr::function::{
    FunctionDescriptor, NullBehavior, ScalarFunction, ScalarFunctionBinding, ScalarFunctionFactory,
    Signature,
};
use brew_vector::Vector;
use std::sync::Arc;
#[derive(Debug)]
pub(crate) struct Definition {
    pub name: &'static str,
    pub signature: Option<usize>,
    pub text: Option<Arc<dyn ScalarFunctionFactory>>,
    pub aggregate: Option<Arc<dyn ListAggregate>>,
}
#[derive(Debug)]
struct Function {
    name: &'static str,
    returns: LogicalType,
    aggregate: Option<Arc<dyn ListAggregate>>,
}
pub(crate) fn shared_text(name: &str) -> bool {
    matches!(name, "length" | "contains" | "repeat" | "||")
}
impl ScalarFunctionFactory for Definition {
    fn resolve(&self, arguments: &[LogicalType]) -> Result<Option<Signature>> {
        match self.signature {
            Some(at) => crate::nested::signature::definitions()[at].resolve(arguments).map(Some),
            None => crate::nested::map_signature::resolve(self.name, arguments),
        }
    }
    fn bind(&self, signature: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        if shared_text(self.name)
            && !signature
                .arguments
                .iter()
                .any(|t| matches!(t, LogicalType::List(_) | LogicalType::Array(..)))
        {
            let mut selected = self.text.as_ref().map_or(Ok(None), |text| text.bind(signature))?;
            if let Some(binding) = &mut selected {
                binding.descriptor.aliases = brew_expr::function::function_aliases(
                    self.name,
                    crate::nested::signature::ALIASES,
                );
            }
            return Ok(selected);
        }
        if let Some(at) = self.signature {
            let resolved = crate::nested::signature::resolve(at, &signature.arguments)?;
            if resolved != *signature {
                return Ok(None);
            }
        }
        if (self.name.starts_with("map") || self.name == "cardinality")
            && crate::nested::map_signature::resolve(self.name, &signature.arguments)?.as_ref()
                != Some(signature)
        {
            return Ok(None);
        }
        let mut descriptor = match self.signature {
            Some(at) => crate::nested::signature::definitions()[at].descriptor(
                brew_expr::function::FunctionKind::Scalar,
                signature,
                crate::nested::signature::ALIASES,
            ),
            None => FunctionDescriptor::scalar(
                self.name,
                signature.arguments.clone(),
                signature.returns.clone(),
            ),
        };
        if !matches!(
            self.name,
            "list_value"
                | "array_value"
                | "list_concat"
                | "list_position"
                | "list_resize"
                | "list_intersect"
                | "map_extract"
                | "map_concat"
                | "struct_pack"
                | "struct_insert"
                | "struct_update"
                | "struct_concat"
                | "struct_position"
                | "list_zip"
                | "union_value"
                | "variant_typeof"
        ) {
            descriptor.null_behavior = NullBehavior::Strict;
        }
        let name = if self.name == "contains" { "list_contains" } else { self.name };
        Ok(Some(ScalarFunctionBinding {
            descriptor,
            implementation: Arc::new(Function {
                name,
                returns: signature.returns.clone(),
                aggregate: self.aggregate.clone(),
            }),
        }))
    }
}
impl ScalarFunction for Function {
    fn evaluate(&self, call: brew_expr::function::ScalarFunctionArgs<'_>) -> Result<Vector> {
        let args = call.arguments;
        let rows = call.rows;
        crate::nested::batch::call(self.name, args, &self.returns, rows, self.aggregate.as_deref())
    }
    fn handles_strict_nulls(&self) -> bool {
        true
    }
    fn supports_compiled_vcall(&self) -> bool {
        true
    }
    fn builtin_lowering(&self) -> Option<&str> {
        Some(self.name)
    }
}
