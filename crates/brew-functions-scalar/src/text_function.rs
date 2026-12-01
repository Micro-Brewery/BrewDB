//! SQL text definitions select their batch evaluator and literal preparation together.
use crate::prepare::Recipe;
use brew_common::{LogicalType, Result, Value};
use brew_expr::{
    FunctionDescriptor, ScalarFunction, ScalarFunctionBinding, ScalarFunctionFactory, Signature,
};
use brew_vector::Vector;
use std::sync::Arc;
#[derive(Debug)]
pub(crate) struct TextDefinition {
    pub name: &'static str,
}
#[derive(Debug)]
struct TextFunction {
    recipe: Recipe,
    returns: LogicalType,
}
impl ScalarFunctionFactory for TextDefinition {
    fn resolve(&self, arguments: &[LogicalType]) -> Result<Option<Signature>> {
        crate::family_signature::definitions()
            .iter()
            .position(|d| d.name == self.name)
            .map(|at| crate::family_signature::resolve(at, arguments))
            .transpose()
    }
    fn bind(&self, signature: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        // These spellings also have nested overloads, which remain with the nested family.
        if matches!(self.name, "length" | "contains" | "repeat" | "||")
            && signature
                .arguments
                .iter()
                .any(|t| matches!(t, LogicalType::List(_) | LogicalType::Array(..)))
        {
            return Ok(None);
        }
        if self.name == "getenv" {
            return Ok(None);
        }
        let mut descriptor = FunctionDescriptor::scalar(
            self.name,
            signature.arguments.clone(),
            signature.returns.clone(),
        );
        if self.name == "error" {
            descriptor.volatility = brew_expr::Volatility::Volatile;
            descriptor.errors = brew_expr::ErrorBehavior::ExecutionOnly;
        }
        if !crate::path::is_path(self.name)
            && !self.name.starts_with("__brew_pg_")
            && !matches!(
                self.name,
                "concat"
                    | "concat_ws"
                    | "string_split"
                    | "str_split"
                    | "string_to_array"
                    | "split"
                    | "string_split_regex"
                    | "str_split_regex"
                    | "regexp_split_to_array"
            )
        {
            descriptor.null_behavior = brew_expr::NullBehavior::Strict;
        }
        Ok(Some(ScalarFunctionBinding {
            descriptor,
            implementation: Arc::new(TextFunction {
                recipe: Recipe::plain(self.name),
                returns: signature.returns.clone(),
            }),
        }))
    }
    fn bind_scoped(
        &self,
        signature: &Signature,
        _context: brew_expr::ScalarBindContext<'_>,
    ) -> Result<Option<ScalarFunctionBinding>> {
        if self.name != "getenv" {
            return Ok(None);
        }
        let mut descriptor = FunctionDescriptor::scalar(
            self.name,
            signature.arguments.clone(),
            signature.returns.clone(),
        );
        descriptor.volatility = brew_expr::Volatility::Volatile;
        descriptor.retry_safe = false;
        descriptor.errors = brew_expr::ErrorBehavior::ExecutionOnly;
        Ok(Some(ScalarFunctionBinding { descriptor, implementation: Arc::new(Environment) }))
    }
}
impl ScalarFunction for TextFunction {
    fn evaluate(&self, arguments: &[&Vector], rows: usize) -> Result<Vector> {
        crate::string::call(&self.recipe, arguments, &self.returns, rows)
    }
    fn prepare(&self, literals: &[Option<Value>]) -> Option<Arc<dyn ScalarFunction>> {
        Some(Arc::new(Self {
            recipe: self.recipe.with_literals(literals)?,
            returns: self.returns.clone(),
        }))
    }
    fn handles_strict_nulls(&self) -> bool {
        true
    }
    fn supports_compiled_vcall(&self) -> bool {
        true
    }
    fn builtin_lowering(&self) -> Option<&str> {
        Some(self.recipe.name())
    }
}
#[derive(Debug)]
struct Environment;
impl ScalarFunction for Environment {
    fn evaluate(&self, arguments: &[&Vector], rows: usize) -> Result<Vector> {
        let values = (0..rows)
            .map(|row| {
                crate::string::value(
                    "getenv",
                    &[arguments[0].try_value_at(row)?],
                    &LogicalType::Varchar,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        Vector::from_values(LogicalType::Varchar, &values)
    }
}

pub(crate) const NAMES: &[&str] = &[
    "!~~",
    "!~~*",
    "^@",
    "ascii",
    "bar",
    "chr",
    "concat",
    "concat_ws",
    "damerau_levenshtein",
    "editdist3",
    "ends_with",
    "error",
    "format",
    "formatReadableDecimalSize",
    "formatReadableSize",
    "format_bytes",
    "getenv",
    "hamming",
    "ilike_escape",
    "instr",
    "jaccard",
    "jaro_similarity",
    "jaro_winkler_similarity",
    "left",
    "left_grapheme",
    "length_grapheme",
    "levenshtein",
    "like_escape",
    "lower",
    "lpad",
    "ltrim",
    "mismatches",
    "nfc_normalize",
    "not_ilike_escape",
    "not_like_escape",
    "ord",
    "overlay",
    "parse_dirname",
    "parse_dirpath",
    "parse_filename",
    "parse_formatted_bytes",
    "parse_path",
    "path_join",
    "position",
    "prefix",
    "printf",
    "regexp_escape",
    "regexp_extract",
    "regexp_extract_all",
    "regexp_full_match",
    "regexp_matches",
    "regexp_replace",
    "regexp_split_to_array",
    "replace",
    "reverse",
    "right",
    "right_grapheme",
    "rpad",
    "rtrim",
    "split",
    "starts_with",
    "str_split",
    "str_split_regex",
    "string_split",
    "string_split_regex",
    "string_to_array",
    "strip_accents",
    "strlen",
    "strpos",
    "substr",
    "substring",
    "substring_grapheme",
    "suffix",
    "translate",
    "trim",
    "unicode",
    "upper",
    "url_decode",
    "url_encode",
    "~~",
    "~~*",
    "~~~",
    "length",
    "contains",
    "repeat",
    "||",
    "__brew_pg_substr",
    "__brew_pg_input_valid",
    "__brew_pg_input_error",
    "__brew_pg_similar_to_escape",
];
