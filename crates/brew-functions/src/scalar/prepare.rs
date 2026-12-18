//! The half of a scalar call that depends on the query rather than on the chunk.
//!
//! A kernel is handed a vector and a function name and works out everything else from scratch. Most
//! of what it works out is the same on every chunk, because it comes from a literal the user wrote:
//! the pattern of a `LIKE`, the pattern and the options of a regular expression, the part a
//! `date_part` reads. A pipeline over `hits` runs a hundred thousand chunks, so anything decided
//! per chunk is decided a hundred thousand times for one query, and compiling a regular expression
//! is not a cheap thing to do a hundred thousand times.
//!
//! A [`Recipe`] is that work done once. The caller that builds a pipeline knows which arguments are
//! literals, because it has the plan in front of it, so it hands them here and gets back a call it
//! can run per chunk with the deciding already finished.
//!
//! # Why this is not a cache
//!
//! A cache keyed on the pattern would also compile once, and it would cost a hash and a lock on
//! every chunk to find out that nothing changed, and it would be wrong the first time somebody runs
//! two pipelines that use two patterns on two threads with a cache of one entry. The information is
//! already sitting in the plan. Reading it there is both cheaper and simpler than rediscovering it.
//!
//! # Adding one
//!
//! The `Hoisted` enum is the list of what has been lifted so far, and it is deliberately short. A
//! function earns a variant when the work it repeats per chunk is worth more than the branch that
//! asks whether it was hoisted, which in practice means the function compiles something. The rule a
//! new variant has to keep is that hoisting changes nothing a query can see: a literal that does not
//! compile stays unhoisted rather than failing here, so the error still comes out of the chunk that
//! reaches it and reads exactly as it did before.

use brew_common::Value;

use crate::scalar::string as scalar;
use crate::scalar::{pg_regexp, regexp};

/// A scalar call with whatever does not change from chunk to chunk already worked out.
///
/// Build one with [`Recipe::new`] when the pipeline is built, then run it per chunk with
/// [`call_prepared`](crate::scalar::string::call).
#[derive(Debug)]
pub struct Recipe {
    /// The resolved function name, so a caller carries one thing rather than two.
    name: String,
    hoisted: Hoisted,
}

/// What a recipe managed to lift out of the per chunk path.
#[derive(Debug)]
pub enum Hoisted {
    /// Nothing, either because this function has no prepare step or because the argument that would
    /// drive it is not a literal. The kernel does what it always did, which for the functions below
    /// means deciding per chunk and for everything else means there was never anything to decide.
    Nothing,
    /// A compiled `LIKE` pattern, already folded to lower case where the spelling folds case.
    Like(scalar::Like),
    /// A compiled regular expression, with the replacement taken apart and the options read.
    ///
    /// Boxed because it is several times the size of the other variants and one function node in
    /// four hundred is a regular expression.
    Regexp(Box<regexp::Call>),
    /// A compiled regular expression of a PostgreSQL session, with its flags read.
    PgRegexp(Box<pg_regexp::Call>),
}

impl Recipe {
    /// What this call can work out from the arguments that are literals.
    ///
    /// `literals` holds one entry per argument, which is the value where the argument is a literal
    /// and `None` where it is anything else. An argument that is a literal in the plan arrives as a
    /// constant vector holding that value on every chunk, so what is read here is what the kernel
    /// would have read per chunk.
    #[must_use]
    pub fn new(name: &str, literals: &[Option<Value>]) -> Self {
        let hoisted = scalar::hoist(name, literals).unwrap_or(Hoisted::Nothing);
        Self { name: name.to_owned(), hoisted }
    }

    /// Reuse the bound call when literals provide no preparation state.
    pub(crate) fn with_literals(&self, literals: &[Option<Value>]) -> Option<Self> {
        Some(Self { name: self.name.clone(), hoisted: scalar::hoist(&self.name, literals)? })
    }

    /// A call with nothing hoisted, for a caller with no plan to read literals out of.
    #[must_use]
    pub fn plain(name: &str) -> Self {
        Self { name: name.to_owned(), hoisted: Hoisted::Nothing }
    }

    /// The function this calls.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Whether anything was lifted out of the per chunk path.
    ///
    /// The answer a query gives is the same either way, which is the whole point, so this is what a
    /// test has to look at to say the lifting happened at all.
    #[must_use]
    pub fn hoists(&self) -> bool {
        !matches!(self.hoisted, Hoisted::Nothing)
    }

    /// What was lifted, for the kernels that look.
    pub fn hoisted(&self) -> &Hoisted {
        &self.hoisted
    }
}

impl Hoisted {
    /// The compiled `LIKE`, or `None` when this call has none and the kernel should compile its own.
    pub fn like(&self) -> Option<&scalar::Like> {
        match self {
            Self::Like(like) => Some(like),
            _ => None,
        }
    }

    /// The compiled regular expression, or `None` for the same reason.
    pub fn regexp(&self) -> Option<&regexp::Call> {
        match self {
            Self::Regexp(call) => Some(call),
            _ => None,
        }
    }

    pub fn pg_regexp(&self) -> Option<&pg_regexp::Call> {
        match self {
            Self::PgRegexp(call) => Some(call),
            _ => None,
        }
    }
}

impl brew_expr::function::ScalarFunction for Recipe {
    fn supports_read_ahead(
        &self,
        inputs: &[&brew_common::LogicalType],
        returns: &brew_common::LogicalType,
    ) -> bool {
        use brew_common::LogicalType::{BigInt, Integer, SmallInt, Varchar};
        // PostgreSQL integer narrowing goes through postgres_number, not
        // the ordinary cast step. Its range check depends only on this row.
        if self.name() == "__brew_pg_number" {
            return matches!(
                (inputs, returns),
                ([BigInt], Integer | SmallInt) | ([Integer], SmallInt)
            );
        }
        // Hoisting validated the exact literal pattern, flags and collation.
        // ReplaceAt has additional per-row start and occurrence checks.
        self.name() == pg_regexp::Function::Replace.kernel()
            && self.hoisted.pg_regexp().is_some()
            && inputs == [&Varchar, &Varchar, &Varchar, &Varchar, &BigInt]
            && *returns == Varchar
    }

    fn builtin_lowering(&self) -> Option<&str> {
        Some(self.name())
    }
    fn evaluate(
        &self,
        call: brew_expr::function::ScalarFunctionArgs<'_>,
    ) -> brew_common::Result<brew_vector::Vector> {
        use crate::scalar::{dispatch, zoned};
        let ty = call.return_field.logical_type;
        if call.arguments.is_empty() && dispatch::needs_rows(self.name()) {
            return dispatch::call_rows(self.name(), ty, call.rows);
        }
        if let Some(answer) =
            zoned::call_in_time_zone(self.name(), call.arguments, ty, call.time_zone)
        {
            return answer;
        }
        dispatch::call_prepared(self, call.arguments, ty, call.written)
    }
}

#[cfg(test)]
mod tests {
    use brew_common::Value;

    use super::Recipe;

    fn text(spelling: &str) -> Option<Value> {
        Some(Value::Varchar(spelling.to_owned()))
    }

    #[test]
    fn pg_replace_read_ahead_requires_valid_prepared_arguments() {
        use crate::scalar::pg_regexp::Function;
        use brew_common::LogicalType::{BigInt, Integer, Varchar};
        use brew_expr::function::ScalarFunction;
        let call = |pattern, flags, oid| {
            Recipe::new(
                Function::Replace.kernel(),
                &[None, pattern, text("x"), flags, Some(Value::BigInt(oid))],
            )
        };
        let inputs = [&Varchar, &Varchar, &Varchar, &Varchar, &BigInt];
        let prepared = call(text("[0-9]+"), text(""), 950);
        assert!(prepared.supports_read_ahead(&inputs, &Varchar));
        assert!(!prepared.supports_read_ahead(&inputs, &Integer));
        assert!(!prepared.supports_read_ahead(&inputs[..4], &Varchar));
        for other in [
            call(None, text(""), 950),
            call(Some(Value::Null), text(""), 950),
            call(text("["), text(""), 950),
            call(text("x"), None, 950),
            call(text("x"), text("!"), 950),
            call(text("x"), text(""), -1),
            Recipe::new("regexp_replace", &[None, text("x"), text("y")]),
        ] {
            assert!(!other.supports_read_ahead(&inputs, &Varchar));
        }
    }

    #[test]
    fn a_like_against_a_literal_pattern_is_compiled_here() {
        let recipe = Recipe::new("~~", &[None, text("%google%")]);
        assert!(recipe.hoisted().like().is_some());
        assert_eq!(recipe.name(), "~~");
    }

    #[test]
    fn a_pattern_that_is_not_a_literal_is_left_to_the_chunk() {
        // Legal SQL and vanishingly rare, and the point is that it still runs. The per chunk path
        // reads the pattern off the vector, and where the vector is not constant either it falls
        // all the way through to the row at a time loop and counts itself there.
        assert!(Recipe::new("~~", &[None, None]).hoisted().like().is_none());
    }

    #[test]
    fn a_regular_expression_against_a_literal_pattern_is_compiled_here() {
        let recipe = Recipe::new("regexp_matches", &[None, text("^a.*z$")]);
        assert!(recipe.hoisted().regexp().is_some());
    }

    #[test]
    fn a_pattern_that_does_not_compile_is_left_to_the_chunk() {
        // The one rule a prepare step has to keep. Compiling early must not move an error earlier,
        // because a query that raises while a pipeline is being built raises before the rows it
        // would have raised on, and in the case of a pattern under a `CASE` arm it raises on rows
        // that were never going to reach it.
        let recipe = Recipe::new("regexp_matches", &[None, text("a(")]);
        assert!(recipe.hoisted().regexp().is_none());
    }

    #[test]
    fn a_function_with_nothing_to_lift_lifts_nothing() {
        let recipe = Recipe::new("upper", &[None]);
        assert!(recipe.hoisted().like().is_none());
        assert!(recipe.hoisted().regexp().is_none());
    }

    #[test]
    fn a_plain_recipe_is_the_name_and_no_more() {
        let recipe = Recipe::plain("~~");
        assert_eq!(recipe.name(), "~~");
        assert!(recipe.hoisted().like().is_none());
    }
}
