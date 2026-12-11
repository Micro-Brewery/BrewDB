//! Aggregate and window function binding.

use super::*;

impl<'a> Binder<'a> {
    /// Binds a `FILTER (WHERE ...)` predicate, or says there was none.
    ///
    /// The predicate is a condition over the input rows and not over the answer, so it is bound in
    /// the scope the arguments are bound in, and it is cast to `BOOLEAN` the way a `WHERE` is:
    /// `FILTER (WHERE i)` over an integer column is a filter on whether the integer is not zero.
    /// PostgreSQL casts no condition, so a PostgreSQL session reads it as any other condition.
    pub(super) fn bind_filter(
        &mut self,
        ast: &Ast,
        filter: ast::ExprRef,
        scope: &Scope,
    ) -> Result<Option<ExprRef>> {
        if filter == NONE {
            return Ok(None);
        }
        let bound = self.bind_expr(ast, filter, scope)?;
        if self.semantics.condition_types() == ConditionTypes::Postgres {
            return Ok(Some(self.as_boolean(ast, filter, bound, "FILTER")?));
        }
        Ok(Some(self.checked_cast_to(bound, &LogicalType::Boolean, false)?))
    }

    /// Binds an aggregate call, records it, and hands back a reference to where its result lands.
    ///
    /// An aggregate inside a lambda's body is computed over the rows and not over the elements,
    /// so its arguments cannot see the lambda's parameters. See `crate::bind::lambda`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn bind_aggregate(
        &mut self,
        ast: &Ast,
        name: &str,
        args: &[ast::ExprRef],
        distinct: bool,
        filter: ast::ExprRef,
        sorted: &[ast::OrderItem],
        scope: &Scope,
    ) -> Result<ExprRef> {
        if self.trying {
            return Err(Error::binder("aggregates are not allowed inside the TRY expression"));
        }
        let frames = std::mem::take(&mut self.lambda_frames);
        let call = AggregateCall { name, args, distinct, filter, sorted };
        let bound = self.bind_aggregate_over_rows(ast, &call, scope);
        self.lambda_frames = frames;
        bound
    }

    pub(super) fn bind_aggregate_over_rows(
        &mut self,
        ast: &Ast,
        written: &AggregateCall<'_>,
        scope: &Scope,
    ) -> Result<ExprRef> {
        let filter = written.filter;
        let exporting = std::mem::take(&mut self.exporting);
        self.aggregate_allowed()?;
        // The predicate goes first, which is the order the messages come out in upstream: a call
        // whose argument and whose filter both name columns that are not there is refused over the
        // filter. It is bound as if it were inside the call, so an aggregate in it is caught, and a
        // window in it is refused with the words a window inside an aggregate is refused with.
        let filter = self.aggregate_filter(ast, filter, scope)?;
        self.bind_aggregate_after_filter(ast, written, filter, exporting, scope)
    }

    /// Refuses an aggregate where the query cannot compute one: inside another aggregate, inside a
    /// `FILTER`, or in a clause that is evaluated before the rows are grouped.
    pub(crate) fn aggregate_allowed(&self) -> Result<()> {
        if self.in_filter {
            return Err(Error::binder("aggregate functions are not allowed in FILTER")
                .state(SqlState::GROUPING_ERROR));
        }
        if self.in_aggregate && self.folding {
            return Err(Error::binder("Aggregate functions are not supported here"));
        }
        if self.in_aggregate {
            return Err(Error::binder("aggregate function calls cannot be nested")
                .state(SqlState::GROUPING_ERROR));
        }
        if self.aggregation.is_none() {
            let clause = pin_clause(self.clause);
            let error = Error::binder(format!("{clause} cannot contain aggregates!"))
                .state(SqlState::GROUPING_ERROR);
            return Err(match postgres_clause(self.clause) {
                Some(place) => error.pg(format!("aggregate functions are not allowed in {place}")),
                None => error,
            });
        }
        Ok(())
    }

    /// The `FILTER` of an aggregate call, bound as if it were inside the call.
    pub(crate) fn aggregate_filter(
        &mut self,
        ast: &Ast,
        filter: ast::ExprRef,
        scope: &Scope,
    ) -> Result<Option<ExprRef>> {
        self.in_aggregate = true;
        self.in_filter = true;
        let filter = self.bind_filter(ast, filter, scope);
        self.in_filter = false;
        self.in_aggregate = false;
        filter
    }

    pub(super) fn bind_aggregate_after_filter(
        &mut self,
        ast: &Ast,
        written: &AggregateCall<'_>,
        filter: Option<ExprRef>,
        exporting: bool,
        scope: &Scope,
    ) -> Result<ExprRef> {
        let AggregateCall { name, args, distinct, sorted, .. } = *written;
        // The ordered-set aggregates take the value they read from their `ORDER BY` when the call
        // does not write it, which is what `percentile_cont(0.5) WITHIN GROUP (ORDER BY x)` is
        // parsed into, and a descending order counts their fractions from the top.
        let (ordered_set, taken) = ordered_set(name, args.len(), sorted);
        let injected = sorted.iter().map(|item| item.expr).take(usize::from(taken));
        let args: Vec<ast::ExprRef> = injected.chain(args.iter().copied()).collect();

        self.in_aggregate = true;
        let mut bound = Vec::with_capacity(args.len());
        let mut failure = None;
        let written_keys = sorted.iter().map(|item| item.expr);
        for (at, arg) in args.iter().copied().chain(written_keys).enumerate() {
            let expr = if at < args.len() {
                self.bind_counted(ast, name, &args, arg, scope)
            } else {
                self.bind_expr(ast, arg, scope)
            };
            match expr {
                Ok(expr) => bound.push(expr),
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        self.in_aggregate = false;
        if let Some(error) = failure {
            return Err(error);
        }
        let keys = bound.split_off(args.len());
        let mut resolved = Vec::with_capacity(sorted.len());
        for (&key, &item) in keys.iter().zip(sorted) {
            let ty = self.plan.expr_type(key).clone();
            resolved.push(self.sort_operators(ast, item, &ty)?);
        }
        let sorted = &resolved[..];
        let from_top = ordered_set && sorted.len() == 1 && self.descending(sorted[0].order);
        // A distinct aggregate sees each value once, and a key that is not one of the values would
        // have more than one of them to sort that value by.
        if distinct && !keys.iter().all(|&key| bound.iter().any(|&arg| self.same_expr(arg, key))) {
            return Err(Error::binder(
                "In a DISTINCT aggregate, ORDER BY expressions must appear in the argument list",
            ));
        }
        if distinct {
            self.distinct_aggregate_operators(ast, &args, &bound)?;
        }

        // `min` and `max` of a parameter of no type read `text` in PostgreSQL.
        if self.semantics.unknown_types() == UnknownTypes::Postgres
            && matches!(name.to_ascii_lowercase().as_str(), "min" | "max")
            && let [only] = bound[..]
            && self.is_placeholder(only)
        {
            bound[0] = self.cast_to(only, &LogicalType::Varchar);
        }
        if self.semantics.unknown_types() == UnknownTypes::Postgres {
            self.pg_aggregate_unknowns(ast, name, &args, &mut bound)?;
        }
        let types: Vec<LogicalType> =
            bound.iter().map(|&arg| self.plan.expr_type(arg).clone()).collect();
        let mut resolved = resolve(name, &types)?;
        if !exporting {
            resolved = self.spread_as_postgres(resolved, &types);
        }
        // The separator is read once per group and not once per row, so the pin wants it to be the
        // same on every row and says so in these words.
        if resolved.name == "string_agg"
            && bound.len() == 2
            && !matches!(fold::value_of(&self.plan, bound[1]), Ok(Some(_)))
        {
            return Err(Error::binder(
                "The \"separator\" argument in function \"string_agg\" must be a constant expression",
            ));
        }
        if matches!(resolved.name, "quantile_cont" | "quantile_disc") {
            let ordered = ordered_set && sorted.len() == 1;
            bound[1] = self.quantile_fraction(resolved.name, bound[1], ordered, from_top)?;
        }
        if resolved.name == "approx_quantile" {
            self.digest_arguments(&bound)?;
        }
        if resolved.name == "reservoir_quantile" {
            self.reservoir_arguments(&bound)?;
        }
        if resolved.name == "approx_top_k" {
            self.top_k_argument(&bound)?;
        }
        if resolved.name == "combine_aggr" {
            crate::bind::state::merged_argument(self.plan.expr_type(bound[0]))?;
        }
        let mut cast = Vec::with_capacity(bound.len());
        for (arg, wanted) in bound.iter().zip(&resolved.arguments) {
            cast.push(self.checked_cast_to(*arg, wanted, false)?);
        }
        if resolved.name == "lttb" {
            self.lttb_points(cast[2])?;
        }
        let called = top_values(resolved.name, &mut cast);
        let given = cast.len();
        // An ordered call sorts an enum by where its labels were declared, as `ORDER BY` does.
        let keys: Vec<ExprRef> = if exporting {
            keys
        } else {
            keys.into_iter().map(|key| self.by_position(key)).collect()
        };
        let (mut name, order) = self.ordered_aggregate(called, sorted, &keys, &mut cast, exporting);
        let unordered = order.is_empty();
        // An enum orders by where its labels were declared and not by how they are spelled, and the
        // `arg_min` family answers its first argument, so the second can be weighed by its code.
        if called.starts_with("arg_") && given > 1 && !exporting {
            cast[1] = self.by_position(cast[1]);
        }
        let mut ty = resolved.returns;
        // An exported state is typed with the call it came from, so that `finalize` and `combine`
        // know what to read it back into, and the name says so, which keeps the executor's paths
        // for a plain `sum` or `count` away from a call that answers with something else.
        if exporting {
            let mut columns: Vec<LogicalType> =
                cast.iter().map(|&arg| self.plan.expr_type(arg).clone()).collect();
            let arguments = columns[..given].to_vec();
            // An ordered call keeps its rows until the end whatever the aggregate is, so its state
            // is those rows, though the aggregate still has to be one that has a state at all.
            let mut layout =
                brew_functions::aggregate::state_layout(resolved.name, &arguments, &ty)?;
            if !order.is_empty() {
                layout = brew_functions::aggregate::ordered_layout(&columns);
            }
            columns.truncate(given);
            let from = brew_functions::aggregate::state_constants(resolved.name);
            let mut constants = Vec::with_capacity(given);
            for (at, &arg) in cast[..given].iter().enumerate() {
                constants.push(if at >= from { fold::value_of(&self.plan, arg)? } else { None });
            }
            ty = LogicalType::aggregate_state(resolved.name, columns, ty, layout, constants, order);
            name.push_str(brew_functions::aggregate::EXPORTED);
        }
        // PostgreSQL takes the mean of an integer or a decimal as a `numeric`: `int8_avg` and
        // `numeric_avg` divide the exact sum by the count with `numeric_div`. The sum and the count
        // keep the fast paths that the executor has for them, where a mean as a `numeric` would not.
        let exact = |ty: &LogicalType| ty.is_integer() || matches!(ty, LogicalType::Decimal { .. });
        let postgres = self.semantics.aggregate_types() == AggregateTypes::Postgres;
        if postgres
            && !exporting
            && resolved.name == "avg"
            && unordered
            && let [argument] = bound[..]
            && exact(self.plan.expr_type(argument))
        {
            let summed = resolve("sum", &types)?;
            let argument = self.checked_cast_to(argument, &summed.arguments[0], false)?;
            let total =
                self.aggregate_call("sum", &[argument], distinct, filter, summed.returns)?;
            let count =
                self.aggregate_call("count", &[argument], distinct, filter, LogicalType::BigInt)?;
            let total = self.cast_to(total, &LogicalType::Numeric);
            // A group with no values has a null sum and a count of zero, and its mean is null.
            let count = self.cast_to(count, &LogicalType::Numeric);
            let count = self.zero_to_null(count);
            return self.call("/", vec![total, count]);
        }
        let column = self.aggregate_call(&name, &cast, distinct, filter, ty)?;
        if exporting {
            return Ok(column);
        }
        Ok(self.typed_as_postgres(resolved.name, &types, column))
    }

    /// The variance family with the types PostgreSQL gives it, over a group or over a window.
    /// PostgreSQL keeps `var_pop`, `var_samp`, `stddev_pop` and `stddev_samp` of an exact type in
    /// exact `numeric` sums and answers a `numeric`, and of a `real` or a `double precision` in the
    /// state of `float8_accum` and answers a `double precision`, where the pin answers a DOUBLE
    /// from a Welford state for both. The calls take the names of PostgreSQL's final functions,
    /// which are the states of [`brew_functions::kernels`] that keep them. `corr`, the covariances and the
    /// `regr_*` family keep the state of `float8_regr_accum` under the names of their final
    /// functions too, which answers null for a constant column where the pin answers NaN. Any
    /// other call is as resolved.
    pub(super) fn spread_as_postgres(&self, resolved: Resolved, types: &[LogicalType]) -> Resolved {
        if self.semantics.aggregate_types() != AggregateTypes::Postgres {
            return resolved;
        }
        let paired = match resolved.name {
            "corr" => Some("float8_corr"),
            "covar_pop" => Some("float8_covar_pop"),
            "covar_samp" => Some("float8_covar_samp"),
            "regr_avgx" => Some("float8_regr_avgx"),
            "regr_avgy" => Some("float8_regr_avgy"),
            "regr_intercept" => Some("float8_regr_intercept"),
            "regr_r2" => Some("float8_regr_r2"),
            "regr_slope" => Some("float8_regr_slope"),
            "regr_sxx" => Some("float8_regr_sxx"),
            "regr_sxy" => Some("float8_regr_sxy"),
            "regr_syy" => Some("float8_regr_syy"),
            _ => None,
        };
        if let Some(name) = paired {
            return Resolved { name, ..resolved };
        }
        // PostgreSQL reads the delimiter on each row, and it joins a `bytea` into a `bytea`.
        if let ("string_agg", [value, _]) = (resolved.name, types) {
            let (name, ty) = match value {
                LogicalType::Blob => ("bytea_string_agg_finalfn", LogicalType::Blob),
                _ => ("string_agg_finalfn", LogicalType::Varchar),
            };
            let arguments = vec![ty.clone(), ty.clone()];
            return Resolved { name, arguments, returns: ty, ..resolved };
        }
        let ([argument], [_]) = (types, &resolved.arguments[..]) else { return resolved };
        let (argument, returns) = match argument {
            // An exact state reads the integers that fit an `i128` as they are.
            LogicalType::HugeInt | LogicalType::UHugeInt => {
                (LogicalType::Numeric, LogicalType::Numeric)
            }
            exact if exact.is_integer() => (exact.clone(), LogicalType::Numeric),
            LogicalType::Decimal { .. } | LogicalType::Numeric => {
                (argument.clone(), LogicalType::Numeric)
            }
            LogicalType::Float | LogicalType::Double => (LogicalType::Double, LogicalType::Double),
            _ => return resolved,
        };
        let exact = returns == LogicalType::Numeric;
        let name = match (resolved.name, exact) {
            ("var_pop", true) => "numeric_var_pop",
            ("var_samp", true) => "numeric_var_samp",
            ("stddev_pop", true) => "numeric_stddev_pop",
            ("stddev_samp", true) => "numeric_stddev_samp",
            ("var_pop", false) => "float8_var_pop",
            ("var_samp", false) => "float8_var_samp",
            ("stddev_pop", false) => "float8_stddev_pop",
            ("stddev_samp", false) => "float8_stddev_samp",
            _ => return resolved,
        };
        Resolved { name, arguments: vec![argument], returns, ..resolved }
    }

    /// A call with the type PostgreSQL gives it, over a group or over a window. PostgreSQL sums an
    /// `int2` or an `int4` into an `int8` and a `float4` into a `float4`, where the pin sums them
    /// into a HUGEINT and a DOUBLE, and its `ntile` is an `int4` where the pin's is a BIGINT. Any
    /// other call is the column as it is.
    pub(super) fn typed_as_postgres(&mut self, name: &str, types: &[LogicalType], column: ExprRef) -> ExprRef {
        if self.semantics.aggregate_types() != AggregateTypes::Postgres {
            return column;
        }
        if name == "ntile" {
            return self.cast_to(column, &LogicalType::Integer);
        }
        if name != "sum" {
            return column;
        }
        match types.first() {
            Some(LogicalType::TinyInt | LogicalType::SmallInt | LogicalType::Integer) => {
                self.cast_to(column, &LogicalType::BigInt)
            }
            Some(LogicalType::Float) => self.cast_to(column, &LogicalType::Float),
            _ => column,
        }
    }

    /// The column of the aggregate output that holds the call `name` over `args`. Two identical
    /// aggregates are one column of the aggregate's output, so `SELECT sum(x), sum(x) / count(*)`
    /// computes one sum, not two.
    pub(crate) fn aggregate_call(
        &mut self,
        name: &str,
        args: &[ExprRef],
        distinct: bool,
        filter: Option<ExprRef>,
        ty: LogicalType,
    ) -> Result<ExprRef> {
        let name = self.aggregate_name(name, args, &ty)?;
        let args = self.plan.add_expr_list(args);
        let call = self.plan.add_expression(
            AggregateExpr { name, args, distinct, filter },
            ty.clone(),
        );
        let existing = self.aggregation.as_ref().map(|held| held.aggregates.clone());
        let existing = existing.unwrap_or_default();
        let at = match existing.iter().position(|&held| self.same_expr(held, call)) {
            Some(at) => at,
            None => {
                let aggregation = self.aggregation.as_mut().expect("checked by the caller");
                aggregation.aggregates.push(call);
                aggregation.aggregates.len() - 1
            }
        };
        let aggregation = self.aggregation.as_ref().expect("checked by the caller");
        let (index, groups) = (aggregation.index, aggregation.aggregate_offset());
        let column = self.column(index, groups + at, ty);
        self.carry_collation(call, column)?;
        Ok(column)
    }

    /// The fraction of a quantile call, checked the way the pin checks it and counted from the top
    /// when the call's `ORDER BY` is descending.
    ///
    /// A negative fraction already means counting from the top, so a call that also writes an
    /// order may not have one, and a list may not mix the two directions.
    pub(super) fn quantile_fraction(
        &mut self,
        name: &str,
        fraction: ExprRef,
        ordered: bool,
        from_top: bool,
    ) -> Result<ExprRef> {
        let Ok(Some(value)) = fold::value_of(&self.plan, fraction) else {
            return Err(Error::binder(format!(
                "The \"quantile\" argument in function \"{name}\" must be a constant expression"
            )));
        };
        if value.is_null() {
            return Err(Error::binder(format!(
                "The \"quantile\" argument in function '\"{name}\"' must not be NULL"
            )));
        }
        let each = match &value {
            Value::List { values, .. } => values.as_slice(),
            one => std::slice::from_ref(one),
        };
        let mut signs = (false, false);
        for one in each {
            if one.is_null() {
                return Err(Error::binder("QUANTILE parameter cannot be NULL"));
            }
            let share = share(one).unwrap_or(f64::NAN);
            if !(-1.0..=1.0).contains(&share) {
                return Err(Error::binder(
                    "QUANTILE can only take parameters in the range [-1, 1]",
                ));
            }
            if share < 0.0 {
                signs.0 = true;
            } else {
                signs.1 = true;
            }
        }
        if ordered && signs.0 {
            return Err(Error::binder("PERCENTILEs can only take parameters in the range [0, 1]"));
        }
        if signs.0 && signs.1 {
            return Err(Error::binder("QUANTILE parameters must have consistent signs"));
        }
        if !from_top {
            return Ok(fraction);
        }
        let negated = match value {
            Value::List { element, values } => {
                Value::List { element, values: values.iter().map(negated).collect() }
            }
            one => negated(&one),
        };
        Ok(self.add_constant(negated))
    }

    /// Refuses an `approx_top_k` whose `k` is not a constant, over a group or over a window.
    ///
    /// The pin names the argument `col1` whatever it was written as, and the sentence is its own.
    pub(super) fn top_k_argument(&self, bound: &[ExprRef]) -> Result<()> {
        if matches!(fold::value_of(&self.plan, bound[1]), Ok(Some(_))) {
            return Ok(());
        }
        Err(Error::binder(
            "The \"col1\" argument in function \"approx_top_k\" must be a constant expression",
        ))
    }

    /// Checks the number of points an `lttb` call thins to, once it is a BIGINT, in the pin's words.
    pub(super) fn lttb_points(&self, n: ExprRef) -> Result<()> {
        match fold::value_of(&self.plan, n)? {
            None => {
                Err(Error::binder("lttb: the number of points (third argument) must be a constant"))
            }
            Some(Value::Null) => Err(Error::binder("lttb: the number of points must not be NULL")),
            Some(Value::BigInt(n)) if n < 2 => {
                Err(Error::binder("lttb: the number of points must be at least 2"))
            }
            Some(_) => Ok(()),
        }
    }

    /// Checks the fraction and the sample size of a `reservoir_quantile` call the way the pin does,
    /// which is in words of its own rather than the ones the other quantiles use.
    pub(super) fn reservoir_arguments(&self, bound: &[ExprRef]) -> Result<()> {
        let constant = |arg: ExprRef, parameter: &str| match fold::value_of(&self.plan, arg) {
            Ok(Some(value)) => Ok(value),
            _ => Err(Error::binder(format!(
                "The \"{parameter}\" argument in function \"reservoir_quantile\" must be a constant \
                 expression"
            ))),
        };
        let fraction = constant(bound[1], "quantile")?;
        let each = match &fraction {
            Value::List { values, .. } => values.as_slice(),
            one => std::slice::from_ref(one),
        };
        for one in each {
            if one.is_null() {
                return Err(Error::binder("RESERVOIR_QUANTILE QUANTILE parameter cannot be NULL"));
            }
            if !(0.0..=1.0).contains(&share(one).unwrap_or(f64::NAN)) {
                return Err(Error::binder(
                    "RESERVOIR_QUANTILE can only take parameters in the range [0, 1]",
                ));
            }
        }
        let Some(&size) = bound.get(2) else {
            return Ok(());
        };
        let size = constant(size, "sample_size")?;
        if size.is_null() {
            return Err(Error::binder(
                "The \"sample_size\" argument in function '\"reservoir_quantile\"' must not be NULL",
            ));
        }
        if share(&size).is_none_or(|n| n <= 0.0) {
            return Err(Error::binder(
                "Size of the RESERVOIR_QUANTILE sample must be bigger than 0",
            ));
        }
        Ok(())
    }

    /// Checks the fractions of an `approx_quantile` call the way the pin does, which is in words of
    /// its own again.
    pub(super) fn digest_arguments(&self, bound: &[ExprRef]) -> Result<()> {
        let Ok(Some(fraction)) = fold::value_of(&self.plan, bound[1]) else {
            return Err(Error::binder(
                "The \"quantile\" argument in function \"approx_quantile\" must be a constant \
                 expression",
            ));
        };
        if fraction.is_null() {
            return Err(Error::binder(
                "The \"quantile\" argument in function '\"approx_quantile\"' must not be NULL",
            ));
        }
        let each = match &fraction {
            Value::List { values, .. } => values.as_slice(),
            one => std::slice::from_ref(one),
        };
        for one in each {
            if one.is_null() {
                return Err(Error::binder("APPROXIMATE QUANTILE parameter cannot be NULL"));
            }
            if !(0.0..=1.0).contains(&share(one).unwrap_or(f64::NAN)) {
                return Err(Error::binder(
                    "APPROXIMATE QUANTILE can only take parameters in range [0, 1]",
                ));
            }
        }
        Ok(())
    }

    /// The name of an aggregate with the `ORDER BY` of its call folded in, and its keys, with the
    /// keys that are not one of its arguments added to the end of them.
    ///
    /// Only the aggregates whose answer depends on the order the rows come in keep their keys, which
    /// is what the pin does too: `sum(x ORDER BY y)` is `sum(x)` there, named as written and computed
    /// without a sort. A key that is a constant orders nothing and is dropped, so `list(x ORDER BY
    /// 1)` is a plain `list` and not the first column, which is what a number means in the query's
    /// own `ORDER BY` and not what it means here.
    ///
    /// A call whose state is exported keeps every key, constant or not, whatever the aggregate,
    /// because the pin's state of any ordered call is the rows it saw with their keys.
    pub(super) fn ordered_aggregate(
        &mut self,
        name: &str,
        sorted: &[ast::OrderItem],
        keys: &[ExprRef],
        args: &mut Vec<ExprRef>,
        exporting: bool,
    ) -> (String, Vec<StateKey>) {
        // The `arg_min` family keeps the row that came first of two that tie, so the order the rows
        // come in decides which one it answers.
        const DEPENDS_ON_ORDER: &[&str] = &[
            "list",
            "first",
            "last",
            "any_value",
            "string_agg",
            "string_agg_finalfn",
            "bytea_string_agg_finalfn",
            "lttb",
            "arg_min",
            "arg_max",
            "arg_min_null",
            "arg_max_null",
            "arg_min_nulls_last",
            "arg_max_nulls_last",
        ];
        if !exporting && !DEPENDS_ON_ORDER.contains(&name) {
            return (name.to_string(), Vec::new());
        }
        let given = args.len();
        let mut order = Vec::new();
        for (&key, item) in keys.iter().zip(sorted) {
            if !exporting && matches!(fold::value_of(&self.plan, key), Ok(Some(_))) {
                continue;
            }
            let descending = self.descending(item.order);
            let nulls_first = match item.nulls {
                Nulls::First => true,
                Nulls::Last => false,
                Nulls::Unstated => self.semantics.nulls_first(descending),
            };
            // The plot sorts on a column of its own, so its key is never one of its arguments.
            let argument = if name == "lttb" {
                None
            } else {
                args[..given].iter().position(|&arg| self.same_expr(arg, key))
            };
            let column = argument.unwrap_or_else(|| {
                args.push(key);
                args.len() - 1
            });
            order.push(StateKey { descending, nulls_first, column });
        }
        if order.is_empty() {
            return (name.to_string(), Vec::new());
        }
        (brew_functions::aggregate::ordered_name(name, given, &order), order)
    }

    // ----------------------------------------------------------------- windows

    /// Binds a window call, files it under the run it belongs to, and hands back its column.
    ///
    /// The result is a column of a [`crate::plan::Window`] rather than the call itself, for the reason the
    /// aggregate path returns a column too: the operator produces the value and everything above it
    /// reads the value, so a target that wraps a window in arithmetic is arithmetic over a column.
    ///
    /// A window inside a lambda's body is computed over the rows for the reason an aggregate is,
    /// so it cannot see the lambda's parameters either.
    pub(crate) fn bind_window(
        &mut self,
        ast: &Ast,
        written: &WindowCall<'_>,
        scope: &Scope,
    ) -> Result<ExprRef> {
        if self.trying {
            return Err(Error::binder("window functions are not allowed in try"));
        }
        let frames = std::mem::take(&mut self.lambda_frames);
        let bound = self.bind_window_over_rows(ast, written, scope);
        self.lambda_frames = frames;
        bound
    }

    pub(super) fn bind_window_over_rows(
        &mut self,
        ast: &Ast,
        written: &WindowCall<'_>,
        scope: &Scope,
    ) -> Result<ExprRef> {
        let WindowCall { call, name, args, distinct, filter, ignore_nulls, spec, .. } = *written;
        let postgres = self.semantics.function_rules() == FunctionRules::Postgres;
        if self.in_aggregate {
            return Err(Error::binder(
                "aggregate function calls cannot contain window function calls",
            ));
        }
        if self.in_window {
            let error = Error::binder("window function calls cannot be nested")
                .state(SqlState::WINDOWING_ERROR);
            return Err(match self.window_part {
                WindowPart::Arguments => error,
                WindowPart::Definition => {
                    error.pg("window functions are not allowed in window definitions")
                }
                WindowPart::Filter => error.pg("window functions are not allowed in FILTER"),
            });
        }
        if postgres && let Some(error) = self.within_group_required(name, args.len()) {
            return Err(error);
        }
        let clause = pin_clause(self.clause);
        if clause != "SELECT clause" && clause != "ORDER BY clause" && clause != "QUALIFY clause" {
            let error = Error::binder(format!("{clause} cannot contain window functions!"))
                .state(SqlState::WINDOWING_ERROR);
            return Err(match postgres_clause(self.clause) {
                Some(place) => error.pg(format!("window functions are not allowed in {place}")),
                None => error,
            });
        }

        // `count(*)` is a different function from `count(x)` here for the reason it is a different
        // function in an ordinary call: one counts rows and the other counts the rows where its
        // argument is not null. A star is not an expression and nothing below this binds one.
        let starred = args.iter().any(|&arg| {
            matches!(ast.expr_as::<ast::StarExpr>(arg), Some(&ast::StarExpr { qualifier, replacements })
                if qualifier.is_empty() && replacements.is_empty())
        });
        let (name, args): (&str, &[ast::ExprRef]) = if starred {
            if !same_name(name, "count") || args.len() != 1 {
                return Err(Error::binder(format!("* is not allowed in {name}()")));
            }
            ("count_star", &[])
        } else if same_name(name, "count") && args.is_empty() {
            // `count()` with nothing in it is upstream's other spelling of `count(*)`. It counts
            // rows the same way and it is not an arity mistake.
            if postgres {
                return Err(overcall::parameterless(name));
            }
            ("count_star", &[])
        } else {
            (name, args)
        };

        let held = ast.window(spec);
        self.in_window = true;
        let parts = self.window_parts(ast, written, args, held, scope);
        // The predicate goes last here, which is the other way round from an ordinary aggregate and
        // is again the order the messages come out in upstream. It is still inside the window, so a
        // window in it is a nested window, while an aggregate in it is an ordinary aggregate over
        // the same rows and is answered.
        self.window_part = WindowPart::Filter;
        let filter = if parts.is_ok() { self.bind_filter(ast, filter, scope) } else { Ok(None) };
        self.window_part = WindowPart::Arguments;
        self.in_window = false;
        let mut parts = parts?;
        let filter = filter?;
        // PostgreSQL's `lag` and `lead` take the value and the default as `anycompatible`, so the
        // two meet at their common type, where the pin casts the default to the type of the value.
        if (same_name(name, "lag") || same_name(name, "lead"))
            && let ([value, _, default], [bound_value, _, bound_default]) =
                (args, &mut parts.args[..])
        {
            let mut pair = [*bound_value, *bound_default];
            self.common_type(ast, &[*value, *default], &mut pair, None)?;
            (*bound_value, *bound_default) = (pair[0], pair[1]);
        }
        // Upstream's rule, in its words. A `RANGE` offset is a distance from the current row's sort
        // key, so there has to be exactly one sort key for it to be a distance from.
        let offsets = [parts.frame.start, parts.frame.end]
            .iter()
            .any(|end| matches!(end, WindowBound::Preceding(_) | WindowBound::Following(_)));
        let pg_offsets = self.semantics.frame_offsets() == FrameOffsets::Postgres;
        // PostgreSQL wants an order to count the groups by, as the standard does, where the pin
        // counts the whole partition as one group.
        if pg_offsets && parts.frame.unit == WindowUnit::Groups && parts.order.is_empty() {
            let message = "GROUPS mode requires an ORDER BY clause";
            return Err(Error::binder(message)
                .state(SqlState::WINDOWING_ERROR)
                .placed_at(ast.window_span(spec)));
        }
        if parts.frame.unit == WindowUnit::Range && offsets && parts.order.len() != 1 {
            if pg_offsets {
                let message =
                    "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column";
                return Err(Error::binder(message)
                    .state(SqlState::WINDOWING_ERROR)
                    .pg(message)
                    .placed_at(ast.window_span(spec)));
            }
            return Err(Error::binder("RANGE frames must have only one ORDER BY expression"));
        }
        if pg_offsets && parts.frame.unit == WindowUnit::Range && offsets {
            let key = self.plan.expr_type(parts.order[0].expr).clone();
            parts.frame.start = self.pg_range_offset(ast, held.start, parts.frame.start, &key)?;
            parts.frame.end = self.pg_range_offset(ast, held.end, parts.frame.end, &key)?;
        }
        if self.semantics.unknown_types() == UnknownTypes::Postgres {
            self.pg_aggregate_unknowns(ast, name, args, &mut parts.args)?;
        }

        let types: Vec<LogicalType> =
            parts.args.iter().map(|&arg| self.plan.expr_type(arg).clone()).collect();
        // Upstream refuses this once the arguments are bound and before it looks for an overload,
        // so it is said even of an aggregate the arguments do not fit. Both words are refused,
        // although `RESPECT NULLS` is what an aggregate does anyway, because the refusal is of the
        // clause and not of what it asks for. PostgreSQL looks for the function first.
        let treated = ignore_nulls || ast.null_treated(call);
        if !postgres && treated && kind_of(name) == Some(FunctionKind::Aggregate) {
            return Err(Error::binder(
                "RESPECT/IGNORE NULLS is not supported for windowed aggregates",
            ));
        }
        let resolved = match window_signature(name, &types) {
            Err(error) if postgres => {
                return Err(overcall::not_windowed(ast, call, name, args, &types, error));
            }
            resolved => resolved?,
        };
        if postgres
            && treated
            && let Some(error) = overcall::treated_window(name)
        {
            return Err(error);
        }
        // The call is kept, and its value goes through a kernel that refuses each row.
        let refused =
            (postgres && treated && overcall::refuses_treatment(name)).then(|| name.to_string());
        // `fill` reads the sort key rather than the frame, so what it needs from the query is not
        // what any other window needs and it is refused on its own terms. An `ORDER BY` inside
        // its brackets is the key it reads in place of the one in the `OVER`.
        if resolved.name == "fill" {
            let order = if parts.inner.is_empty() { &parts.order } else { &parts.inner };
            let keys: Vec<LogicalType> =
                order.iter().map(|key| self.plan.expr_type(key.expr).clone()).collect();
            brew_functions::window::signature::validate_fill(&types[0], &keys, distinct, treated)?;
        }
        // Upstream's sentence, doubled quotes and all. A DISTINCT over an aggregate inside an OVER
        // is ordinary and answered, and a DISTINCT over a ranking window is refused there, because
        // there is nothing for it to collapse when the call reads no values in the first place.
        if distinct && kind_of(resolved.name) == Some(FunctionKind::Window) {
            return Err(Error::binder(format!(
                "DISTINCT is not implemented for the window function \"\"{name}\"\""
            )));
        }
        // The same sentence for the same reason. A ranking window reads no values, so there is
        // nothing for a predicate over the values to keep or drop.
        if filter.is_some() && kind_of(resolved.name) == Some(FunctionKind::Window) {
            return Err(Error::binder(format!(
                "FILTER is not implemented for the window function \"\"{name}\"\""
            )));
        }
        // An `ORDER BY` inside the brackets puts the rows of the frame in a different order for
        // this one call to read them in. Every aggregate and the three that count through the
        // frame read the frame in that order, and the ranking windows, `lag` and `lead` stop
        // reading the partition and read the frame instead, ranked by those keys. `dense_rank` is
        // the one the reference binary turns down. The exclusion is refused first and in the
        // reference binary's own sentence, because that is the one it reaches for when both
        // apply, and it is refused for `fill` too, whose order is the key it reads. Per #1204.
        if !parts.inner.is_empty() && kind_of(resolved.name) == Some(FunctionKind::Window) {
            let counts = matches!(resolved.name, "first_value" | "last_value" | "nth_value");
            if !counts && parts.frame.exclude != WindowExclude::NoOthers {
                return Err(Error::binder(format!(
                    "EXCLUDE is not supported for the window function \"\"{}\"\"",
                    resolved.name
                )));
            }
            if resolved.name == "dense_rank" {
                return Err(Error::binder(
                    "ORDER BY is not supported for the window function \"\"dense_rank\"\"",
                ));
            }
        }
        if resolved.name == "approx_top_k" {
            self.top_k_argument(&parts.args)?;
        }
        // The mean of an integer or a decimal is the exact sum over the count as a `numeric`, as
        // it is for an aggregate in `bind_aggregate_over_rows`.
        let exact = |ty: &LogicalType| ty.is_integer() || matches!(ty, LogicalType::Decimal { .. });
        if self.semantics.aggregate_types() == AggregateTypes::Postgres
            && resolved.name == "avg"
            && parts.inner.is_empty()
            && let [argument] = parts.args[..]
            && exact(self.plan.expr_type(argument))
        {
            let summed = window_signature("sum", &types)?;
            let argument = self.checked_cast_to(argument, &summed.arguments[0], false)?;
            let args = self.plan.add_expr_list(&[argument]);
            let order = self.plan.add_sort_keys(&[]);
            let columns =
                [("sum", summed.returns), ("count", LogicalType::BigInt)].map(|(name, ty)| {
                    let name = self.aggregate_name(name, &[argument], &ty)?;
                    let window =
                        WindowExpr { name, args, distinct, filter, ignore_nulls, order };
                    let call = self.plan.add_expression(window, ty.clone());
                    let keys = (parts.partition.clone(), parts.order.clone(), parts.frame);
                    let at = self.window_run(ast, spec, keys, call);
                    let index = self.windows.last().expect("the run was just filed").index;
                    let column = self.column(index, at, ty);
                    Ok::<_, Error>(self.cast_to(column, &LogicalType::Numeric))
                });
            let [left, right] = columns;
            let mut columns = [left?, right?];
            // A frame with no values has a null sum and a count of zero, and its mean is null.
            columns[1] = self.zero_to_null(columns[1]);
            return self.call("/", columns.to_vec());
        }
        let resolved = self.spread_as_postgres(resolved, &types);
        let mut cast = Vec::with_capacity(parts.args.len());
        for (arg, wanted) in parts.args.iter().zip(&resolved.arguments) {
            cast.push(self.checked_cast_to(*arg, wanted, false)?);
        }
        if resolved.name == "lttb" {
            self.lttb_points(cast[2])?;
        }
        let name = top_values(resolved.name, &mut cast);
        let ty = resolved.returns;
        let name = if resolved.kind == FunctionKind::Aggregate {
            self.aggregate_name(name, &cast, &ty)?
        } else {
            self.window_name(name, &cast, &ty)?
        };
        let args = self.plan.add_expr_list(&cast);
        let order = self.plan.add_sort_keys(&parts.inner);
        let call = self.plan.add_expression(
            WindowExpr { name, args, distinct, filter, ignore_nulls, order },
            ty.clone(),
        );

        let at = self.window_run(ast, spec, (parts.partition, parts.order, parts.frame), call);
        let index = self.windows.last().expect("the run was just filed").index;
        let column = self.column(index, at, ty.clone());
        self.carry_collation(call, column)?;
        if let Some(written) = refused {
            let written = self.add_constant(Value::Varchar(written));
            return self.pgproc_kernel("window_null_treatment", &[column, written], ty);
        }
        Ok(self.typed_as_postgres(resolved.name, &types, column))
    }

    /// Files a call under the run that matches it, or opens a new run, and says which column it is.
    ///
    /// The run that matches is only ever the last one, because a query that goes back to an earlier
    /// partitioning after using a different one in between wants the operators in the order it wrote
    /// them. Merging the two would be a rewrite, and a rewrite over a window is the optimizer's to
    /// make once it knows what the sort below each one costs.
    pub(super) fn window_run(
        &mut self,
        ast: &Ast,
        spec: ast::WindowRef,
        parts: (Vec<ExprRef>, Vec<SortKey>, WindowFrame),
        call: ExprRef,
    ) -> usize {
        let (partition, order, frame) = parts;
        let named = ast.named_window(spec);
        let matches = self.windows.last().is_some_and(|run| {
            run.frame == frame
                && run.partition.len() == partition.len()
                && run.order.len() == order.len()
                && run.partition.iter().zip(&partition).all(|(&l, &r)| self.same_expr(l, r))
                && run.order.iter().zip(&order).all(|(l, r)| {
                    l.descending == r.descending
                        && l.nulls_first == r.nulls_first
                        && self.same_expr(l.expr, r.expr)
                })
        });
        if !matches {
            let index = self.fresh_index();
            let calls = Vec::new();
            self.windows.push(WindowRun { index, partition, order, frame, calls, spec, named });
        }
        let run = self.windows.last_mut().expect("a run is open");
        if named && (!run.named || spec < run.spec) {
            (run.spec, run.named) = (spec, true);
        }
        // Two identical calls over one run are one column, the same way two identical aggregates
        // over one grouping are. `SELECT sum(i) OVER (), sum(i) OVER () + 1` totals once.
        let calls = self.windows.last().expect("a run is open").calls.clone();
        if let Some(at) = calls.iter().position(|&held| self.same_expr(held, call)) {
            return at;
        }
        let run = self.windows.last_mut().expect("a run is open");
        run.calls.push(call);
        run.calls.len() - 1
    }

    /// Binds the arguments and everything inside the `OVER`, with the aggregate rule applied.
    ///
    /// The aggregate rule applies to all of it, which is measured rather than assumed: over a
    /// grouped block `sum(count(i)) OVER ()` binds and `sum(i) OVER ()` is the ungrouped column
    /// complaint, and the same pair of answers comes back for a partition key and for an order key.
    pub(super) fn window_parts(
        &mut self,
        ast: &Ast,
        written: &WindowCall<'_>,
        args: &[ast::ExprRef],
        held: ast::WindowSpec,
        scope: &Scope,
    ) -> Result<WindowParts> {
        let mut bound = Vec::with_capacity(args.len());
        for &arg in args {
            let expr = self.bind_counted(ast, written.name, args, arg, scope)?;
            bound.push(self.over_aggregate(expr, scope)?);
        }
        // The keys inside the brackets are bound against the same rows the arguments are, because
        // that is what they sort: the call reads its frame in this order, and the frame is made of
        // the operator's input rows.
        let mut inner = Vec::new();
        for item in ast.order_list(written.order).to_vec() {
            let expr = self.bind_expr(ast, item.expr, scope)?;
            let expr = self.over_aggregate(expr, scope)?;
            let ty = self.plan.expr_type(expr).clone();
            let item = self.sort_operators(ast, item, &ty)?;
            let expr = self.collate_key(expr, expr)?;
            inner.push(self.sort_key(expr, item));
        }
        self.window_part = WindowPart::Definition;
        let defined = self.window_definition(ast, held, scope);
        self.window_part = WindowPart::Arguments;
        let (partition, order, frame) = defined?;
        Ok(WindowParts { args: bound, partition, order, inner, frame })
    }

    /// The partition, the order and the frame of a window call.
    pub(super) fn window_definition(
        &mut self,
        ast: &Ast,
        held: ast::WindowSpec,
        scope: &Scope,
    ) -> Result<(Vec<ExprRef>, Vec<SortKey>, WindowFrame)> {
        let mut partition = Vec::new();
        for &key in ast.expr_list(held.partition) {
            let expr = self.bind_expr(ast, key, scope)?;
            let expr = self.over_aggregate(expr, scope)?;
            let ty = self.plan.expr_type(expr).clone();
            self.sort_group_operators(&ty, false, ast.leftmost_span(key))?;
            partition.push(self.collate_key(expr, expr)?);
        }
        let mut order = Vec::new();
        for item in ast.order_list(held.order).to_vec() {
            let expr = self.bind_expr(ast, item.expr, scope)?;
            let expr = self.over_aggregate(expr, scope)?;
            let ty = self.plan.expr_type(expr).clone();
            let item = self.sort_operators(ast, item, &ty)?;
            let expr = self.collate_key(expr, expr)?;
            order.push(self.sort_key(expr, item));
        }
        let frame = WindowFrame {
            unit: match held.unit {
                ast::WindowUnit::Rows => WindowUnit::Rows,
                ast::WindowUnit::Range => WindowUnit::Range,
                ast::WindowUnit::Groups => WindowUnit::Groups,
            },
            start: self.window_bound(ast, held.start, scope)?,
            end: self.window_bound(ast, held.end, scope)?,
            exclude: match held.exclude {
                ast::WindowExclude::NoOthers => WindowExclude::NoOthers,
                ast::WindowExclude::CurrentRow => WindowExclude::CurrentRow,
                ast::WindowExclude::Group => WindowExclude::Group,
                ast::WindowExclude::Ties => WindowExclude::Ties,
            },
        };
        Ok((partition, order, frame))
    }

    /// One end of a frame, with its offset bound where it has one.
    pub(super) fn window_bound(
        &mut self,
        ast: &Ast,
        bound: ast::WindowBound,
        scope: &Scope,
    ) -> Result<WindowBound> {
        let offset = |binder: &mut Self, written| {
            let expr = binder.bind_expr(ast, written, scope)?;
            binder.over_aggregate(expr, scope)
        };
        Ok(match bound {
            ast::WindowBound::UnboundedPreceding => WindowBound::UnboundedPreceding,
            ast::WindowBound::CurrentRow => WindowBound::CurrentRow,
            ast::WindowBound::UnboundedFollowing => WindowBound::UnboundedFollowing,
            ast::WindowBound::Preceding(written) => WindowBound::Preceding(offset(self, written)?),
            ast::WindowBound::Following(written) => WindowBound::Following(offset(self, written)?),
        })
    }

    /// Which of this block's groups is exactly that column, if one of them is.
    ///
    /// Exactly the column and not an expression over it, because the caller is looking for the same
    /// value read from the aggregate instead of from the table underneath it, and `GROUP BY k + 1`
    /// carries the sum and not the column.
    pub(super) fn group_of(&self, read: ColumnBinding) -> Option<usize> {
        self.aggregation.as_ref()?.groups.iter().position(
            |group| {
                self.plan
                    .expr_as::<ColumnExpr>(*group)
                    .is_some_and(|column| column.binding == read)
            },
        )
    }

    /// The outer column a query still waiting under this grouping correlates to and the grouping
    /// does not carry upward, which is the column an error should name.
    ///
    /// `None` when the binding is not one of those queries, which is every ordinary case of a
    /// column read without a group.
    pub(super) fn ungrouped_correlation(&self, binding: ColumnBinding) -> Option<ColumnBinding> {
        let pending =
            self.scalar_subqueries.iter().find(|pending| pending.index == binding.table)?;
        pending.reads.iter().copied().find(|read| self.group_of(*read).is_none())
    }

    /// Whether a column is the result of a window this block is building.
    pub(super) fn is_window_output(&self, binding: ColumnBinding) -> bool {
        self.windows.iter().any(|run| run.index == binding.table)
    }

    /// Whether a column was resolved in an enclosing query rather than in this one.
    ///
    /// Every such read is written into the frame of the query being bound as it is resolved, and
    /// the frame is only handed up once that query's body is done, so while a select list or a
    /// `HAVING` is being bound the frame still holds everything this query read from outside it.
    pub(super) fn is_correlation(&self, binding: ColumnBinding) -> bool {
        self.correlations.last().is_some_and(|frame| frame.contains(&binding))
    }

    /// The name a column is written under, for an error message to say which one it means.
    ///
    /// A column of an enclosing query is not in this query's scope, so the outer scopes are searched
    /// as well. Without that the message names no column at all, which is how `column a column must
    /// appear in the GROUP BY clause` came to be a sentence this engine printed.
    pub(super) fn name_of(&self, binding: ColumnBinding, scope: &Scope) -> String {
        std::iter::once(scope)
            .chain(self.outer_scopes.iter().rev())
            .flat_map(|visible| visible.columns.iter())
            .find(|column| column.binding == binding)
            .map_or_else(|| "a column".to_string(), |column| format!("\"{}\"", column.name))
    }

    /// The name of a column with the name of its table, as `t.a`, or the column name alone when
    /// the column has no table.
    pub(super) fn qualified_name_of(&self, binding: ColumnBinding, scope: &Scope) -> String {
        std::iter::once(scope)
            .chain(self.outer_scopes.iter().rev())
            .flat_map(|visible| visible.columns.iter())
            .find(|column| column.binding == binding)
            .map_or_else(String::new, |column| match column.table.as_str() {
                "" => column.name.clone(),
                table => format!("{table}.{}", column.name),
            })
    }

    /// Rewrites a bound expression into one the aggregate's output can answer.
    ///
    /// A subexpression that is one of the group expressions becomes a reference to that group. A
    /// column that is neither grouped nor inside an aggregate is the error every SQL user has seen,
    /// and it is reported here because this is the first point where it is knowable.
    pub(crate) fn over_aggregate(&mut self, expr: ExprRef, scope: &Scope) -> Result<ExprRef> {
        let Some(aggregation) = self.aggregation.as_ref() else {
            return Ok(expr);
        };
        let index = aggregation.index;
        let groups = aggregation.groups.clone();
        if let Some(first) = self.collated_group(expr) {
            return Ok(first);
        }
        for (at, group) in groups.iter().enumerate() {
            if self.same_expr(expr, *group) {
                let ty = self.plan.expr_type(*group).clone();
                return Ok(self.column(index, at, ty));
            }
        }
        struct OverAggregate<'a, 'b> {
            binder: &'a mut Binder<'b>,
            scope: &'a Scope,
            expr: ExprRef,
            index: u32,
            ty: LogicalType,
            result: Result<ExprRef>,
        }
        impl BoundExprVisitor for OverAggregate<'_, '_> {
            fn visit_input(&mut self, _expr: &InputExpr) {
                unreachable!("physical input slots cannot enter binding");
            }
            fn visit_column(&mut self, expr: &ColumnExpr) {
                let binding = expr.binding;
                // A window result is not a column of the input and the grouping rule has nothing to
                // say about it. It reads the aggregate's output rather than the table's, which is
                // why `SELECT sum(count(i)) OVER () FROM t GROUP BY j` binds and `sum(i) OVER ()`
                // over the same block does not.
                //
                // An unnest runs over the grouping too, and what it takes apart was checked against
                // the groups when it was bound.
                //
                // The same argument for a query joined in above the grouping. `HAVING sum(x) >
                // (SELECT ...)` reads one row out of a query that has nothing to do with the
                // groups, and the join that produces it sits on top of the `Aggregate`, so what it
                // produces is not one of the grouped table's columns either.
                //
                // A column of an enclosing query is one value for the whole of this one, because
                // this query is evaluated once per outer row. It is a constant here in the sense
                // the grouping rule cares about, so it is allowed wherever a grouped column is and
                // needs no group of its own. The grouping rule is about columns of this query's own
                // `FROM`, and a name that resolved past it is not one of those. That is #995.
                if binding.table == self.index
                    || self.binder.aliases.as_ref().is_some_and(|aliases|
                        aliases.clause == AliasClause::Order && aliases.order_index == Some(binding.table))
                    || self.binder.is_window_output(binding)
                    || self.binder.is_unnest_output(binding)
                    || self.binder.joined_above.contains(&binding.table)
                    || self.binder.is_correlation(binding)
                {
                    self.result = Ok(self.expr);
                    return;
                }
                // A query this block wrote that is still waiting to be joined in underneath the
                // grouping lands here as well, and the column the complaint should name is the one
                // that query correlates to rather than the column the query produces, which belongs
                // to no table anybody wrote. An uncorrelated query and a correlated one whose
                // correlation is grouped were both moved over the grouping by
                // [`Self::lift_over_aggregate`] and are not here, so what is left correlates to
                // something this block neither grouped nor aggregated, and that is an ordinary
                // missing GROUP BY however far inside a query it was written. That is #1032.
                let read = self.binder.ungrouped_correlation(binding).unwrap_or(binding);
                let name = self.binder.name_of(read, self.scope);
                // The pin words it differently in a `HAVING`, where it gives no hint.
                let error = if self.binder.clause == "HAVING clause" {
                    Error::binder(format!(
                        "column {name} must appear in the GROUP BY clause or be used in an aggregate function"
                    ))
                } else {
                    Error::binder(format!(
                        "column {name} must appear in the GROUP BY clause or must be part of an aggregate function.\nEither add it to the GROUP BY list, or use ANY_VALUE({name}) if the exact value of {name} is not important."
                    ))
                };
                // PostgreSQL names the column with its table, and points at the column.
                let qualified = self.binder.qualified_name_of(read, self.scope);
                self.result = Err(error
                    .state(SqlState::GROUPING_ERROR)
                    .pg(format!(
                        "column \"{qualified}\" must appear in the GROUP BY clause or be used in an aggregate function"
                    ))
                    .with_fallback_span(self.binder.plan.expr_span(self.expr)));
            }
            fn visit_constant(&mut self, _expr: &ConstantExpr) {
                self.result = Ok(self.expr);
            }
            fn visit_aggregate(&mut self, _expr: &AggregateExpr) {
                self.result = Ok(self.expr);
            }
            fn visit_window(&mut self, _expr: &WindowExpr) {
                self.result = Ok(self.expr);
            }
            fn visit_lambda_param(&mut self, _expr: &LambdaParamExpr) {
                self.result = Ok(self.expr);
            }
            // The body is over the elements and the columns it captures, and a captured column is
            // held to the grouping rule like any other, which is the pin's error for
            // `list_transform(l, lambda x: x * k) ... GROUP BY l`.
            fn visit_lambda(&mut self, expr: &LambdaExpr) {
                self.result = self.binder.over_aggregate(expr.body, self.scope).map(|body| {
                    self.binder.plan.add_expression(
                        LambdaExpr { table: expr.table, params: expr.params, body },
                        self.ty.clone(),
                    )
                });
            }
            fn visit_cast(&mut self, expr: &CastExpr) {
                self.result = self.binder.over_aggregate(expr.input, self.scope).map(|input| {
                    self.binder.plan.add_expression(
                        CastExpr { input, try_cast: expr.try_cast },
                        self.ty.clone(),
                    )
                });
            }
            fn visit_compare(&mut self, expr: &CompareExpr) {
                self.result = (|| {
                    let left = self.binder.over_aggregate(expr.left, self.scope)?;
                    let right = self.binder.over_aggregate(expr.right, self.scope)?;
                    Ok(self.binder.plan.add_expression(
                        CompareExpr { op: expr.op, left, right },
                        self.ty.clone(),
                    ))
                })();
            }
            fn visit_conjunction(&mut self, expr: &ConjunctionExpr) {
                self.result = (|| {
                    let written = self.binder.plan.expr_list(expr.children).to_vec();
                    let mut rewritten = Vec::with_capacity(written.len());
                    for child in written {
                        rewritten.push(self.binder.over_aggregate(child, self.scope)?);
                    }
                    let children = self.binder.plan.add_expr_list(&rewritten);
                    Ok(self.binder.plan.add_expression(
                        ConjunctionExpr { op: expr.op, children },
                        self.ty.clone(),
                    ))
                })();
            }
            fn visit_function(&mut self, expr: &FunctionExpr) {
                self.result = (|| {
                    let written = self.binder.plan.expr_list(expr.args).to_vec();
                    let mut rewritten = Vec::with_capacity(written.len());
                    for arg in written {
                        rewritten.push(self.binder.over_aggregate(arg, self.scope)?);
                    }
                    let args = self.binder.plan.add_expr_list(&rewritten);
                    Ok(self.binder.plan.add_expression(
                        FunctionExpr { name: expr.name, args },
                        self.ty.clone(),
                    ))
                })();
            }
            fn visit_case(&mut self, expr: &CaseExpr) {
                self.result = (|| {
                    let written = self.binder.plan.arm_list(expr.arms).to_vec();
                    let mut rewritten = Vec::with_capacity(written.len());
                    for arm in written {
                        let when = self.binder.over_aggregate(arm.when, self.scope)?;
                        let then = self.binder.over_aggregate(arm.then, self.scope)?;
                        rewritten.push(Arm { when, then });
                    }
                    let otherwise = match expr.otherwise {
                        Some(expr) => Some(self.binder.over_aggregate(expr, self.scope)?),
                        None => None,
                    };
                    let arms = self.binder.plan.add_arms(&rewritten);
                    Ok(self
                        .binder
                        .plan
                        .add_expression(CaseExpr { arms, otherwise }, self.ty.clone()))
                })();
            }
            fn visit_extension(&mut self, _expr: &dyn Expression) {
                self.result = (|| {
                    let mut children = Vec::new();
                    self.binder
                        .plan
                        .for_each_operand(self.expr, &mut |child| children.push(child));
                    let mut rewritten = Vec::with_capacity(children.len());
                    let mut changed = false;
                    for child in children {
                        let next = self.binder.over_aggregate(child, self.scope)?;
                        changed |= next != child;
                        rewritten.push(next);
                    }
                    if !changed {
                        Ok(self.expr)
                    } else {
                        Ok(self
                            .binder
                            .plan
                            .rebuild_extension(self.expr, &rewritten)
                            .unwrap_or(self.expr))
                    }
                })();
            }
        }
        let ty = self.plan.expr_type(expr).clone();
        let node = self.plan.expression(expr).clone_expression();
        let mut visitor = OverAggregate { binder: self, scope, expr, index, ty, result: Ok(expr) };
        node.accept(&mut visitor);
        visitor.result
    }
}
