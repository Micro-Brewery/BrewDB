//! Concrete operator arguments in the canonical logical-plan format.
use super::*;
pub(crate) fn get(plan: &Plan, out: &mut dyn Write, node: &logical::Get) -> fmt::Result {
    let logical::Get { catalog, schema, table, alias, index, columns } = *node;
    {
        out.write_char(' ')?;
        write_identifier(out, plan.string(catalog))?;
        out.write_char('.')?;
        write_identifier(out, plan.string(schema))?;
        out.write_char('.')?;
        write_identifier(out, plan.string(table))?;
        out.write_str(" AS ")?;
        write_identifier(out, plan.string(alias))?;
        write!(out, " #{index} ")?;
        write_schema(plan, out, columns)
    }
}
pub(crate) fn dummy(_plan: &Plan, _out: &mut dyn Write, _node: &logical::Dummy) -> fmt::Result {
    Ok(())
}
pub(crate) fn values(plan: &Plan, out: &mut dyn Write, node: &logical::Values) -> fmt::Result {
    let logical::Values { index, columns, rows } = *node;
    {
        write!(out, " #{index} ")?;
        write_schema(plan, out, columns)?;
        out.write_str(" rows=[")?;
        for (position, row) in plan.row_list(rows).iter().enumerate() {
            if position > 0 {
                out.write_str(", ")?;
            }
            write_expr_list(plan, out, *row)?;
        }
        out.write_char(']')
    }
}
pub(crate) fn table_function(
    plan: &Plan,
    out: &mut dyn Write,
    node: &logical::TableFunction,
) -> fmt::Result {
    let logical::TableFunction { index, function, args, options, settings, columns, ordinality } =
        *node;
    {
        out.write_char(' ')?;
        write_identifier(out, plan.string(function))?;
        out.write_str(" args=")?;
        write_expr_list(plan, out, args)?;
        // Written only when there are some, so that the plan of a call with no named parameter
        // is the same text it was before there were any to write.
        if options.len > 0 {
            out.write_str(" options=[")?;
            for (at, (&name, &value)) in
                plan.name_list(options).iter().zip(plan.expr_list(settings)).enumerate()
            {
                if at > 0 {
                    out.write_str(", ")?;
                }
                write_identifier(out, plan.string(name))?;
                out.write_char('=')?;
                write_expr(plan, out, value)?;
            }
            out.write_char(']')?;
        }
        write!(out, " #{index} ")?;
        write_schema(plan, out, columns)?;
        if ordinality {
            out.write_str(" ordinality")?;
        }
        Ok(())
    }
}
pub(crate) fn lateral_function(
    plan: &Plan,
    out: &mut dyn Write,
    node: &logical::LateralFunction,
) -> fmt::Result {
    let logical::LateralFunction {
        index,
        function,
        args,
        options,
        settings,
        columns,
        ordinality,
        ..
    } = *node;
    {
        out.write_char(' ')?;
        write_identifier(out, plan.string(function))?;
        out.write_str(" args=")?;
        write_expr_list(plan, out, args)?;
        // Written only when there are some, so that the plan of a call with no named parameter
        // is the same text it was before there were any to write.
        if options.len > 0 {
            out.write_str(" options=[")?;
            for (at, (&name, &value)) in
                plan.name_list(options).iter().zip(plan.expr_list(settings)).enumerate()
            {
                if at > 0 {
                    out.write_str(", ")?;
                }
                write_identifier(out, plan.string(name))?;
                out.write_char('=')?;
                write_expr(plan, out, value)?;
            }
            out.write_char(']')?;
        }
        write!(out, " #{index} ")?;
        write_schema(plan, out, columns)?;
        if ordinality {
            out.write_str(" ordinality")?;
        }
        Ok(())
    }
}
pub(crate) fn filter(plan: &Plan, out: &mut dyn Write, node: &logical::Filter) -> fmt::Result {
    let logical::Filter { predicate, .. } = *node;
    {
        out.write_char(' ')?;
        write_expr(plan, out, predicate)
    }
}
pub(crate) fn project(plan: &Plan, out: &mut dyn Write, node: &logical::Project) -> fmt::Result {
    let logical::Project { index, exprs, names, .. } = *node;
    {
        write!(out, " #{index} [")?;
        for (position, &expr) in plan.expr_list(exprs).iter().enumerate() {
            if position > 0 {
                out.write_str(", ")?;
            }
            write_expr(plan, out, expr)?;
            out.write_str(" AS ")?;
            write_identifier(out, plan.string(plan.name_list(names)[position]))?;
        }
        out.write_char(']')
    }
}
pub(crate) fn aggregate(
    plan: &Plan,
    out: &mut dyn Write,
    node: &logical::Aggregate,
) -> fmt::Result {
    let logical::Aggregate { index, groups, aggregates, .. } = *node;
    {
        write!(out, " #{index} groups=")?;
        write_expr_list(plan, out, groups)?;
        out.write_str(" aggregates=")?;
        write_expr_list(plan, out, aggregates)
    }
}
pub(crate) fn window(plan: &Plan, out: &mut dyn Write, node: &logical::Window) -> fmt::Result {
    let logical::Window { index, partition, order, frame, expressions, .. } = *node;
    {
        write!(out, " #{index} partition=")?;
        write_expr_list(plan, out, partition)?;
        out.write_str(" order=")?;
        write_sort_keys(plan, out, order)?;
        out.write_str(" frame=")?;
        write_window_frame(plan, out, frame)?;
        out.write_str(" expressions=")?;
        write_expr_list(plan, out, expressions)
    }
}
pub(crate) fn sort(plan: &Plan, out: &mut dyn Write, node: &logical::Sort) -> fmt::Result {
    let logical::Sort { keys, .. } = *node;
    {
        out.write_char(' ')?;
        write_sort_keys(plan, out, keys)
    }
}
pub(crate) fn limit(plan: &Plan, out: &mut dyn Write, node: &logical::Limit) -> fmt::Result {
    let logical::Limit { count, offset, .. } = *node;
    {
        out.write_str(" ")?;
        write_bound(plan, out, count)?;
        out.write_str(" offset ")?;
        write_bound(plan, out, offset)
    }
}
pub(crate) fn limit_percent(
    plan: &Plan,
    out: &mut dyn Write,
    node: &logical::LimitPercent,
) -> fmt::Result {
    let logical::LimitPercent { percent, offset, .. } = *node;
    {
        out.write_str(" ")?;
        match percent {
            Share::Percent(percent) => write!(out, "{percent}")?,
            Share::Read(expr) => write_expr(plan, out, expr)?,
        }
        out.write_str("% offset ")?;
        write_bound(plan, out, offset)
    }
}
pub(crate) fn limit_ties(
    plan: &Plan,
    out: &mut dyn Write,
    node: &logical::LimitTies,
) -> fmt::Result {
    let logical::LimitTies { keys, count, offset, .. } = *node;
    {
        out.write_char(' ')?;
        write_sort_keys(plan, out, keys)?;
        out.write_str(" count ")?;
        write_bound(plan, out, count)?;
        out.write_str(" offset ")?;
        write_bound(plan, out, offset)
    }
}
pub(crate) fn top_n(plan: &Plan, out: &mut dyn Write, node: &logical::TopN) -> fmt::Result {
    let logical::TopN { keys, count, offset, .. } = *node;
    {
        write!(out, " {count} offset {offset} ")?;
        write_sort_keys(plan, out, keys)
    }
}
pub(crate) fn fetch(plan: &Plan, out: &mut dyn Write, node: &logical::Fetch) -> fmt::Result {
    let logical::Fetch { index, args, columns, row, .. } = *node;
    {
        out.write_str(" args=")?;
        write_expr_list(plan, out, args)?;
        out.write_str(" row=")?;
        write_expr(plan, out, row)?;
        write!(out, " #{index} ")?;
        write_schema(plan, out, columns)
    }
}
pub(crate) fn table_fetch(
    plan: &Plan,
    out: &mut dyn Write,
    node: &logical::TableFetch,
) -> fmt::Result {
    let logical::TableFetch { index, catalog, schema, table, columns, row, .. } = *node;
    {
        write!(
            out,
            " {}.{}.{} row=",
            plan.string(catalog),
            plan.string(schema),
            plan.string(table)
        )?;
        write_expr(plan, out, row)?;
        write!(out, " #{index} ")?;
        write_schema(plan, out, columns)
    }
}
pub(crate) fn distinct(plan: &Plan, out: &mut dyn Write, node: &logical::Distinct) -> fmt::Result {
    let logical::Distinct { on, .. } = *node;
    {
        out.write_str(" on=")?;
        write_expr_list(plan, out, on)
    }
}
pub(crate) fn join(plan: &Plan, out: &mut dyn Write, node: &logical::Join) -> fmt::Result {
    let logical::Join { kind, conditions, build, .. } = *node;
    {
        write!(out, " {} on=", kind.keyword())?;
        write_expr_list(plan, out, conditions)?;
        // Only when it is not the side the binder emits. A flag printed on every join would
        // put the word `right` on every line of every plan in the repository to say that
        // nothing had been decided, and the reason to print it at all is that something was.
        if build != BuildSide::default() {
            write!(out, " build={}", build.keyword())?;
        }
        Ok(())
    }
}
pub(crate) fn link_join(plan: &Plan, out: &mut dyn Write, node: &logical::LinkJoin) -> fmt::Result {
    let logical::LinkJoin { kind, conditions, rid, keyed, .. } = *node;
    {
        write!(out, " {} on=", kind.keyword())?;
        write_expr_list(plan, out, conditions)?;
        write!(out, " {}=", if keyed { "key" } else { "rid" })?;
        write_expr(plan, out, rid)
    }
}
pub(crate) fn dependent_join(
    plan: &Plan,
    out: &mut dyn Write,
    node: &logical::DependentJoin,
) -> fmt::Result {
    let logical::DependentJoin { kind, conditions, .. } = *node;
    {
        write!(out, " {} on=", kind.keyword())?;
        write_expr_list(plan, out, conditions)
    }
}
pub(crate) fn cross_product(
    _plan: &Plan,
    _out: &mut dyn Write,
    _node: &logical::CrossProduct,
) -> fmt::Result {
    Ok(())
}
pub(crate) fn materialized_cte(
    plan: &Plan,
    out: &mut dyn Write,
    node: &logical::MaterializedCte,
) -> fmt::Result {
    let logical::MaterializedCte { name, cte, columns, .. } = *node;
    {
        out.write_char(' ')?;
        write_identifier(out, plan.string(name))?;
        write!(out, " @{cte} ")?;
        write_schema(plan, out, columns)
    }
}
pub(crate) fn cte_scan(plan: &Plan, out: &mut dyn Write, node: &logical::CteScan) -> fmt::Result {
    let logical::CteScan { index, cte, name, columns } = *node;
    {
        out.write_char(' ')?;
        write_identifier(out, plan.string(name))?;
        write!(out, " @{cte} #{index} ")?;
        write_schema(plan, out, columns)
    }
}
pub(crate) fn recursive_cte(
    plan: &Plan,
    out: &mut dyn Write,
    node: &logical::RecursiveCte,
) -> fmt::Result {
    let logical::RecursiveCte {
        index,
        cte,
        name,
        all,
        columns,
        recurring,
        key,
        aggregates,
        folds,
        wanted,
        ..
    } = *node;
    {
        out.write_char(' ')?;
        write_identifier(out, plan.string(name))?;
        let quantifier = if all { "ALL" } else { "DISTINCT" };
        write!(out, " @{cte} @{recurring} {quantifier} ")?;
        if !key.is_empty() {
            let positions: Vec<String> =
                plan.position_list(key).iter().map(u32::to_string).collect();
            write!(out, "KEY ({}) ", positions.join(", "))?;
        }
        if !aggregates.is_empty() {
            out.write_str("FOLD (")?;
            let calls = plan.field_list(aggregates);
            for (at, (call, fold)) in
                calls.iter().zip(plan.position_list(folds).chunks(2)).enumerate()
            {
                if at > 0 {
                    out.write_str(", ")?;
                }
                write!(out, "{} ", fold[0])?;
                write_identifier(out, &call.name)?;
                write!(out, " {} {}", fold[1], call.ty)?;
            }
            out.write_str(") ")?;
        }
        if let Some(wanted) = wanted {
            write!(out, "WANTED {wanted} ")?;
        }
        write!(out, "#{index} ")?;
        write_schema(plan, out, columns)
    }
}
pub(crate) fn consistent(
    plan: &Plan,
    out: &mut dyn Write,
    node: &logical::Consistent,
) -> fmt::Result {
    let logical::Consistent { index, columns, reducer } = *node;
    {
        write!(out, " #{index} ")?;
        write_schema(plan, out, columns)?;
        write_reducer(plan, plan.reducer(reducer), out)
    }
}
pub(crate) fn set_op(_plan: &Plan, out: &mut dyn Write, node: &logical::SetOp) -> fmt::Result {
    let logical::SetOp { kind, all, index, .. } = *node;
    {
        let quantifier = if all { "ALL" } else { "DISTINCT" };
        write!(out, " {} {quantifier} #{index}", kind.keyword())
    }
}
