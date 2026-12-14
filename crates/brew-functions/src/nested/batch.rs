//! Original vector specializations and counted value fallback for the nested family.
use crate::nested::aggregate::ListAggregate;
use crate::nested::{folds, lists, maps, structs, subscript, variant};
use brew_common::{Error, LogicalType, Result, Value};
use brew_vector::{Form, Vector};
pub fn call<V: AsRef<Vector>>(
    name: &str,
    args: &[V],
    returns: &LogicalType,
    rows: usize,
    aggregate: Option<&dyn ListAggregate>,
) -> Result<Vector> {
    if rows == 0 {
        return Vector::from_values(returns.clone(), &[]);
    }
    if name == "list_aggr" {
        let aggregate = aggregate.ok_or_else(|| {
            Error::internal("list_aggr requires the selected aggregate capability")
        })?;
        return match args {
            [list, name] => aggregate.evaluate(&[list.as_ref(), name.as_ref()], returns, rows),
            _ => {
                let refs = args.iter().map(AsRef::as_ref).collect::<Vec<_>>();
                aggregate.evaluate(&refs, returns, rows)
            }
        };
    }
    if args.iter().all(|a| a.as_ref().form() == Form::Constant) {
        let values = args.iter().map(|a| a.as_ref().try_value_at(0)).collect::<Result<Vec<_>>>()?;
        return Ok(Vector::constant(
            returns.clone(),
            value(name, &values, returns, aggregate)?,
            rows,
        ));
    }
    if let Some(answer) = folds::vectorized(name, args, returns, rows)? {
        return Ok(answer);
    }
    if let Some(answer) = lists::vectorized(name, args, returns, rows)? {
        return Ok(answer);
    }
    if let Some(answer) = structs::vectorized(name, args, returns)? {
        return Ok(answer);
    }
    let left = args.first().map_or(Form::Flat, |a| a.as_ref().form());
    crate::common::fallback::record(
        crate::common::fallback::Kernel::Scalar,
        left,
        args.get(1).map_or(left, |a| a.as_ref().form()),
    );
    let mut values = Vec::with_capacity(rows);
    let mut operands = Vec::with_capacity(args.len());
    // row at a time: layouts without an existing native loop retain the original counted fallback.
    for row in 0..rows {
        operands.clear();
        for arg in args {
            operands.push(arg.as_ref().try_value_at(row)?);
        }
        values.push(value(name, &operands, returns, aggregate)?);
    }
    Vector::from_values(returns.clone(), &values)
}
pub fn value(
    name: &str,
    args: &[Value],
    returns: &LogicalType,
    aggregate: Option<&dyn ListAggregate>,
) -> Result<Value> {
    if let Some(value) = crate::nested::pg_array::call(name, args, returns)? {
        return Ok(value);
    }
    if let Some(value) = variant::call(name, args)? {
        return Ok(value);
    }
    if let Some(value) = structs::value(name, args, returns)? {
        return Ok(value);
    }
    if matches!(name, "list_value" | "array_value") {
        let (LogicalType::List(element) | LogicalType::Array(element, _)) = returns else {
            return Err(Error::internal(format!("{name} returning {returns}")));
        };
        return Ok(Value::List { element: (**element).clone(), values: args.to_vec() });
    }
    if name == "list_concat" {
        let LogicalType::List(element) = returns else {
            return Err(Error::internal(format!("list_concat returning {returns}")));
        };
        let mut values = Vec::new();
        let mut seen = false;
        for arg in args {
            if let Value::List { values: held, .. } = arg {
                seen = true;
                values.extend(held.iter().cloned());
            }
        }
        return Ok(if seen {
            Value::List { element: (**element).clone(), values }
        } else {
            Value::Null
        });
    }
    if let Some(answer) = lists::before_nulls(name, args, returns) {
        return answer;
    }
    if let Some(answer) = maps::before_nulls(name, args, returns) {
        return answer;
    }
    if args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    if let Some(answer) = lists::value(name, args, returns) {
        return answer;
    }
    if let Some(answer) = folds::value(name, args) {
        return answer;
    }
    if let Some(answer) = maps::value(name, args, returns) {
        return answer;
    }
    if name == "list_aggr" {
        return aggregate
            .ok_or_else(|| Error::internal("list_aggr requires the selected aggregate capability"))?
            .value(args, returns);
    }
    match (name, args) {
        ("repeat", [held, count]) => lists::repeat(held, count, returns),
        ("||", [Value::List { values: left, .. }, Value::List { values: right, .. }]) => {
            let LogicalType::List(element) = returns else {
                return Err(Error::internal(format!("|| returning {returns}")));
            };
            let mut values = left.clone();
            values.extend(right.iter().cloned());
            Ok(Value::List { element: (**element).clone(), values })
        }
        ("length" | "array_length", [Value::List { values, .. }]) => {
            Ok(Value::BigInt(elements(values)))
        }
        ("array_length", [Value::List { values, .. }, dimension]) => {
            if dimension.as_i64() != Some(1) {
                return Err(Error::not_implemented(
                    "array_length for lists with dimensions other than 1 not implemented",
                ));
            }
            Ok(Value::BigInt(elements(values)))
        }
        ("array_extract", [target, index]) => subscript::extract(target, index),
        ("array_slice", [target, begin, end]) => subscript::slice(target, begin, end, None),
        ("array_slice", [target, begin, end, step]) => {
            subscript::slice(target, begin, end, Some(step))
        }
        _ => Err(Error::not_implemented(format!(
            "the {name} function with {} arguments",
            args.len()
        ))),
    }
}
fn elements(values: &[Value]) -> i64 {
    i64::try_from(values.len()).unwrap_or(i64::MAX)
}

/// Names recognized only by the temporary compatibility entry; execution uses selected definitions.
pub fn is_name(name: &str) -> bool {
    matches!(
        name,
        "<->"
            | "<=>"
            | "__brew_pg_array_fill"
            | "__brew_pg_array_slice"
            | "__brew_pg_array_subscript"
            | "array_cosine_distance"
            | "array_cosine_similarity"
            | "array_cross_product"
            | "array_distance"
            | "array_dot_product"
            | "array_extract"
            | "array_inner_product"
            | "array_length"
            | "array_negative_dot_product"
            | "array_negative_inner_product"
            | "array_slice"
            | "array_value"
            | "cardinality"
            | "contains"
            | "flatten"
            | "length"
            | "list_aggr"
            | "list_concat"
            | "list_contains"
            | "list_cosine_distance"
            | "list_cosine_similarity"
            | "list_distance"
            | "list_distinct"
            | "list_dot_product"
            | "list_grade_up"
            | "list_has_all"
            | "list_has_any"
            | "list_inner_product"
            | "list_intersect"
            | "list_negative_dot_product"
            | "list_negative_inner_product"
            | "list_position"
            | "list_resize"
            | "list_reverse"
            | "list_reverse_sort"
            | "list_select"
            | "list_sort"
            | "list_unique"
            | "list_value"
            | "list_where"
            | "list_zip"
            | "map"
            | "map_concat"
            | "map_contains"
            | "map_contains_entry"
            | "map_contains_value"
            | "map_entries"
            | "map_extract"
            | "map_extract_value"
            | "map_from_entries"
            | "map_keys"
            | "map_values"
            | "pg_quantified_all"
            | "pg_quantified_any"
            | "repeat"
            | "struct_concat"
            | "struct_contains"
            | "struct_extract"
            | "struct_insert"
            | "struct_keys"
            | "struct_pack"
            | "struct_position"
            | "struct_update"
            | "struct_values"
            | "union_extract"
            | "union_tag"
            | "union_value"
            | "variant_array_length"
            | "variant_comparator"
            | "variant_contains"
            | "variant_exists"
            | "variant_extract"
            | "variant_extract_string"
            | "variant_keys"
            | "variant_normalize"
            | "variant_type"
            | "variant_typeof"
            | "||"
    )
}
pub fn owns_vectors<V: AsRef<Vector>>(name: &str, args: &[V]) -> bool {
    if crate::nested::definition::shared_text(name) {
        return args.iter().any(|arg| {
            matches!(arg.as_ref().logical_type(), LogicalType::List(_) | LogicalType::Array(..))
        });
    }
    is_name(name)
}
pub fn owns_values(name: &str, args: &[Value], returns: &LogicalType) -> bool {
    if crate::nested::definition::shared_text(name) {
        return matches!(returns, LogicalType::List(_) | LogicalType::Array(..))
            || args.iter().any(|arg| matches!(arg, Value::List { .. }));
    }
    is_name(name)
}
