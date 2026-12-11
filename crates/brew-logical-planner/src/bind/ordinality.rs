//! `WITH ORDINALITY`, which gives a function in `FROM` one more column that numbers its rows from
//! 1. Both dialects have it, and both name the column `ordinality`.
//!
//! The number is made by the operator of the call, which knows the place of each row it makes. A
//! series knows it from the position of the value, and an unnest and a JSON walk count the rows
//! of each input row. A call to any other function is refused rather than numbered by a window,
//! because the order of the rows above a scan is not the order the call made them in.

use crate::plan as logical;
use crate::plan::{ColumnBinding, NodeRef};
use brew_common::{Error, Field, LogicalType, Result};
use brew_functions::TableFunction;

use crate::bind::binder::Binder;
use crate::bind::scope::{Scope, Visible};

/// The name of the column of `WITH ORDINALITY`.
pub(crate) const ORDINALITY: &str = "ordinality";

impl Binder<'_> {
    /// Adds the column of `WITH ORDINALITY` to the call that `node` is, and to its scope.
    pub(crate) fn number_rows(&mut self, node: NodeRef, scope: &mut Scope) -> Result<()> {
        let binding = self.ordinality_column(node)?;
        let table = scope.columns.first().map(|column| column.table.clone()).unwrap_or_default();
        scope.push(Visible {
            table,
            name: ORDINALITY.to_owned(),
            binding,
            ty: LogicalType::BigInt,
            not_null: true,
            key: None,
            default: None,
            origin: None,
            qualified: false,
            also: None,
            hidden: false,
            using: None,
        });
        Ok(())
    }

    /// Marks the call that `node` is as one that numbers its rows, and gives the binding of the
    /// number.
    pub(crate) fn ordinality_column(&mut self, node: NodeRef) -> Result<ColumnBinding> {
        let relation = self.plan().node(node);
        let fields = relation
            .downcast_ref::<logical::TableFunction>()
            .map(|call| (call.index, call.function, call.columns))
            .or_else(|| {
                relation
                    .downcast_ref::<logical::LateralFunction>()
                    .map(|call| (call.index, call.function, call.columns))
            });
        let Some((index, function, columns)) = fields else {
            return Err(Error::not_implemented(
                "WITH ORDINALITY for a call that is not a table function",
            ));
        };
        let name = self.plan().string(function).to_owned();
        let numbered = matches!(
            TableFunction::lookup(&name),
            Some(
                TableFunction::Range
                    | TableFunction::GenerateSeries
                    | TableFunction::Unnest
                    | TableFunction::JsonEach
                    | TableFunction::JsonTree
            )
        );
        if !numbered {
            return Err(unnumbered(&name));
        }
        let mut fields = self.plan().field_list(columns).to_vec();
        let at = u32::try_from(fields.len()).map_err(|_| Error::internal("a column count"))?;
        fields.push(Field::new(ORDINALITY, LogicalType::BigInt));
        let widened = self.plan_mut().add_fields(&fields);
        {
            let matched_relation = self.plan_mut().node_mut(node);

            if let Some((columns, ordinality)) = if matched_relation.is::<logical::TableFunction>()
            {
                matched_relation
                    .downcast_mut::<logical::TableFunction>()
                    .map(|logical::TableFunction { columns, ordinality, .. }| (columns, ordinality))
            } else {
                matched_relation.downcast_mut::<logical::LateralFunction>().map(
                    |logical::LateralFunction { columns, ordinality, .. }| (columns, ordinality),
                )
            } {
                {
                    *columns = widened;
                    *ordinality = true;
                }
            } else {
                return Err(Error::internal("the call changed while it was numbered"));
            }
        }
        Ok(ColumnBinding::new(index, at))
    }
}

/// The error for `WITH ORDINALITY` on a call whose rows are not numbered.
pub(crate) fn unnumbered(name: &str) -> Error {
    Error::not_implemented(format!("WITH ORDINALITY for {name}"))
}
