//! Keys, indexes, defaults, declared types, collations, generated columns, identities, checks,
//! foreign keys, and constraint ordering on [`Table`].

use brew_common::{DeclaredType, Error, Result};

use crate::keys::{ForeignKey, Identity, Key};
use crate::name::QualifiedName;
use crate::points::Points;

use super::Table;

impl Table {
    /// The primary key and the unique constraints.
    #[must_use]
    pub fn keys(&self) -> &[Key] {
        &self.keys
    }

    /// The indexes over it, in the order they were created.
    #[must_use]
    pub fn indexes(&self) -> &[crate::Index] {
        &self.indexes
    }

    /// Every key a write is checked against: the constraints, then each unique index over plain
    /// columns, which the pin checks the same way and with the same sentence.
    #[must_use]
    pub fn guards(&self) -> Vec<Key> {
        let mut guards = self.keys.clone();
        for index in self.indexes.iter().filter(|index| index.unique && index.plain) {
            guards.push(Key { columns: index.columns.clone(), primary: false });
        }
        guards
    }

    /// Adds an index, refusing a unique one over rows that already repeat a key.
    pub(crate) fn add_index(&mut self, index: crate::Index) -> Result<()> {
        if index.unique && index.plain {
            let key = Key { columns: index.columns.clone(), primary: false };
            if self.stored_keys(&key).is_err() {
                return Err(Error::constraint("Data contains duplicates on indexed column(s)"));
            }
        }
        self.indexes.push(index);
        self.seen = vec![None; self.guards().len()];
        // What is built is numbered by the place of each key and index among them.
        self.points = Points::default();
        Ok(())
    }

    /// Takes away the index at this place in [`Self::indexes`].
    pub(crate) fn drop_index(&mut self, at: usize) {
        self.indexes.remove(at);
        self.seen = vec![None; self.guards().len()];
        self.points = Points::default();
    }

    /// The `DEFAULT` of a column as the SQL of its expression, or `None` when it has none, which
    /// is a null.
    #[must_use]
    pub fn default(&self, column: usize) -> Option<&str> {
        self.defaults.get(column).and_then(Option::as_deref)
    }

    /// Declares the columns' defaults, one per column.
    pub fn set_defaults(&mut self, defaults: Vec<Option<String>>) {
        self.defaults = defaults;
    }

    /// The PostgreSQL type a column was declared with, or `None` when its declaration named no
    /// PostgreSQL type or the table was made from a query.
    #[must_use]
    pub fn declared_type(&self, column: usize) -> Option<DeclaredType> {
        self.types.get(column).copied().flatten()
    }

    /// Declares the columns' PostgreSQL types, one per column.
    pub fn set_types(&mut self, types: Vec<Option<DeclaredType>>) {
        self.types = types;
    }

    /// The collation a column was declared with, as written, such as `nocase` or `NOACCENT.nocase`.
    #[must_use]
    pub fn collation(&self, column: usize) -> Option<&str> {
        self.collations.get(column).and_then(Option::as_deref)
    }

    /// Declares the columns' collations, one per column, or none when no column has one.
    pub fn set_collations(&mut self, collations: Vec<Option<String>>) {
        self.collations =
            if collations.iter().any(Option::is_some) { collations } else { Vec::new() };
    }

    /// The expression of a generated column as SQL, or `None` for a column that holds what is
    /// written to it.
    #[must_use]
    pub fn generated(&self, column: usize) -> Option<&str> {
        self.generated.get(column).and_then(Option::as_deref)
    }

    /// Whether any column is a generated one.
    #[must_use]
    pub fn has_generated(&self) -> bool {
        self.generated.iter().any(Option::is_some)
    }

    /// What the pin reports as the expression of a generated column, which is the expression cast
    /// to the column type, `CAST((a * 5) AS INTEGER)`.
    #[must_use]
    pub fn generation(&self, column: usize) -> Option<String> {
        let expression = self.generated(column)?;
        Some(format!("CAST({expression} AS {})", self.columns[column].ty))
    }

    /// Declares the columns' generated expressions, one per column.
    pub fn set_generated(&mut self, generated: Vec<Option<String>>) {
        self.generated = generated;
    }

    /// Whether a column is an identity column, and of which kind.
    #[must_use]
    pub fn identity(&self, column: usize) -> Option<Identity> {
        self.identities.get(column).copied().flatten()
    }

    /// Declares which columns are identity columns, one per column.
    pub fn set_identities(&mut self, identities: Vec<Option<Identity>>) {
        self.identities = identities;
    }

    /// The SQL of each `CHECK` constraint, in the order written.
    #[must_use]
    pub fn checks(&self) -> &[String] {
        &self.checks
    }

    /// The sequences its defaults use.
    #[must_use]
    pub fn sequences(&self) -> &[QualifiedName] {
        &self.sequences
    }

    /// Declares the sequences its defaults use.
    pub fn set_sequences(&mut self, sequences: Vec<QualifiedName>) {
        self.sequences = sequences;
    }

    /// Declares the table's `CHECK` constraints.
    pub fn set_checks(&mut self, checks: Vec<String>) {
        self.checks = checks;
    }

    /// The foreign keys this table's rows have to meet, in the order written.
    #[must_use]
    pub fn foreign(&self) -> &[ForeignKey] {
        &self.foreign
    }

    /// Declares the table's foreign keys.
    pub fn set_foreign(&mut self, foreign: Vec<ForeignKey>) {
        self.foreign = foreign;
    }

    /// Declares the order the table's constraints were written in.
    pub fn set_order(&mut self, order: Vec<crate::Constraint>) {
        self.order = order;
    }

    /// Declares which keys were written as constraints of the table rather than on a column, by
    /// place in [`Table::keys`].
    pub fn set_apart(&mut self, apart: Vec<usize>) {
        self.apart = apart;
    }

    /// Whether the key at `at` was written as a constraint of the table, `PRIMARY KEY (a)`, rather
    /// than on its column.
    #[must_use]
    pub fn written_apart(&self, at: usize) -> bool {
        self.apart.contains(&at)
    }

    /// Every constraint of the table, in the order the pin lists them.
    ///
    /// That is the order they were written in, then the `NOT NULL` of each column that has one
    /// nobody wrote, which is a primary key's or one an `ALTER` added. A constraint the kept order
    /// does not know about, because a change after the table was made added it, goes after the
    /// ones it does know, kind by kind.
    #[must_use]
    pub fn constraints(&self) -> Vec<crate::Constraint> {
        use crate::Constraint;
        let valid = |held: Constraint| match held {
            Constraint::Key(at) => at < self.keys.len(),
            Constraint::Check(at) => at < self.checks.len(),
            Constraint::Foreign(at) => at < self.foreign.len(),
            Constraint::NotNull(at) => self.columns.get(at).is_some_and(|field| field.not_null),
        };
        let rest = (0..self.keys.len()).map(Constraint::Key);
        let rest = rest.chain((0..self.checks.len()).map(Constraint::Check));
        let rest = rest.chain((0..self.foreign.len()).map(Constraint::Foreign));
        let rest = rest.chain((0..self.columns.len()).map(Constraint::NotNull));
        let mut out: Vec<Constraint> = Vec::new();
        for held in self.order.iter().copied().chain(rest) {
            if valid(held) && !out.contains(&held) {
                out.push(held);
            }
        }
        out
    }

    /// Declares the table's keys, which makes the columns of a primary key `NOT NULL` as well.
    ///
    /// # Errors
    ///
    /// If a key names a column the table does not have, or if the rows already held break one.
    pub fn set_keys(&mut self, keys: Vec<Key>) -> Result<()> {
        for key in &keys {
            for &column in &key.columns {
                let Some(field) = self.columns.get_mut(column) else {
                    return Err(Error::internal(format!("a key over column {column}")));
                };
                if key.primary {
                    field.not_null = true;
                }
            }
        }
        self.keys = keys;
        self.seen = vec![None; self.guards().len()];
        let seen = self.appended_keys(&[], false)?;
        self.hold_keys(seen);
        Ok(())
    }

    /// Adds sequences a default now uses to the ones the table depends on.
    pub(super) fn depend_on(&mut self, sequences: Vec<QualifiedName>) {
        for name in sequences {
            if !self.sequences.contains(&name) {
                self.sequences.push(name);
            }
        }
    }
}
