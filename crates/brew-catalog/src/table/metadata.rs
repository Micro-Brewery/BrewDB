//! Keys, indexes, defaults, declared types, collations, generated columns, identities, checks,
//! foreign keys, constraint ordering, and pure key-lookup predicates on [`TableMeta`].

use brew_common::{DeclaredType, Error, LogicalType, Result};

use crate::keys::{ForeignKey, Identity, Key};
use crate::name::QualifiedName;

use super::TableMeta;

impl TableMeta {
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

    /// Appends an index to this table's metadata.
    pub fn push_index_meta(&mut self, index: crate::Index) {
        self.indexes.push(index);
    }

    /// Removes the index at this place in [`Self::indexes`].
    pub fn drop_index_meta(&mut self, at: usize) {
        self.indexes.remove(at);
    }

    /// The `DEFAULT` of a column as the SQL of its expression, or `None` when it has none, which
    /// is a null.
    #[must_use]
    pub fn default(&self, column: usize) -> Option<&str> {
        self.defaults.get(column).and_then(Option::as_deref)
    }

    /// The raw defaults slice, one per column or empty when no column has one.
    #[must_use]
    pub fn raw_defaults(&self) -> &[Option<String>] {
        &self.defaults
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

    /// The raw declared PostgreSQL types slice, one per column or empty when none was declared.
    #[must_use]
    pub fn raw_types(&self) -> &[Option<DeclaredType>] {
        &self.types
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

    /// The raw generated expressions slice, one per column or empty when no column is generated.
    #[must_use]
    pub fn raw_generated(&self) -> &[Option<String>] {
        &self.generated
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

    /// The raw identity declarations slice, one per column or empty when no column is an identity.
    #[must_use]
    pub fn raw_identities(&self) -> &[Option<Identity>] {
        &self.identities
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

    /// The raw constraint ordering as declared.
    #[must_use]
    pub fn raw_order(&self) -> &[crate::Constraint] {
        &self.order
    }

    /// Declares the order the table's constraints were written in.
    pub fn set_order(&mut self, order: Vec<crate::Constraint>) {
        self.order = order;
    }

    /// The raw list of keys written as table-level constraints.
    #[must_use]
    pub fn raw_apart(&self) -> &[usize] {
        &self.apart
    }

    /// Declares which keys were written as constraints of the table rather than on a column, by
    /// place in [`TableMeta::keys`].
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

    /// Declares the table's keys, marking the columns of any primary key `NOT NULL`.
    ///
    /// # Errors
    ///
    /// If a key names a column the table does not have.
    pub fn apply_keys_meta(&mut self, keys: Vec<Key>) -> Result<()> {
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
        Ok(())
    }

    /// Which of the keys and plain unique indexes, in the order of [`Self::guards`], is over the
    /// columns `key` in any order, and its columns in its own order.
    #[must_use]
    pub fn held_key(&self, key: &[usize]) -> Option<(usize, &[usize])> {
        // The same columns in any order, which with as many of them as the key has is each once.
        let same = |held: &[usize]| {
            held.len() == key.len() && held.iter().all(|column| key.contains(column))
        };
        let unique = self.indexes.iter().filter(|index| index.unique && index.plain);
        self.keys
            .iter()
            .map(|held| held.columns.as_slice())
            .chain(unique.map(|index| index.columns.as_slice()))
            .enumerate()
            .find(|(_, held)| same(held))
    }

    /// The keys and plain indexes a read of a range over the front of a key reads through: those of
    /// [`Self::held_key`] in its order, then the plain indexes that are not unique. Each comes with
    /// its place among them and whether it is a key or a unique index.
    pub fn fronted(&self) -> impl Iterator<Item = (usize, &[usize], bool)> {
        let unique = self.indexes.iter().filter(|index| index.unique && index.plain);
        let other = self.indexes.iter().filter(|index| !index.unique && index.plain);
        self.keys
            .iter()
            .map(|held| (held.columns.as_slice(), true))
            .chain(unique.map(|index| (index.columns.as_slice(), true)))
            .chain(other.map(|index| (index.columns.as_slice(), false)))
            .enumerate()
            .map(|(which, (columns, unique))| (which, columns, unique))
    }

    /// The first of [`Self::fronted`] whose first columns are `front` in any order, followed by
    /// `next` when there is one, with its place, its columns and whether it is unique.
    #[must_use]
    pub fn front_of(&self, front: &[usize], next: Option<usize>) -> Option<(usize, &[usize], bool)> {
        self.fronted().find(|&(_, held, _)| {
            let width = front.len() + usize::from(next.is_some());
            held.len() >= width
                && held[..front.len()].iter().all(|column| front.contains(column))
                && next.is_none_or(|next| held[front.len()] == next)
        })
    }

    /// Whether a prefix lookup can read the rows whose columns `front` are given, through a key or
    /// an index whose next column is `next` when there is one, given values of their types.
    #[must_use]
    pub fn reads_front(&self, front: &[usize], next: Option<usize>) -> bool {
        let distinct = front.iter().enumerate().all(|(at, column)| !front[..at].contains(column));
        !front.is_empty()
            && distinct
            && next.is_none_or(|next| !front.contains(&next) && self.orders_by(next))
            && self.front_of(front, next).is_some()
    }

    /// Whether the normalized form of a key sorts a column the way the plan does, for an order or
    /// a bound on it: integers, dates, timestamps and text by its bytes. A float has two zeros and
    /// any number of NaNs, and the rest are left to the plan.
    fn orders_by(&self, column: usize) -> bool {
        self.columns.get(column).is_some_and(|field| {
            matches!(
                field.ty,
                LogicalType::Boolean
                    | LogicalType::TinyInt
                    | LogicalType::SmallInt
                    | LogicalType::Integer
                    | LogicalType::BigInt
                    | LogicalType::Date
                    | LogicalType::Timestamp
                    | LogicalType::Varchar
            )
        })
    }

    /// Every column of a key or a plain index, which a write where the row is leaves alone, since
    /// the keys held for the next read would be wrong.
    #[must_use]
    pub fn keyed(&self) -> Vec<usize> {
        let mut keyed: Vec<usize> =
            self.fronted().flat_map(|(_, held, _)| held.iter().copied()).collect();
        keyed.sort_unstable();
        keyed.dedup();
        keyed
    }

    /// The columns of each key and plain unique index, each in its own order.
    #[must_use]
    pub fn point_keys(&self) -> Vec<&[usize]> {
        let unique = self.indexes.iter().filter(|index| index.unique && index.plain);
        self.keys
            .iter()
            .map(|held| held.columns.as_slice())
            .chain(unique.map(|index| index.columns.as_slice()))
            .collect()
    }

    /// Whether a point lookup can find a row by the columns `key`, given values of their types.
    #[must_use]
    pub fn finds_by(&self, key: &[usize]) -> bool {
        self.held_key(key).is_some()
    }

    /// Whether a range lookup can read the rows in the order of the one column `key`, given a
    /// bound of its type.
    #[must_use]
    pub fn ranges_by(&self, key: usize) -> bool {
        let ranged = self.columns.get(key).is_some_and(|field| {
            matches!(field.ty, LogicalType::Integer | LogicalType::BigInt | LogicalType::Varchar)
        });
        ranged && self.held_key(&[key]).is_some_and(|(_, held)| held == [key])
    }

    /// The column lists of every non-unique plain index on this table, in creation order.
    #[must_use]
    pub fn non_unique_plain_indexes(&self) -> Vec<Vec<usize>> {
        self.indexes
            .iter()
            .filter(|index| !index.unique && index.plain)
            .map(|index| index.columns.clone())
            .collect()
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
