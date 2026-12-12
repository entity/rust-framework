//! Aggregates of a model's related rows.
//!
//! A relation's count can filter and order a query. The `with_count` method and its relatives
//! load counts, sums, maximums, minimums, and averages into a relation field.

use serde::Serialize;
use serde::de::DeserializeOwned;

use super::ComparableTo;
use super::loaded::Aggregates;
use crate::Result;
use crate::db::{Condition, Decode, Direction, Expr, IntoExpr, Order, Row};
use crate::numeric::Decimal;
use crate::time::Timestamp;
use crate::time::civil::{Date, DateTime, Time};

/// The alias of the computed value in the query that `with_count` and its relatives run.
pub(super) const AGGREGATE: &str = "laravel_aggregate";

/// The number of a model's related rows, such as `User::posts.count()`, which a query computes
/// for each row it reads.
///
/// Compare the count with a number to filter a query by it, or call `asc` or `desc` to order by
/// it:
///
/// ```no_run
/// # use laravel::model::{HasMany, Relation, model};
/// # #[model] pub struct User { pub id: i64, pub admin: bool, #[has_many] pub posts: HasMany<Post> }
/// # #[model] pub struct Post { pub id: i64, pub user_id: i64, pub votes: i64 }
/// # async fn example() -> laravel::Result<()> {
/// let prolific = User::query().filter(User::posts.count().ge(3)).get().await?;
///
/// let popular = User::query()
///     .filter(User::posts.count_where(Post::votes.gt(10)).ge(3) | User::admin.eq(true))
///     .order_by(User::posts.count().desc())
///     .get()
///     .await?;
/// # Ok(()) }
/// ```
///
/// A comparison only accepts a whole number:
///
/// ```compile_fail
/// # use laravel::model::{HasMany, Relation, model};
/// # #[model] pub struct User { pub id: i64, #[has_many] pub posts: HasMany<Post> }
/// # #[model] pub struct Post { pub id: i64, pub user_id: i64 }
/// let condition = User::posts.count().ge("3");
/// ```
#[derive(Clone, Debug)]
#[must_use = "a count does nothing until a query compares or orders by it"]
pub struct RelationCount(Expr);

impl RelationCount {
    pub(super) const fn new(subquery: Expr) -> Self {
        Self(subquery)
    }

    /// Matches rows whose count equals `count`.
    pub fn eq(self, count: impl ComparableTo<u64>) -> Condition {
        self.0.eq(count.into_expr())
    }

    /// Matches rows whose count doesn't equal `count`.
    pub fn ne(self, count: impl ComparableTo<u64>) -> Condition {
        self.0.ne(count.into_expr())
    }

    /// Matches rows whose count is less than `count`.
    pub fn lt(self, count: impl ComparableTo<u64>) -> Condition {
        self.0.lt(count.into_expr())
    }

    /// Matches rows whose count is less than or equal to `count`.
    pub fn le(self, count: impl ComparableTo<u64>) -> Condition {
        self.0.le(count.into_expr())
    }

    /// Matches rows whose count is greater than `count`.
    pub fn gt(self, count: impl ComparableTo<u64>) -> Condition {
        self.0.gt(count.into_expr())
    }

    /// Matches rows whose count is greater than or equal to `count`.
    pub fn ge(self, count: impl ComparableTo<u64>) -> Condition {
        self.0.ge(count.into_expr())
    }

    /// Matches rows whose count is between `low` and `high`, including both ends.
    pub fn between(self, low: impl ComparableTo<u64>, high: impl ComparableTo<u64>) -> Condition {
        self.0.between(low.into_expr(), high.into_expr())
    }

    /// Orders by the count, smallest first.
    pub fn asc(self) -> Order {
        self.0.order(Direction::Asc)
    }

    /// Orders by the count, largest first.
    pub fn desc(self) -> Order {
        self.0.order(Direction::Desc)
    }
}

impl IntoExpr for RelationCount {
    fn into_expr(self) -> Expr {
        self.0
    }
}

impl From<RelationCount> for Order {
    fn from(count: RelationCount) -> Self {
        count.asc()
    }
}

/// A column type that `with_sum` adds up and `with_avg` averages.
///
/// Integers, floats, and `Decimal` implement it, as do a `Newtype`
/// over one of them and an `Option` of any of these.
#[diagnostic::on_unimplemented(
    message = "`with_sum` and `with_avg` can't compute over a `{Self}` column",
    label = "expected a column of numbers",
    note = "sum and average a column of integers, floats, or `Decimal`s"
)]
pub trait Numeric {
    /// The type of the sum: an `i64` for integers, an `f64` for floats, a `Decimal` for decimals,
    /// and the wrapped type's sum for a newtype.
    type Sum: Decode + Serialize + DeserializeOwned + Default + Send + 'static;
}

/// A column type that `with_max` and `with_min` pick a value from.
///
/// Numbers, text, dates, and times implement it, as do a `Newtype`
/// over one of them and an `Option` of any of these.
#[diagnostic::on_unimplemented(
    message = "`with_max` and `with_min` can't compare `{Self}` values",
    label = "expected a column of numbers, text, dates, or times",
    note = "pick the largest or smallest value of a column of numbers, text, dates, or times"
)]
pub trait Ordered {
    /// The column's type, without its `Option`.
    type Value: Decode + Serialize + DeserializeOwned + Send + 'static;
}

macro_rules! numeric {
    ($($column:ty => $sum:ty;)*) => { $(
        impl Numeric for $column {
            type Sum = $sum;
        }
    )* };
}

impl<T: Numeric> Numeric for Option<T> {
    type Sum = T::Sum;
}

numeric! {
    i8 => i64;
    i16 => i64;
    i32 => i64;
    i64 => i64;
    u8 => i64;
    u16 => i64;
    u32 => i64;
    u64 => i64;
    f32 => f64;
    f64 => f64;
    Decimal => Decimal;
}

macro_rules! ordered {
    ($($column:ty),*) => { $(
        impl Ordered for $column {
            type Value = $column;
        }
    )* };
}

impl<T: Ordered> Ordered for Option<T> {
    type Value = T::Value;
}

ordered!(
    i8, i16, i32, i64, u8, u16, u32, u64, f32, f64, Decimal, String, Timestamp, Date, DateTime, Time
);

/// An aggregate function that `with_sum`, `with_max`, `with_min`, and `with_avg` compute over a
/// column of the related rows.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Function {
    Sum,
    Max,
    Min,
    Avg,
}

impl Function {
    pub(super) const ALL: [Self; 4] = [Self::Sum, Self::Max, Self::Min, Self::Avg];

    /// Returns the function's name in SQL. The key a model serializes the value under, such as
    /// `posts_sum_votes`, also contains it.
    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::Sum => "sum",
            Self::Max => "max",
            Self::Min => "min",
            Self::Avg => "avg",
        }
    }

    /// Returns the name of the method that computes the function, for error messages.
    pub(super) const fn method(self) -> &'static str {
        match self {
            Self::Sum => "with_sum",
            Self::Max => "with_max",
            Self::Min => "with_min",
            Self::Avg => "with_avg",
        }
    }
}

/// The value that one call to `with_count`, `with_exists`, `with_sum`, `with_max`, `with_min`,
/// or `with_avg` computes for each parent from its related rows.
#[doc(hidden)]
#[derive(Clone, Debug)]
pub enum Aggregate {
    Count,
    Exists,
    Column {
        function: Function,
        /// The column's name, without its table.
        name: &'static str,
        column: Expr,
        /// Decodes the value from a parent's aggregate row under the given alias, or from `None`
        /// when the parent has no related rows.
        decode: fn(Option<&Row>, &str) -> Result<serde_json::Value>,
    },
}

impl Aggregate {
    pub(super) fn sum<T: Numeric>(name: &'static str, column: Expr) -> Self {
        Self::Column {
            function: Function::Sum,
            name,
            column,
            decode: decode_sum::<T::Sum>,
        }
    }

    /// Returns an average. The query builder computes it as a float on every database.
    pub(super) fn avg(name: &'static str, column: Expr) -> Self {
        Self::Column {
            function: Function::Avg,
            name,
            column,
            decode: decode_value::<f64>,
        }
    }

    pub(super) fn extreme<T: Ordered>(function: Function, name: &'static str, column: Expr) -> Self {
        Self::Column {
            function,
            name,
            column,
            decode: decode_value::<T::Value>,
        }
    }

    /// Returns the aggregate expression computed over a parent's related rows.
    pub(super) fn expr(&self) -> Expr {
        match self {
            Self::Count => crate::db::col("*").count(),
            Self::Exists => crate::db::col("*").count().gt(0).into_expr(),
            Self::Column { function, column, .. } => match function {
                Function::Sum => column.clone().sum(),
                Function::Max => column.clone().max(),
                Function::Min => column.clone().min(),
                Function::Avg => column.clone().avg(),
            },
        }
    }

    /// Returns the value to select from each parent's related rows, under the alias
    /// [`AGGREGATE`].
    pub(super) fn select(&self) -> crate::db::Selection {
        self.expr().alias(AGGREGATE)
    }

    /// Returns the column and ordering direction for a `max` or `min` aggregate, or `None` for any
    /// other aggregate.
    pub(super) fn extreme_column(&self) -> Option<(&Expr, Direction)> {
        match self {
            Self::Column {
                function: Function::Max,
                column,
                ..
            } => Some((column, Direction::Desc)),
            Self::Column {
                function: Function::Min,
                column,
                ..
            } => Some((column, Direction::Asc)),
            _ => None,
        }
    }

    /// Returns whether `aggregates` already hold the value that this aggregate computes.
    pub(super) fn held_by(&self, aggregates: &Aggregates) -> bool {
        match self {
            Self::Count => aggregates.count.is_some(),
            Self::Exists => aggregates.exists.is_some(),
            Self::Column { function, name, .. } => aggregates.value(*function, name).is_some(),
        }
    }

    /// Returns whether `self` and `other` populate the same aggregate slot on a relation field.
    pub(super) fn same_slot(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Count, Self::Count) | (Self::Exists, Self::Exists) => true,
            (
                Self::Column {
                    function: a, name: an, ..
                },
                Self::Column {
                    function: b, name: bn, ..
                },
            ) => a == b && an == bn,
            _ => false,
        }
    }

    /// Puts a known `exists` boolean directly into `aggregates`.
    pub(super) fn put_exists(aggregates: &mut Aggregates, exists: bool) {
        aggregates.exists = Some(exists);
    }

    /// Puts the value computed for one parent into its relation field. The `row` is the parent's
    /// aggregate row, or `None` when the parent has no related rows.
    pub(super) fn put(&self, aggregates: &mut Aggregates, row: Option<&Row>) -> Result<()> {
        self.put_from(aggregates, row, AGGREGATE)
    }

    /// Like [`Self::put`], reading the computed column under `alias`.
    pub(super) fn put_from(&self, aggregates: &mut Aggregates, row: Option<&Row>, alias: &str) -> Result<()> {
        let count = || -> Result<u64> { row.map_or(Ok(0), |row| row.try_get(alias)) };
        match self {
            Self::Count => aggregates.count = Some(count()?),
            Self::Exists => aggregates.exists = Some(row.map_or(Ok(false), |row| row.try_get(alias))?),
            Self::Column {
                function, name, decode, ..
            } => aggregates.set_value(*function, name, decode(row, alias)?),
        }

        Ok(())
    }
}

/// Decodes a sum. The sum is 0 when no row has a value, rather than SQL's NULL.
fn decode_sum<S: Decode + Serialize + Default>(row: Option<&Row>, alias: &str) -> Result<serde_json::Value> {
    let sum = match row {
        Some(row) => row.try_get::<Option<S>>(alias)?.unwrap_or_default(),
        None => S::default(),
    };
    Ok(serde_json::to_value(sum)?)
}

/// Decodes a maximum, minimum, or average. The value is null when no row has a value.
fn decode_value<V: Decode + Serialize>(row: Option<&Row>, alias: &str) -> Result<serde_json::Value> {
    let value = match row {
        Some(row) => row.try_get::<Option<V>>(alias)?,
        None => None,
    };
    Ok(serde_json::to_value(value)?)
}
