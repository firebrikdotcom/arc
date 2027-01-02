//! Whether the tables that a store uses are there, without changing anything: for a server that
//! starts in standby, next to one that writes. Indexes, keys and triggers are not checked, because
//! reads work without them.
use crate::sqlx;
use sqlx::Row as _;

/// A table with the columns that must exist. A column with a type must have exactly that one.
pub(crate) type Table = (
    &'static str,
    &'static [(&'static str, Option<&'static str>)],
);

/// Columns whose type does not matter here.
macro_rules! columns {
    ($($name:literal $(: $kind:literal)?),* $(,)?) => {
        &[$(($name, columns!(@kind $($kind)?))),*]
    };
    (@kind) => { None };
    (@kind $kind:literal) => { Some($kind) };
}
pub(crate) use columns;

/// Catalog reads only. The names resolve through the `search_path`, as those of the stores do.
const COLUMNS: &str = "
SELECT r.tbl, r.col, r.kind, to_regclass(r.tbl) IS NOT NULL AS has_table,
       format_type(a.atttypid, a.atttypmod) AS found
FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY AS r(tbl, col, kind, n)
LEFT JOIN pg_attribute a
       ON a.attrelid = to_regclass(r.tbl) AND a.attname = r.col AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY r.n";

/// Every table and column of `tables` that is missing, or has another type than `tables` says, in one message; `None`
/// when the schema fits.
pub(crate) async fn misfit(
    executor: impl sqlx::PgExecutor<'_>,
    tables: &[Table],
) -> Result<Option<String>, sqlx::Error> {
    let (mut names, mut columns, mut kinds) = (Vec::new(), Vec::new(), Vec::new());
    for (table, required) in tables {
        for (column, kind) in *required {
            names.push(*table);
            columns.push(*column);
            kinds.push(*kind);
        }
    }
    let rows = sqlx::query(COLUMNS)
        .bind(names)
        .bind(columns)
        .bind(kinds)
        .fetch_all(executor)
        .await?;
    let mut problems: Vec<String> = Vec::new();
    for row in rows {
        let (table, column): (String, String) = (row.try_get("tbl")?, row.try_get("col")?);
        let found: Option<String> = row.try_get("found")?;
        let kind: Option<String> = row.try_get("kind")?;
        let problem = match (found, kind) {
            _ if !row.try_get::<bool, _>("has_table")? => table,
            (None, _) => format!("{table}.{column}"),
            (Some(found), Some(kind)) if found != kind => {
                format!("{table}.{column} as {kind} (it is {found})")
            }
            _ => continue,
        };
        if problems.last() != Some(&problem) {
            problems.push(problem);
        }
    }
    Ok((!problems.is_empty()).then(|| {
        format!(
            "the database schema does not fit this version of Arc: missing {}. Nothing was changed. \
             Run the migrations, or start one server without standby",
            problems.join(", ")
        )
    }))
}
