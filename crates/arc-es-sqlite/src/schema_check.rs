//! Whether the tables that a store uses are there, without changing anything: for a server that
//! starts in standby, next to one that writes. Indexes, keys and triggers are not checked, because
//! reads work without them.
use diesel::prelude::*;
use diesel::sql_types::Text;
use diesel::sqlite::SqliteConnection;

/// A table with the columns that must exist.
pub(crate) type Table = (&'static str, &'static [&'static str]);

#[derive(QueryableByName)]
struct Column {
    #[diesel(sql_type = Text)]
    name: String,
}

/// Every table and column of `tables` that is missing, in one message; `None` when the schema fits.
pub(crate) fn misfit(conn: &mut SqliteConnection, tables: &[Table]) -> QueryResult<Option<String>> {
    let mut missing = Vec::new();
    for (table, columns) in tables {
        let found: Vec<Column> = diesel::sql_query("SELECT name FROM pragma_table_info(?)")
            .bind::<Text, _>(table)
            .load(conn)?;
        if found.is_empty() {
            missing.push((*table).to_owned());
            continue;
        }
        for column in *columns {
            if !found.iter().any(|found| found.name == *column) {
                missing.push(format!("{table}.{column}"));
            }
        }
    }
    Ok((!missing.is_empty()).then(|| {
        format!(
            "the database schema does not fit this version of Arc: missing {}. Nothing was changed. \
             Run the migrations",
            missing.join(", ")
        )
    }))
}
