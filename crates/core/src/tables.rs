//! What all SQL sinks have in common.

use std::collections::HashSet;

use crate::{
    error::SinkError,
    types::{Record, Table},
};

/// Columns that every table starts with.
pub const POSITION: [&str; 4] = ["block_number", "block_hash", "tx_hash", "log_index"];

/// Makes sure that the names are safe to use in SQL text and do not clash.
pub fn check_tables(tables: &[Table]) -> Result<(), SinkError> {
    let mut names = HashSet::new();
    for table in tables {
        validate_name("table", &table.name)?;
        if !names.insert(&table.name) {
            return Err(SinkError::Invalid(format!(
                "table {:?} is used twice",
                table.name
            )));
        }
        let mut columns = HashSet::from(POSITION);
        for column in &table.columns {
            validate_name("column", &column.name)?;
            if !columns.insert(&column.name) {
                return Err(SinkError::Invalid(format!(
                    "table {:?} would have two columns named {:?}",
                    table.name, column.name
                )));
            }
        }
    }
    Ok(())
}

/// Names go into SQL text, so only plain lowercase identifiers pass.
fn validate_name(kind: &str, name: &str) -> Result<(), SinkError> {
    let mut chars = name.chars();
    let valid = name.len() <= 63
        && chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(SinkError::Invalid(format!(
            "{kind} name {name:?} must be 1-63 characters of a-z, 0-9 and _, starting with a letter"
        )))
    }
}

/// Splits records by the table they go into.
pub fn group_by_table(records: &[Record], tables: usize) -> Result<Vec<Vec<&Record>>, SinkError> {
    let mut by_table = vec![vec![]; tables];
    for record in records {
        let Some(records) = by_table.get_mut(record.table) else {
            return Err(SinkError::Invalid(format!(
                "a record is for table {}, but there are only {tables}",
                record.table
            )));
        };
        records.push(record);
    }
    Ok(by_table)
}

#[cfg(test)]
mod tests {
    use crate::types::{Column, ColumnType};

    use super::*;

    fn table(name: &str, columns: &[(&str, ColumnType)]) -> Table {
        Table {
            name: name.into(),
            columns: columns
                .iter()
                .map(|&(name, ty)| Column {
                    name: name.into(),
                    ty,
                })
                .collect(),
        }
    }

    #[test]
    fn tables_must_not_clash() {
        let ty = ColumnType::Bytes;
        assert!(check_tables(&[table("a", &[("from", ty)]), table("b", &[("from", ty)])]).is_ok());
        for bad in [
            vec![table("a", &[]), table("a", &[])],
            vec![table("a", &[("x", ty), ("x", ty)])],
            vec![table("a", &[("block_number", ty)])],
            vec![table("a", &[("x\"", ty)])],
        ] {
            assert!(check_tables(&bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn names_cannot_inject_sql() {
        for good in ["transfers", "t", "usdc_2024"] {
            assert!(validate_name("table", good).is_ok(), "{good}");
        }
        let long = "a".repeat(64);
        for bad in [
            "",
            "1a",
            "_a",
            "A",
            "a-b",
            "a b",
            "a;drop table x",
            "a\"",
            "é",
            &long,
        ] {
            assert!(validate_name("table", bad).is_err(), "{bad}");
        }
    }
}
