use anyhow::{bail, ensure, Context, Result};

use super::{ColValue, MssqlColType, MssqlTableSqlBuilder, RowData, RowType};

impl MssqlTableSqlBuilder<'_> {
    pub fn get_revise_sql(&self, row: &RowData, match_full_row: bool) -> Result<Option<String>> {
        let table = self.table_name();
        let mut columns = Vec::new();
        let mut values = Vec::new();
        let mut assignments = Vec::new();
        if row.row_type != RowType::Delete {
            let after = row.require_after()?;
            for col in &self.tb_meta.basic.cols {
                let Some(value) = after.get(col) else {
                    continue;
                };
                if !self.tb_meta.is_writable_col(col) {
                    continue;
                }
                let name = self.escape(col);
                if row.row_type == RowType::Insert {
                    columns.push(name);
                    values.push(literal(self.tb_meta.get_col_type(col)?, value)?);
                } else if self.tb_meta.identity_col.as_ref() != Some(col) {
                    assignments.push(format!(
                        "{name} = {}",
                        literal(self.tb_meta.get_col_type(col)?, value)?
                    ));
                }
            }
            if row.row_type == RowType::Insert {
                let insert = if columns.is_empty() {
                    format!("INSERT INTO {table} DEFAULT VALUES;")
                } else {
                    format!(
                        "INSERT INTO {table} ({}) VALUES ({});",
                        columns.join(", "),
                        values.join(", ")
                    )
                };
                if self
                    .tb_meta
                    .identity_col
                    .as_ref()
                    .is_some_and(|col| after.contains_key(col))
                {
                    return Ok(Some(format!("SET IDENTITY_INSERT {table} ON; BEGIN TRY {insert} END TRY BEGIN CATCH SET IDENTITY_INSERT {table} OFF; THROW; END CATCH; SET IDENTITY_INSERT {table} OFF;")));
                }
                return Ok(Some(insert));
            }
            if assignments.is_empty() {
                return Ok(None);
            }
        }

        let before = row.require_before()?;
        let match_cols = if match_full_row {
            &self.tb_meta.basic.cols
        } else {
            &self.tb_meta.basic.id_cols
        };
        ensure!(
            !match_cols.is_empty(),
            "missing MSSQL repair key for {table}"
        );
        let mut predicates = Vec::with_capacity(match_cols.len());
        for col in match_cols {
            let value = before.get(col).with_context(|| {
                format!(
                    "missing MSSQL repair predicate column {table}.{}",
                    self.escape(col)
                )
            })?;
            let name = self.escape(col);
            if matches!(value, ColValue::None) {
                predicates.push(format!("{name} IS NULL"));
                continue;
            }
            let ty = self.tb_meta.get_col_type(col)?;
            let rhs = literal(ty, value)?;
            let predicate = match ty {
                MssqlColType::Text | MssqlColType::NText | MssqlColType::Xml => {
                    format!("CONVERT(nvarchar(max), {name}) = {rhs}")
                }
                MssqlColType::Image | MssqlColType::AssemblyUdt => {
                    format!("CONVERT(varbinary(max), {name}) = {rhs}")
                }
                MssqlColType::Geometry | MssqlColType::Geography => {
                    format!("CONVERT(varbinary(max), {name}) = CONVERT(varbinary(max), {rhs})")
                }
                _ => format!("{name} = {rhs}"),
            };
            predicates.push(predicate);
        }
        let predicate = predicates.join(" AND ");
        let sql = if row.row_type == RowType::Delete {
            format!("DELETE FROM {table} WHERE {predicate};")
        } else {
            format!(
                "UPDATE {table} SET {} WHERE {predicate};",
                assignments.join(", ")
            )
        };
        Ok(Some(sql))
    }
}

fn unicode_literal(value: &str) -> String {
    // Keep each repair on one log line, including text containing line breaks or NUL.
    if value.contains(['\r', '\n', '\0']) {
        let bytes = value
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect::<Vec<_>>();
        format!("CONVERT(nvarchar(max), 0x{})", hex::encode(bytes))
    } else {
        format!("N'{}'", value.replace('\'', "''"))
    }
}

fn literal(ty: &MssqlColType, value: &ColValue) -> Result<String> {
    let sql = match value {
        ColValue::None => "NULL".into(),
        ColValue::Bool(v) => u8::from(*v).to_string(),
        v if v.is_integer() => v.to_string(),
        ColValue::Float(v) if v.is_finite() => format!("{v:e}"),
        ColValue::Double(v) if v.is_finite() => format!("{v:e}"),
        ColValue::Blob(v) => format!("0x{}", hex::encode(v)),
        ColValue::String(v) if *ty == MssqlColType::HierarchyId => {
            format!("hierarchyid::Parse({})", unicode_literal(v))
        }
        ColValue::Spatial { srid, wkt } => {
            let class = match ty {
                MssqlColType::Geometry => "geometry",
                MssqlColType::Geography => "geography",
                _ => bail!("spatial repair value for MSSQL {ty:?}"),
            };
            format!("{class}::STGeomFromText({}, {srid})", unicode_literal(wkt))
        }
        ColValue::Time(v) | ColValue::DateTime(v) | ColValue::Timestamp(v) => {
            // Chrono can print nine fractional digits for SQL Server's seven-digit precision.
            let mut iso = v.replace(' ', "T");
            if let Some((_, fraction)) = iso.split_once('.') {
                let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
                if digits > 7 {
                    ensure!(
                        fraction[7..digits].bytes().all(|digit| digit == b'0'),
                        "MSSQL repair timestamp exceeds seven fractional digits"
                    );
                    let start = iso.len() - fraction.len();
                    iso.replace_range(start + 7..start + digits, "");
                }
            }
            unicode_literal(&iso)
        }
        ColValue::String(v) | ColValue::Date(v) | ColValue::Decimal(v) => unicode_literal(v),
        _ => bail!(
            "unsupported MSSQL repair value {} for {ty:?}",
            value.type_name()
        ),
    };
    Ok(sql)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_mssql_repair_literals() {
        use MssqlColType::*;
        let cases = [
            (NVarchar, ColValue::String("雪'".into()), "N'雪'''"),
            (
                NVarchar,
                ColValue::String("a\nb".into()),
                "CONVERT(nvarchar(max), 0x61000a006200)",
            ),
            (BigVarBin, ColValue::Blob(vec![0, 255]), "0x00ff"),
            (Bit, ColValue::Bool(false), "0"),
            (
                Geometry,
                ColValue::Spatial {
                    srid: 4326,
                    wkt: "POINT (1 2)".into(),
                },
                "geometry::STGeomFromText(N'POINT (1 2)', 4326)",
            ),
            (
                HierarchyId,
                ColValue::String("/1/".into()),
                "hierarchyid::Parse(N'/1/')",
            ),
            (
                DatetimeOffsetn,
                ColValue::Timestamp("2026-07-03T12:10:23.123456700+02:00".into()),
                "N'2026-07-03T12:10:23.1234567+02:00'",
            ),
        ];
        for (ty, value, expected) in cases {
            assert_eq!(literal(&ty, &value).unwrap(), expected);
        }
    }
}
