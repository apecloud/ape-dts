use std::collections::{HashMap, HashSet};

use anyhow::{bail, ensure, Context};
use tiberius::Query;

use super::{mssql_col_type::MssqlColType, mssql_tb_meta::MssqlTbMeta};
use crate::{
    config::config_enums::DbType,
    error::DtError,
    meta::{
        adaptor::tiberius_ext::TiberiusExt, col_value::ColValue, row_data::RowData,
        row_type::RowType,
    },
    utils::sql_util::SqlUtil,
};

pub struct MssqlTableQueryInfo<'a> {
    pub sql: String,
    // Batch queries repeat this column layout across multiple rows of binds.
    pub cols: Vec<String>,
    pub binds: Vec<&'a ColValue>,
}

impl MssqlTableQueryInfo<'_> {
    fn validate_bind_layout(&self) -> anyhow::Result<()> {
        if !self.binds.is_empty()
            && (self.cols.is_empty() || self.binds.len() % self.cols.len() != 0)
        {
            bail!(DtError::InvariantViolated(
                "MSSQL query bind column layout does not match bind values".to_string(),
            ));
        }
        Ok(())
    }
}

pub struct MssqlTableSqlBuilder<'a> {
    tb_meta: &'a MssqlTbMeta,
    excluded_columns: Option<&'a HashSet<String>>,
}

impl<'a> MssqlTableSqlBuilder<'a> {
    pub fn new(tb_meta: &'a MssqlTbMeta, excluded_columns: Option<&'a HashSet<String>>) -> Self {
        Self {
            tb_meta,
            excluded_columns,
        }
    }

    pub fn create_query<'q>(
        &self,
        query_info: &'q MssqlTableQueryInfo<'q>,
    ) -> anyhow::Result<Query<'q>> {
        query_info.validate_bind_layout()?;
        let col_types = query_info
            .cols
            .iter()
            .map(|col| self.tb_meta.get_col_type(col))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let mut query = Query::new(query_info.sql.as_str());
        for (index, value) in query_info.binds.iter().enumerate() {
            query.bind_col_value(value, col_types[index % col_types.len()])?;
        }
        Ok(query)
    }

    pub fn lookup_batch_size(&self, max_rows: usize) -> anyhow::Result<usize> {
        self.parameterized_batch_size(self.tb_meta.basic.id_cols.iter(), max_rows)
    }

    pub fn insert_batch_size(&self, first: &RowData, max_rows: usize) -> anyhow::Result<usize> {
        // SQL Server accepts up to 1000 rows in an INSERT ... VALUES statement.
        self.parameterized_batch_size(
            self.writable_cols(first.require_after()?),
            max_rows.min(1000),
        )
    }

    fn parameterized_batch_size<'b>(
        &self,
        cols: impl Iterator<Item = &'b String>,
        max_rows: usize,
    ) -> anyhow::Result<usize> {
        // Tiberius reserves two of the 2100 RPC parameters for sp_executesql.
        const MAX_PARAMETERS: usize = 2100 - 2;
        let mut parameters_per_row = 0;
        for col in cols {
            parameters_per_row += self.tb_meta.get_col_type(col)?.bind_parameter_count();
        }
        ensure!(
            (1..=MAX_PARAMETERS).contains(&parameters_per_row),
            "MSSQL batch for {}.{}.{} requires {parameters_per_row} parameters per row, expected 1..={MAX_PARAMETERS}",
            self.tb_meta.basic.db, self.tb_meta.basic.schema, self.tb_meta.basic.tb
        );
        Ok(max_rows.min(MAX_PARAMETERS / parameters_per_row))
    }

    pub fn get_lookup_query<'r>(
        &self,
        rows: &[&'r RowData],
    ) -> anyhow::Result<MssqlTableQueryInfo<'r>> {
        let cols = &self.tb_meta.basic.id_cols;
        ensure!(!rows.is_empty(), "empty MSSQL lookup batch");
        ensure!(!cols.is_empty(), "no MSSQL lookup columns");
        let mut binds = Vec::with_capacity(rows.len() * cols.len());
        let mut predicates = Vec::with_capacity(rows.len());
        let mut parameter_index = 1;
        for row in rows {
            let predicate = self.key_predicate(
                cols,
                row.require_after()?,
                true,
                &mut parameter_index,
                &mut binds,
            )?;
            predicates.push(format!("({predicate})"));
        }
        let sql = format!(
            "SELECT {} FROM {} WHERE {}",
            self.build_extract_cols_str()?,
            self.table_name(),
            predicates.join(" OR ")
        );
        Ok(MssqlTableQueryInfo {
            sql,
            cols: cols.clone(),
            binds,
        })
    }

    /// Render standalone SQL with literal values for the checker's sql.log.
    pub fn get_query_sql(
        &self,
        row: &RowData,
        match_full_row: bool,
    ) -> anyhow::Result<Option<String>> {
        let Some(info) = self.get_query_info_internal(row, false, false, match_full_row)? else {
            return Ok(None);
        };
        let sql = info.sql + ";";
        // The sinker manages IDENTITY_INSERT on its session. Log entries run independently.
        if row.row_type == RowType::Insert
            && self
                .tb_meta
                .identity_col
                .as_ref()
                .is_some_and(|col| info.cols.contains(col))
        {
            let table = self.table_name();
            return Ok(Some(format!("SET IDENTITY_INSERT {table} ON; BEGIN TRY {sql} END TRY BEGIN CATCH SET IDENTITY_INSERT {table} OFF; THROW; END CATCH; SET IDENTITY_INSERT {table} OFF;")));
        }
        Ok(Some(sql))
    }

    pub fn get_query_info<'r>(
        &self,
        row: &'r RowData,
        replace: bool,
    ) -> anyhow::Result<MssqlTableQueryInfo<'r>> {
        self.get_query_info_internal(row, replace, true, false)?
            .context("MSSQL update has no writable assignments")
    }

    fn get_query_info_internal<'r>(
        &self,
        row: &'r RowData,
        replace: bool,
        placeholder: bool,
        match_full_row: bool,
    ) -> anyhow::Result<Option<MssqlTableQueryInfo<'r>>> {
        let table = self.table_name();
        let mut cols = Vec::new();
        let mut binds = Vec::new();
        let mut index = 1;
        let operation = match row.row_type {
            RowType::Update => {
                let after = row.require_after()?;
                let mut assignments = Vec::new();
                for col in self
                    .writable_cols(after)
                    .filter(|col| self.tb_meta.identity_col.as_ref() != Some(*col))
                {
                    let value = &after[col];
                    let rhs = self.sql_value(index, col, value, placeholder)?;
                    assignments.push(format!("{} = {rhs}", self.escape(col)));
                    if placeholder {
                        binds.push(value);
                        cols.push(col.clone());
                        index += self.tb_meta.get_col_type(col)?.bind_parameter_count();
                    }
                }
                if assignments.is_empty() {
                    return Ok(None);
                }
                format!("UPDATE {table} SET {}", assignments.join(", "))
            }
            RowType::Delete => format!("DELETE FROM {table}"),
            RowType::Insert => {
                let (info, _) = self.build_insert(std::slice::from_ref(row), placeholder)?;
                return if replace {
                    self.get_upsert_query(info, row.require_after()?, placeholder)
                        .map(Some)
                } else {
                    Ok(Some(info))
                };
            }
        };
        let keys = if match_full_row {
            &self.tb_meta.basic.cols
        } else {
            &self.tb_meta.basic.id_cols
        };
        ensure!(!keys.is_empty(), "missing MSSQL repair key for {table}");
        let before = row.require_before()?;
        let predicate = self.key_predicate(keys, before, placeholder, &mut index, &mut binds)?;
        if placeholder {
            cols.extend(keys.iter().cloned());
        }
        Ok(Some(MssqlTableQueryInfo {
            sql: format!("{operation} WHERE {predicate}"),
            cols,
            binds,
        }))
    }

    fn writable_cols<'b>(
        &'b self,
        after: &'b HashMap<String, ColValue>,
    ) -> impl Iterator<Item = &'b String> {
        self.tb_meta
            .basic
            .cols
            .iter()
            .filter(move |col| after.contains_key(*col) && self.tb_meta.is_writable_col(col))
    }

    fn key_predicate<'r>(
        &self,
        cols: &[String],
        values: &'r HashMap<String, ColValue>,
        placeholder: bool,
        index: &mut usize,
        binds: &mut Vec<&'r ColValue>,
    ) -> anyhow::Result<String> {
        let mut terms = Vec::with_capacity(cols.len());
        for col in cols {
            let value = values
                .get(col)
                .with_context(|| format!("missing MSSQL predicate column {col}"))?;
            let name = self.escape(col);
            if !placeholder && matches!(value, ColValue::None) {
                terms.push(format!("{name} IS NULL"));
                continue;
            }
            let ty = self.tb_meta.get_col_type(col)?;
            let rhs = self.sql_value(*index, col, value, placeholder)?;
            terms.push(Self::comparison(ty, &name, &rhs, placeholder));
            if placeholder {
                binds.push(value);
                *index += ty.bind_parameter_count();
            }
        }
        Ok(terms.join(" AND "))
    }

    fn comparison(ty: &MssqlColType, name: &str, rhs: &str, placeholder: bool) -> String {
        let cast = match ty {
            MssqlColType::Text | MssqlColType::NText | MssqlColType::Xml => "nvarchar(max)",
            MssqlColType::Image
            | MssqlColType::AssemblyUdt
            | MssqlColType::Geometry
            | MssqlColType::Geography => "varbinary(max)",
            _ => return format!("{name} = {rhs}"),
        };
        if placeholder || matches!(ty, MssqlColType::Geometry | MssqlColType::Geography) {
            format!("CONVERT({cast}, {name}) = CONVERT({cast}, {rhs})")
        } else {
            format!("CONVERT({cast}, {name}) = {rhs}")
        }
    }

    pub fn get_insert_query<'r>(
        &self,
        row: &'r RowData,
        replace: bool,
    ) -> anyhow::Result<MssqlTableQueryInfo<'r>> {
        ensure!(
            row.row_type == RowType::Insert,
            "MSSQL snapshot sink only supports INSERT rows"
        );
        self.get_query_info(row, replace)
    }

    pub fn get_batch_insert_query<'r>(
        &self,
        data: &'r [RowData],
    ) -> anyhow::Result<(MssqlTableQueryInfo<'r>, usize)> {
        self.build_insert(data, true)
    }

    fn build_insert<'r>(
        &self,
        data: &'r [RowData],
        placeholder: bool,
    ) -> anyhow::Result<(MssqlTableQueryInfo<'r>, usize)> {
        let first_row = data.first().context("MSSQL insert has no rows")?;
        if !matches!(first_row.row_type, RowType::Insert) {
            bail!("MSSQL snapshot sink only supports INSERT rows");
        }
        let first_after = first_row.require_after()?;
        let cols = self.writable_cols(first_after).cloned().collect::<Vec<_>>();
        if cols.is_empty() && placeholder {
            bail!(DtError::InvariantViolated(format!(
                "MSSQL insert for {}.{} has no columns",
                self.tb_meta.basic.schema, self.tb_meta.basic.tb
            )));
        }

        let separator = if placeholder { "," } else { ", " };
        let space = if placeholder { "" } else { " " };
        let mut sql = if cols.is_empty() {
            format!("INSERT INTO {} DEFAULT VALUES", self.table_name())
        } else {
            format!(
                "INSERT INTO {}{space}({}) VALUES{space}",
                self.table_name(),
                self.escape_cols(&cols).join(separator)
            )
        };
        let mut index = 1;
        let mut data_size = 0;
        let mut binds = Vec::with_capacity(data.len().saturating_mul(cols.len()));
        for (row_index, row_data) in data.iter().enumerate() {
            data_size += row_data.data_size;
            let after = row_data.require_after()?;
            if self.writable_cols(after).ne(cols.iter()) {
                bail!(DtError::InvariantViolated(format!(
                    "MSSQL insert rows have inconsistent column layouts for {}.{}",
                    self.tb_meta.basic.schema, self.tb_meta.basic.tb
                )));
            }
            if cols.is_empty() {
                continue;
            }
            if row_index > 0 {
                sql.push(',');
            }
            sql.push('(');
            for (col_index, col) in cols.iter().enumerate() {
                if col_index > 0 {
                    sql.push_str(separator);
                }
                let value = &after[col];
                sql.push_str(&self.sql_value(index, col, value, placeholder)?);
                if placeholder {
                    index += self.tb_meta.get_col_type(col)?.bind_parameter_count();
                    binds.push(value);
                }
            }
            sql.push(')');
        }
        Ok((MssqlTableQueryInfo { sql, cols, binds }, data_size))
    }

    fn get_upsert_query<'r>(
        &self,
        mut query_info: MssqlTableQueryInfo<'r>,
        after: &HashMap<String, ColValue>,
        placeholder: bool,
    ) -> anyhow::Result<MssqlTableQueryInfo<'r>> {
        let key_cols = &self.tb_meta.basic.order_cols;
        if key_cols.is_empty()
            || key_cols
                .iter()
                .any(|key_col| !query_info.cols.contains(key_col))
        {
            return Ok(query_info);
        }

        let mut parameter_index = 1;
        let mut source_cols = Vec::with_capacity(query_info.cols.len());
        for col in &query_info.cols {
            source_cols.push(format!(
                "{} AS {}",
                self.sql_value(parameter_index, col, &after[col], placeholder)?,
                self.escape(col)
            ));
            parameter_index += self.tb_meta.get_col_type(col)?.bind_parameter_count();
        }
        let source_cols = source_cols.join(", ");
        let match_conditions = key_cols
            .iter()
            .map(|col| {
                let escaped_col = self.escape(col);
                if self.tb_meta.basic.is_col_nullable(col) {
                    format!(
                        "(TARGET.{escaped_col} = SOURCE.{escaped_col} OR (TARGET.{escaped_col} IS NULL AND SOURCE.{escaped_col} IS NULL))"
                    )
                } else {
                    format!("TARGET.{escaped_col} = SOURCE.{escaped_col}")
                }
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        // TODO: SQL Server cannot update identity columns, even when IDENTITY_INSERT is ON.
        // Keep them in the generic update list until identity conflicts have a defined policy.
        let update_cols = query_info
            .cols
            .iter()
            .filter(|col| !key_cols.contains(col))
            .collect::<Vec<_>>();
        let update_clause = if update_cols.is_empty() {
            String::new()
        } else {
            format!(
                " WHEN MATCHED THEN UPDATE SET {}",
                update_cols
                    .iter()
                    .map(|col| {
                        let escaped_col = self.escape(col);
                        format!("TARGET.{escaped_col} = SOURCE.{escaped_col}")
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        let escaped_cols = self.escape_cols(&query_info.cols);
        let source_values = escaped_cols
            .iter()
            .map(|col| format!("SOURCE.{col}"))
            .collect::<Vec<_>>()
            .join(", ");
        query_info.sql = format!(
            "MERGE INTO {} AS TARGET USING (SELECT {}) AS SOURCE ON {}{} WHEN NOT MATCHED THEN INSERT ({}) VALUES ({});",
            self.table_name(),
            source_cols,
            match_conditions,
            update_clause,
            escaped_cols.join(", "),
            source_values
        );
        Ok(query_info)
    }

    pub fn build_extract_cols_str(&self) -> anyhow::Result<String> {
        let mut extract_cols = Vec::new();
        for col in self.tb_meta.basic.cols.iter().filter(|col| {
            !self
                .excluded_columns
                .is_some_and(|cols| cols.contains(*col))
        }) {
            let escaped_col = self.escape(col);
            let col_type = self.tb_meta.get_col_type(col)?;
            let extract_col = match col_type {
                MssqlColType::Geometry | MssqlColType::Geography | MssqlColType::HierarchyId => {
                    self.get_text_transfer_extract_expression(col_type, &escaped_col)?
                }
                MssqlColType::AssemblyUdt => {
                    format!("CONVERT(varbinary(max), {escaped_col}) AS {escaped_col}")
                }
                _ => escaped_col,
            };
            extract_cols.push(extract_col);
        }
        Ok(extract_cols.join(","))
    }

    fn sql_value(
        &self,
        index: usize,
        col: &str,
        value: &ColValue,
        placeholder: bool,
    ) -> anyhow::Result<String> {
        if placeholder {
            self.get_placeholder(index, col)
        } else {
            Self::literal(self.tb_meta.get_col_type(col)?, value)
        }
    }

    fn get_placeholder(&self, parameter_index: usize, col: &str) -> anyhow::Result<String> {
        let col_type = self.tb_meta.get_col_type(col)?;
        // Assembly UDTs intentionally use the default binary parameter. SQL Server validates
        // and deserializes varbinary values when assigning them to a CLR UDT column.
        match col_type {
            MssqlColType::Geometry | MssqlColType::Geography | MssqlColType::HierarchyId => {
                self.get_text_transfer_placeholder(col_type, parameter_index)
            }
            _ => Ok(format!("@P{parameter_index}")),
        }
    }

    fn get_text_transfer_extract_expression(
        &self,
        col_type: &MssqlColType,
        escaped_col: &str,
    ) -> anyhow::Result<String> {
        let value = match col_type {
            MssqlColType::Geometry | MssqlColType::Geography => format!(
                "CASE WHEN {escaped_col} IS NULL THEN NULL ELSE CONCAT(CONVERT(nvarchar(max), {escaped_col}.STSrid), N'|', {escaped_col}.AsTextZM()) END"
            ),
            MssqlColType::HierarchyId => format!(
                "CASE WHEN {escaped_col} IS NULL THEN NULL ELSE {escaped_col}.ToString() END"
            ),
            _ => bail!(DtError::InvariantViolated(format!(
                "MSSQL text transfer extract expression requires geometry, geography, or hierarchyid, got {col_type:?}"
            ))),
        };
        Ok(format!("{value} AS {escaped_col}"))
    }

    fn get_text_transfer_placeholder(
        &self,
        col_type: &MssqlColType,
        parameter_index: usize,
    ) -> anyhow::Result<String> {
        let spatial_placeholder = |type_name: &str| {
            let wkt_parameter = format!("@P{parameter_index}");
            let srid_parameter = format!("@P{}", parameter_index + 1);
            format!(
                "CASE WHEN {wkt_parameter} IS NULL THEN NULL ELSE \
                 {type_name}::STGeomFromText({wkt_parameter}, {srid_parameter}) END"
            )
        };
        let placeholder = match col_type {
            MssqlColType::Geometry => spatial_placeholder("geometry"),
            MssqlColType::Geography => spatial_placeholder("geography"),
            MssqlColType::HierarchyId => format!("hierarchyid::Parse(@P{parameter_index})"),
            _ => bail!(DtError::InvariantViolated(format!(
                "MSSQL text transfer placeholder requires geometry, geography, or hierarchyid, got {col_type:?}"
            ))),
        };
        Ok(placeholder)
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

    fn literal(ty: &MssqlColType, value: &ColValue) -> anyhow::Result<String> {
        let sql = match value {
            ColValue::None => "NULL".into(),
            ColValue::Bool(v) => u8::from(*v).to_string(),
            v if v.is_integer() => v.to_string(),
            ColValue::Float(v) if v.is_finite() => format!("{v:e}"),
            ColValue::Double(v) if v.is_finite() => format!("{v:e}"),
            ColValue::Blob(v) => format!("0x{}", hex::encode(v)),
            ColValue::String(v) if *ty == MssqlColType::HierarchyId => {
                format!("hierarchyid::Parse({})", Self::unicode_literal(v))
            }
            ColValue::Spatial { srid, wkt } => {
                let class = match ty {
                    MssqlColType::Geometry => "geometry",
                    MssqlColType::Geography => "geography",
                    _ => bail!("spatial repair value for MSSQL {ty:?}"),
                };
                format!(
                    "{class}::STGeomFromText({}, {srid})",
                    Self::unicode_literal(wkt)
                )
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
                Self::unicode_literal(&iso)
            }
            ColValue::String(v) | ColValue::Date(v) | ColValue::Decimal(v) => {
                Self::unicode_literal(v)
            }
            _ => bail!(
                "unsupported MSSQL repair value {} for {ty:?}",
                value.type_name()
            ),
        };
        Ok(sql)
    }

    fn escape(&self, identifier: &str) -> String {
        SqlUtil::escape_by_db_type(identifier, &DbType::Mssql)
    }

    fn escape_cols(&self, cols: &Vec<String>) -> Vec<String> {
        SqlUtil::escape_cols(cols, &DbType::Mssql)
    }

    fn table_name(&self) -> String {
        SqlUtil::render_rdb_table(
            &DbType::Mssql,
            &self.tb_meta.basic.db,
            &self.tb_meta.basic.schema,
            &self.tb_meta.basic.tb,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use super::MssqlTableSqlBuilder;
    use crate::meta::{
        col_value::ColValue,
        mssql::{mssql_col_type::MssqlColType, mssql_tb_meta::MssqlTbMeta},
        rdb_tb_meta::RdbTbMeta,
        row_data::RowData,
        row_type::RowType,
    };

    fn build_tb_meta() -> MssqlTbMeta {
        MssqlTbMeta {
            basic: RdbTbMeta {
                schema: "dbo".to_string(),
                tb: "t1".to_string(),
                cols: vec!["id".to_string(), "code".to_string(), "name".to_string()],
                order_cols: vec!["id".to_string()],
                partition_col: "id".to_string(),
                id_cols: vec!["id".to_string()],
                ..Default::default()
            },
            col_type_map: HashMap::from([
                ("id".to_string(), MssqlColType::Int4),
                ("code".to_string(), MssqlColType::NVarchar),
                ("name".to_string(), MssqlColType::NVarchar),
            ]),
            identity_col: None,
            computed_cols: HashSet::new(),
            generated_always_type_map: HashMap::new(),
            rowversion_cols: HashSet::new(),
        }
    }

    fn build_insert_row() -> RowData {
        RowData::new(
            String::new(),
            "dbo".to_string(),
            "t1".to_string(),
            0,
            RowType::Insert,
            None,
            Some(HashMap::from([
                ("id".to_string(), ColValue::Long(1)),
                ("code".to_string(), ColValue::String("xx".to_string())),
                ("name".to_string(), ColValue::String("n1".to_string())),
            ])),
        )
    }

    #[test]
    fn insert_batch_size_counts_only_bound_columns_and_caps_values_rows() {
        let mut meta = build_tb_meta();
        meta.col_type_map
            .insert("code".into(), MssqlColType::Geometry);
        let mut row = build_insert_row();
        let builder = MssqlTableSqlBuilder::new(&meta, None);
        assert_eq!(builder.insert_batch_size(&row, 2000).unwrap(), 524);
        assert_eq!(builder.insert_batch_size(&row, 100).unwrap(), 100);

        row.after.as_mut().unwrap().remove("name");
        assert_eq!(builder.insert_batch_size(&row, 2000).unwrap(), 699);

        meta.computed_cols.insert("code".into());
        let builder = MssqlTableSqlBuilder::new(&meta, None);
        assert_eq!(builder.insert_batch_size(&row, 2000).unwrap(), 1000);
    }

    #[test]
    fn mssql_repair_respects_identity_computed_columns_and_target_keys() {
        let mut meta = build_tb_meta();
        meta.basic.db = "target]db".into();
        meta.identity_col = Some("id".into());
        meta.computed_cols.insert("code".into());
        let builder = MssqlTableSqlBuilder::new(&meta, None);
        let mut row = build_insert_row();
        let table = "[target]]db].[dbo].[t1]";
        let insert = builder.get_query_sql(&row, false).unwrap().unwrap();
        assert!(insert.contains(&format!(
            "INSERT INTO {table} ([id], [name]) VALUES (1, N'n1');"
        )));
        assert!(insert.starts_with(&format!("SET IDENTITY_INSERT {table} ON;")));
        assert!(insert.ends_with(&format!("SET IDENTITY_INSERT {table} OFF;")));

        row.row_type = RowType::Update;
        row.before = row.after.clone();
        row.require_before_mut()
            .unwrap()
            .insert("name".into(), ColValue::None);
        let sql = builder.get_query_sql(&row, false).unwrap().unwrap();
        assert_eq!(
            sql,
            format!("UPDATE {table} SET [name] = N'n1' WHERE [id] = 1;")
        );
        let sql = builder.get_query_sql(&row, true).unwrap().unwrap();
        assert!(sql.ends_with("WHERE [id] = 1 AND [code] = N'xx' AND [name] IS NULL;"));
        row.require_after_mut().unwrap().remove("name");
        assert!(builder.get_query_sql(&row, false).unwrap().is_none());
    }

    #[test]
    fn lookup_binds_composite_keys_in_row_order() {
        let mut meta = build_tb_meta();
        meta.basic.db = "sales".into();
        meta.basic.id_cols.push("code".into());
        let builder = MssqlTableSqlBuilder::new(&meta, None);
        let row = build_insert_row();
        let mut other = build_insert_row();
        other
            .after
            .as_mut()
            .unwrap()
            .insert("code".into(), ColValue::String("other".into()));
        let query = builder.get_lookup_query(&[&row, &other]).unwrap();
        assert_eq!(query.sql, "SELECT [id],[code],[name] FROM [sales].[dbo].[t1] WHERE ([id] = @P1 AND [code] = @P2) OR ([id] = @P3 AND [code] = @P4)");
        assert_eq!(query.binds.len(), 4);
        assert_eq!(query.binds[3].to_option_string().as_deref(), Some("other"));
        other.after.as_mut().unwrap().remove("code");
        assert!(builder.get_lookup_query(&[&other]).is_err());
    }

    #[derive(Clone, Copy)]
    enum QuerySetup {
        Default,
        ThreePartTable,
        CustomClrBinary,
        Geometry,
        Geography,
        HierarchyId,
        GeneratedColumns,
        NullableCompositeKey,
        IdentityWithUniqueKey,
        NoKey,
        KeyOnly,
    }

    #[derive(Clone, Copy)]
    enum QueryCall {
        Extract,
        BatchInsert,
        Insert,
        Upsert,
    }

    struct QueryCase {
        name: &'static str,
        setup: QuerySetup,
        row_count: usize,
        call: QueryCall,
        expected_sql: &'static str,
        expected_cols: &'static [&'static str],
        expected_bind_count: usize,
    }

    fn apply_setup(setup: QuerySetup, tb_meta: &mut MssqlTbMeta, data: &mut [RowData]) {
        match setup {
            QuerySetup::Default => {}
            QuerySetup::ThreePartTable => {
                tb_meta.basic.db = "target]db".to_string();
            }
            QuerySetup::CustomClrBinary => {
                tb_meta.basic.db = "ape_dts".to_string();
                tb_meta.basic.cols.push("custom".to_string());
                tb_meta
                    .col_type_map
                    .insert("custom".to_string(), MssqlColType::AssemblyUdt);
                for row in data {
                    row.after
                        .as_mut()
                        .unwrap()
                        .insert("custom".to_string(), ColValue::Blob(vec![1, 2, 3]));
                }
            }
            QuerySetup::Geometry => {
                add_spatial_transfer_col(
                    tb_meta,
                    data,
                    "shape",
                    MssqlColType::Geometry,
                    4326,
                    "POINT (1.25 -2.5 3.5 4.5)",
                );
            }
            QuerySetup::Geography => {
                add_spatial_transfer_col(
                    tb_meta,
                    data,
                    "location",
                    MssqlColType::Geography,
                    4326,
                    "POINT (-122.36 47.656)",
                );
            }
            QuerySetup::HierarchyId => {
                add_text_transfer_col(
                    tb_meta,
                    data,
                    "node",
                    MssqlColType::HierarchyId,
                    "/1/2.5/3/",
                );
            }
            QuerySetup::GeneratedColumns => {
                tb_meta.basic.cols.extend([
                    "computed_value".to_string(),
                    "valid_from".to_string(),
                    "version".to_string(),
                ]);
                tb_meta.col_type_map.extend([
                    ("computed_value".to_string(), MssqlColType::Int4),
                    ("valid_from".to_string(), MssqlColType::Datetime2),
                    ("version".to_string(), MssqlColType::BigVarBin),
                ]);
                tb_meta.identity_col = Some("id".to_string());
                tb_meta.computed_cols.insert("computed_value".to_string());
                tb_meta
                    .generated_always_type_map
                    .insert("valid_from".to_string(), 1);
                tb_meta.rowversion_cols.insert("version".to_string());
                for row in data {
                    row.after.as_mut().unwrap().extend([
                        ("computed_value".to_string(), ColValue::Long(2)),
                        (
                            "valid_from".to_string(),
                            ColValue::DateTime("2026-08-13 00:00:00".to_string()),
                        ),
                        ("version".to_string(), ColValue::Blob(vec![1; 8])),
                    ]);
                }
            }
            QuerySetup::NullableCompositeKey => {
                tb_meta.basic.order_cols = vec!["id".to_string(), "code".to_string()];
                tb_meta.basic.nullable_cols.insert("code".to_string());
            }
            QuerySetup::IdentityWithUniqueKey => {
                tb_meta.basic.order_cols = vec!["code".to_string()];
                tb_meta.identity_col = Some("id".to_string());
            }
            QuerySetup::NoKey => {
                tb_meta.basic.order_cols.clear();
            }
            QuerySetup::KeyOnly => {
                tb_meta.basic.cols = vec!["id".to_string()];
            }
        }
    }

    fn add_text_transfer_col(
        tb_meta: &mut MssqlTbMeta,
        data: &mut [RowData],
        col: &str,
        col_type: MssqlColType,
        value: &str,
    ) {
        tb_meta.basic.cols.push(col.to_string());
        tb_meta.col_type_map.insert(col.to_string(), col_type);
        for row in data {
            row.after
                .as_mut()
                .unwrap()
                .insert(col.to_string(), ColValue::String(value.to_string()));
        }
    }

    fn add_spatial_transfer_col(
        tb_meta: &mut MssqlTbMeta,
        data: &mut [RowData],
        col: &str,
        col_type: MssqlColType,
        srid: i32,
        wkt: &str,
    ) {
        tb_meta.basic.cols.push(col.to_string());
        tb_meta.col_type_map.insert(col.to_string(), col_type);
        for row in data {
            row.after.as_mut().unwrap().insert(
                col.to_string(),
                ColValue::Spatial {
                    srid,
                    wkt: wkt.to_string(),
                },
            );
        }
    }

    #[test]
    fn builds_queries_from_table_cases() {
        let cases = [
            QueryCase {
                name: "batch insert uses unique parameter indexes",
                setup: QuerySetup::Default,
                row_count: 2,
                call: QueryCall::BatchInsert,
                expected_sql: "INSERT INTO [dbo].[t1]([id],[code],[name]) VALUES(@P1,@P2,@P3),(@P4,@P5,@P6)",
                expected_cols: &["id", "code", "name"],
                expected_bind_count: 6,
            },
            QueryCase {
                name: "insert uses three part table name",
                setup: QuerySetup::ThreePartTable,
                row_count: 1,
                call: QueryCall::Insert,
                expected_sql: "INSERT INTO [target]]db].[dbo].[t1]([id],[code],[name]) VALUES(@P1,@P2,@P3)",
                expected_cols: &["id", "code", "name"],
                expected_bind_count: 3,
            },
            QueryCase {
                name: "extract converts custom CLR columns to binary",
                setup: QuerySetup::CustomClrBinary,
                row_count: 1,
                call: QueryCall::Extract,
                expected_sql:
                    "[id],[code],[name],CONVERT(varbinary(max), [custom]) AS [custom]",
                expected_cols: &[],
                expected_bind_count: 0,
            },
            QueryCase {
                name: "batch insert binds custom CLR binary parameters directly",
                setup: QuerySetup::CustomClrBinary,
                row_count: 2,
                call: QueryCall::BatchInsert,
                expected_sql: "INSERT INTO [ape_dts].[dbo].[t1]([id],[code],[name],[custom]) VALUES(@P1,@P2,@P3,@P4),(@P5,@P6,@P7,@P8)",
                expected_cols: &["id", "code", "name", "custom"],
                expected_bind_count: 8,
            },
            QueryCase {
                name: "upsert binds custom CLR binary parameters directly",
                setup: QuerySetup::CustomClrBinary,
                row_count: 1,
                call: QueryCall::Upsert,
                expected_sql: "MERGE INTO [ape_dts].[dbo].[t1] AS TARGET USING (SELECT @P1 AS [id], @P2 AS [code], @P3 AS [name], @P4 AS [custom]) AS SOURCE ON TARGET.[id] = SOURCE.[id] WHEN MATCHED THEN UPDATE SET TARGET.[code] = SOURCE.[code], TARGET.[name] = SOURCE.[name], TARGET.[custom] = SOURCE.[custom] WHEN NOT MATCHED THEN INSERT ([id], [code], [name], [custom]) VALUES (SOURCE.[id], SOURCE.[code], SOURCE.[name], SOURCE.[custom]);",
                expected_cols: &["id", "code", "name", "custom"],
                expected_bind_count: 4,
            },
            QueryCase {
                name: "extract serializes geometry with SRID and ZM text",
                setup: QuerySetup::Geometry,
                row_count: 1,
                call: QueryCall::Extract,
                expected_sql: "[id],[code],[name],CASE WHEN [shape] IS NULL THEN NULL ELSE CONCAT(CONVERT(nvarchar(max), [shape].STSrid), N'|', [shape].AsTextZM()) END AS [shape]",
                expected_cols: &[],
                expected_bind_count: 0,
            },
            QueryCase {
                name: "batch insert advances parameter indexes for spatial values",
                setup: QuerySetup::Geometry,
                row_count: 2,
                call: QueryCall::BatchInsert,
                expected_sql: "INSERT INTO [dbo].[t1]([id],[code],[name],[shape]) VALUES(@P1,@P2,@P3,CASE WHEN @P4 IS NULL THEN NULL ELSE geometry::STGeomFromText(@P4, @P5) END),(@P6,@P7,@P8,CASE WHEN @P9 IS NULL THEN NULL ELSE geometry::STGeomFromText(@P9, @P10) END)",
                expected_cols: &["id", "code", "name", "shape"],
                expected_bind_count: 8,
            },
            QueryCase {
                name: "insert reconstructs geography text",
                setup: QuerySetup::Geography,
                row_count: 1,
                call: QueryCall::Insert,
                expected_sql: "INSERT INTO [dbo].[t1]([id],[code],[name],[location]) VALUES(@P1,@P2,@P3,CASE WHEN @P4 IS NULL THEN NULL ELSE geography::STGeomFromText(@P4, @P5) END)",
                expected_cols: &["id", "code", "name", "location"],
                expected_bind_count: 4,
            },
            QueryCase {
                name: "insert reconstructs hierarchyid text",
                setup: QuerySetup::HierarchyId,
                row_count: 1,
                call: QueryCall::Insert,
                expected_sql: "INSERT INTO [dbo].[t1]([id],[code],[name],[node]) VALUES(@P1,@P2,@P3,hierarchyid::Parse(@P4))",
                expected_cols: &["id", "code", "name", "node"],
                expected_bind_count: 4,
            },
            QueryCase {
                name: "batch insert filters server generated columns",
                setup: QuerySetup::GeneratedColumns,
                row_count: 2,
                call: QueryCall::BatchInsert,
                expected_sql: "INSERT INTO [dbo].[t1]([id],[code],[name]) VALUES(@P1,@P2,@P3),(@P4,@P5,@P6)",
                expected_cols: &["id", "code", "name"],
                expected_bind_count: 6,
            },
            QueryCase {
                name: "upsert matches nullable composite key",
                setup: QuerySetup::NullableCompositeKey,
                row_count: 1,
                call: QueryCall::Upsert,
                expected_sql: "MERGE INTO [dbo].[t1] AS TARGET USING (SELECT @P1 AS [id], @P2 AS [code], @P3 AS [name]) AS SOURCE ON TARGET.[id] = SOURCE.[id] AND (TARGET.[code] = SOURCE.[code] OR (TARGET.[code] IS NULL AND SOURCE.[code] IS NULL)) WHEN MATCHED THEN UPDATE SET TARGET.[name] = SOURCE.[name] WHEN NOT MATCHED THEN INSERT ([id], [code], [name]) VALUES (SOURCE.[id], SOURCE.[code], SOURCE.[name]);",
                expected_cols: &["id", "code", "name"],
                expected_bind_count: 3,
            },
            QueryCase {
                name: "upsert includes non-key identity column",
                setup: QuerySetup::IdentityWithUniqueKey,
                row_count: 1,
                call: QueryCall::Upsert,
                expected_sql: "MERGE INTO [dbo].[t1] AS TARGET USING (SELECT @P1 AS [id], @P2 AS [code], @P3 AS [name]) AS SOURCE ON TARGET.[code] = SOURCE.[code] WHEN MATCHED THEN UPDATE SET TARGET.[id] = SOURCE.[id], TARGET.[name] = SOURCE.[name] WHEN NOT MATCHED THEN INSERT ([id], [code], [name]) VALUES (SOURCE.[id], SOURCE.[code], SOURCE.[name]);",
                expected_cols: &["id", "code", "name"],
                expected_bind_count: 3,
            },
            QueryCase {
                name: "upsert without key falls back to insert",
                setup: QuerySetup::NoKey,
                row_count: 1,
                call: QueryCall::Upsert,
                expected_sql: "INSERT INTO [dbo].[t1]([id],[code],[name]) VALUES(@P1,@P2,@P3)",
                expected_cols: &["id", "code", "name"],
                expected_bind_count: 3,
            },
            QueryCase {
                name: "upsert key only table omits matched update",
                setup: QuerySetup::KeyOnly,
                row_count: 1,
                call: QueryCall::Upsert,
                expected_sql: "MERGE INTO [dbo].[t1] AS TARGET USING (SELECT @P1 AS [id]) AS SOURCE ON TARGET.[id] = SOURCE.[id] WHEN NOT MATCHED THEN INSERT ([id]) VALUES (SOURCE.[id]);",
                expected_cols: &["id"],
                expected_bind_count: 1,
            },
        ];

        for case in cases {
            let mut tb_meta = build_tb_meta();
            let mut data = (0..case.row_count)
                .map(|_| build_insert_row())
                .collect::<Vec<_>>();
            apply_setup(case.setup, &mut tb_meta, &mut data);
            let builder = MssqlTableSqlBuilder::new(&tb_meta, None);

            let query_info = match case.call {
                QueryCall::Extract => {
                    let sql = builder
                        .build_extract_cols_str()
                        .unwrap_or_else(|error| panic!("case [{}] failed: {error:#}", case.name));
                    assert_eq!(sql, case.expected_sql, "case [{}]", case.name);
                    assert!(case.expected_cols.is_empty(), "case [{}]", case.name);
                    assert_eq!(case.expected_bind_count, 0, "case [{}]", case.name);
                    continue;
                }
                QueryCall::BatchInsert => builder
                    .get_batch_insert_query(&data)
                    .map(|(query_info, _)| query_info),
                QueryCall::Insert => builder.get_insert_query(&data[0], false),
                QueryCall::Upsert => builder.get_insert_query(&data[0], true),
            }
            .unwrap_or_else(|error| panic!("case [{}] failed: {error:#}", case.name));

            assert_eq!(query_info.sql, case.expected_sql, "case [{}]", case.name);
            assert_eq!(
                query_info
                    .cols
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                case.expected_cols,
                "case [{}]",
                case.name
            );
            assert_eq!(
                query_info.binds.len(),
                case.expected_bind_count,
                "case [{}]",
                case.name
            );
            builder
                .create_query(&query_info)
                .unwrap_or_else(|error| panic!("case [{}] failed to bind: {error:#}", case.name));
        }
    }

    #[test]
    fn rejects_invalid_query_cases() {
        let cases = [
            (
                "non insert row",
                1,
                QueryCall::Insert,
                true,
                "only supports INSERT rows",
            ),
            (
                "empty batch insert",
                0,
                QueryCall::BatchInsert,
                false,
                "insert has no rows",
            ),
        ];

        for (name, row_count, call, non_insert, expected_error) in cases {
            let tb_meta = build_tb_meta();
            let mut data = (0..row_count)
                .map(|_| build_insert_row())
                .collect::<Vec<_>>();
            if non_insert {
                data[0].row_type = RowType::Delete;
                data[0].before = data[0].after.take();
            }
            let builder = MssqlTableSqlBuilder::new(&tb_meta, None);

            let result = match call {
                QueryCall::Extract => panic!("invalid query cases do not use extract"),
                QueryCall::BatchInsert => builder
                    .get_batch_insert_query(&data)
                    .map(|(query_info, _)| query_info),
                QueryCall::Insert => builder.get_insert_query(&data[0], false),
                QueryCall::Upsert => builder.get_insert_query(&data[0], true),
            };
            let error = match result {
                Ok(_) => panic!("case [{name}] unexpectedly succeeded"),
                Err(error) => error,
            };
            assert!(
                error.to_string().contains(expected_error),
                "case [{name}] returned unexpected error: {error:#}"
            );
        }
    }
    #[test]
    fn mssql_key_predicate_uses_the_same_value_layout_in_both_modes() {
        use MssqlColType::*;
        let cases = [
            (Geometry, ColValue::Spatial {srid: 4326, wkt: "POINT (1 2)".into()},
             "CONVERT(varbinary(max), [code]) = CONVERT(varbinary(max), CASE WHEN @P1 IS NULL THEN NULL ELSE geometry::STGeomFromText(@P1, @P2) END)", "CONVERT(varbinary(max), [code]) = CONVERT(varbinary(max), geometry::STGeomFromText(N'POINT (1 2)', 4326))", 3),
            (HierarchyId, ColValue::String("/1/".into()), "[code] = hierarchyid::Parse(@P1)", "[code] = hierarchyid::Parse(N'/1/')", 2),
            (NText, ColValue::String("a'b".into()), "CONVERT(nvarchar(max), [code]) = CONVERT(nvarchar(max), @P1)", "CONVERT(nvarchar(max), [code]) = N'a''b'", 2),
            (Image, ColValue::Blob(vec![255]), "CONVERT(varbinary(max), [code]) = CONVERT(varbinary(max), @P1)", "CONVERT(varbinary(max), [code]) = 0xff", 2),
            (NVarchar, ColValue::None, "[code] = @P1", "[code] IS NULL", 2),
        ];
        for (ty, value, bound, literal, next) in cases {
            let mut meta = build_tb_meta();
            meta.col_type_map.insert("code".into(), ty);
            meta.basic.id_cols = vec!["code".into(), "id".into()];
            let builder = MssqlTableSqlBuilder::new(&meta, None);
            let mut row = build_insert_row();
            row.require_after_mut()
                .unwrap()
                .insert("code".into(), value);
            let query = builder.get_lookup_query(&[&row]).unwrap();
            assert!(query
                .sql
                .ends_with(&format!("WHERE ({bound} AND [id] = @P{next})")));
            assert_eq!(query.cols, meta.basic.id_cols);
            assert_eq!(query.binds.len(), 2);
            builder.create_query(&query).unwrap();

            row.row_type = RowType::Delete;
            row.before = row.after.take();
            let sql = builder.get_query_sql(&row, false).unwrap().unwrap();
            assert!(sql.ends_with(&format!("WHERE {literal} AND [id] = 1;")));
        }
    }

    #[test]
    fn mssql_bound_update_keeps_set_values_before_key_values() {
        let meta = build_tb_meta();
        let builder = MssqlTableSqlBuilder::new(&meta, None);
        let mut row = build_insert_row();
        row.row_type = RowType::Update;
        row.before = row.after.take();
        row.after = Some(HashMap::from([(
            "name".into(),
            ColValue::String("new".into()),
        )]));
        let update = builder.get_query_info(&row, false).unwrap();
        assert_eq!(
            update.sql,
            "UPDATE [dbo].[t1] SET [name] = @P1 WHERE [id] = @P2"
        );
        assert_eq!(update.cols, ["name", "id"]);
        assert_eq!(
            update.binds,
            [&ColValue::String("new".into()), &ColValue::Long(1)]
        );
        builder.create_query(&update).unwrap();

        row.row_type = RowType::Delete;
        let delete = builder.get_query_info(&row, false).unwrap();
        assert_eq!(delete.sql, "DELETE FROM [dbo].[t1] WHERE [id] = @P1");
        assert_eq!(delete.cols, ["id"]);
        assert_eq!(delete.binds, [&ColValue::Long(1)]);
        builder.create_query(&delete).unwrap();
    }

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
            assert_eq!(
                MssqlTableSqlBuilder::literal(&ty, &value).unwrap(),
                expected
            );
        }
    }
}
