//! dbops-lineage：解析 DuckDB SQL 生成表级 + 字段级血缘。
//!
//! 输入：duckdb_query 步骤的 SQL（DuckDB 方言；read_parquet/read_csv
//! 函数路径按表处理）。
//! 输出：[`Lineage`]（源表→目标表 + 字段映射）。
//!
//! 设计范围（M3）：覆盖项目的实际查询形态——SELECT ... FROM ... JOIN /
//! 子查询 / COPY (SELECT..) TO / CTE。DDL 语义级推导（UDF 跨层传播）
//! 暂不做，字段映射只到「直接投影/别名」级。
//!
//! sqlparser 0.62 API 要点：`TableWithJoins.relation`（非 table）、
//! `TableFactor::Table { name, args: Option<TableFunctionArgs> }`、
//! `Query.limit_clause`（limit/offset 合并）。

use dbops_core::Result;
use serde::{Deserialize, Serialize};
use sqlparser::ast::{SelectItem, SetExpr, Statement, TableFactor, TableWithJoins};
use sqlparser::dialect::DuckDbDialect;
use sqlparser::parser::Parser;

/// 一次血缘解析的完整结果。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Lineage {
    /// 上游表（含函数路径，如 read_parquet 的参数字符串）。
    pub sources: Vec<String>,
    /// 目标（本地语境 = lineage 所属步骤产出）。
    pub target: Option<String>,
    /// 字段映射：目标列 -> (来源表, 来源列)。
    pub column_lineage: Vec<ColumnEdge>,
}

/// 单条字段血缘边。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnEdge {
    pub target_column: String,
    pub source_table: String,
    pub source_column: String,
}

struct Ctx {
    sources: Vec<String>,
    edges: Vec<ColumnEdge>,
}

impl Ctx {
    fn push_source(&mut self, name: &str) {
        if !name.is_empty() && !self.sources.iter().any(|s| s == name) {
            self.sources.push(name.to_string());
        }
    }
}

/// 解析一条 SQL（可含多条语句），聚合血缘。
pub fn analyze(sql: &str) -> Result<Lineage> {
    let dialect = DuckDbDialect {};
    let stmts = Parser::parse_sql(&dialect, sql)
        .map_err(|e| dbops_core::Error::Exec(format!("SQL 解析失败: {e}")))?;

    let mut ctx = Ctx {
        sources: vec![],
        edges: vec![],
    };
    for stmt in &stmts {
        match stmt {
            Statement::Query(q) => {
                let cols = walk_body(&q.body, &mut ctx);
                emit_edges(&cols, &mut ctx);
            }
            Statement::Copy { source, .. } => {
                if let sqlparser::ast::CopySource::Query(q) = source {
                    let cols = walk_body(&q.body, &mut ctx);
                    emit_edges(&cols, &mut ctx);
                }
            }
            _ => continue,
        }
    }
    Ok(Lineage {
        sources: ctx.sources,
        target: None,
        column_lineage: ctx.edges,
    })
}

/// 投影列描述。
struct Projected {
    name: String,
    /// 来源 (表, 列)；SELECT * / 无法解析为 None。
    origin: Option<(String, String)>,
}

fn walk_body(body: &SetExpr, ctx: &mut Ctx) -> Vec<Projected> {
    match body {
        SetExpr::Select(sel) => {
            // FROM 表 + JOIN 表
            for t in &sel.from {
                walk_relation(t, ctx);
                for j in &t.joins {
                    walk_factor(&j.relation, ctx);
                }
            }
            // 投影
            let mut cols = vec![];
            for item in &sel.projection {
                match item {
                    SelectItem::UnnamedExpr(e) => cols.push(Projected {
                        name: expr_name(e),
                        origin: expr_origin(e),
                    }),
                    SelectItem::ExprWithAlias { expr, alias } => cols.push(Projected {
                        name: alias.value.clone(),
                        origin: expr_origin(expr),
                    }),
                    SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                        cols.push(Projected {
                            name: "*".into(),
                            origin: None,
                        })
                    }
                    // 0.62+ 新增形态（如 DuckDB `SELECT a b, c d FROM t`），按通配处理
                    _ => cols.push(Projected {
                        name: expr_of_star_or_unnamed(item),
                        origin: None,
                    }),
                }
            }
            cols
        }
        SetExpr::Query(inner) => walk_body(&inner.body, ctx),
        SetExpr::SetOperation { left, right, .. } => {
            // UNION/EXCEPT：两侧都收集来源；投影沿用左侧名字
            let cols = walk_body(left, ctx);
            let _ = walk_body(right, ctx);
            cols
        }
        _ => vec![],
    }
}

fn walk_relation(t: &TableWithJoins, ctx: &mut Ctx) {
    walk_factor(&t.relation, ctx);
}

fn walk_factor(tf: &TableFactor, ctx: &mut Ctx) {
    match tf {
        TableFactor::Table {
            name,
            args: Some(args),
            ..
        } => {
            // 函数表：read_parquet('path') 等——取首个字符串字面量作为表名
            let mut matched = false;
            for arg in &args.args {
                if let sqlparser::ast::FunctionArg::Unnamed(
                    sqlparser::ast::FunctionArgExpr::Expr(sqlparser::ast::Expr::Value(vws)),
                ) = arg
                {
                    if let sqlparser::ast::Value::SingleQuotedString(s) = &vws.value {
                        ctx.push_source(s);
                        matched = true;
                    }
                }
            }
            if !matched {
                ctx.push_source(&name.to_string());
            }
        }
        TableFactor::Table {
            name, args: None, ..
        } => ctx.push_source(&name.to_string()),
        TableFactor::Derived { subquery, .. } => {
            let _ = walk_body(&subquery.body, ctx);
        }
        TableFactor::TableFunction { expr, .. } => ctx.push_source(&expr.to_string()),
        _ => {}
    }
}

fn expr_of_star_or_unnamed(item: &SelectItem) -> String {
    // 尽力给个可读名；拿不到就 "expr"
    let s = format!("{item}");
    s.chars().take(40).collect()
}

fn expr_name(e: &sqlparser::ast::Expr) -> String {
    use sqlparser::ast::Expr;
    match e {
        Expr::Identifier(i) => i.value.clone(),
        // SQL 语义：SELECT a.dt 的输出列名是 "dt"（取最后一段）
        Expr::CompoundIdentifier(parts) => parts
            .last()
            .map(|p| p.value.clone())
            .unwrap_or_else(|| "expr".into()),
        Expr::Function(f) => f.name.to_string(),
        _ => "expr".into(),
    }
}

fn expr_origin(e: &sqlparser::ast::Expr) -> Option<(String, String)> {
    use sqlparser::ast::Expr;
    match e {
        Expr::Identifier(i) => Some(("*".into(), i.value.clone())),
        Expr::CompoundIdentifier(parts) if parts.len() >= 2 => Some((
            parts[parts.len() - 2].value.clone(),
            parts[parts.len() - 1].value.clone(),
        )),
        Expr::Function(f) => {
            // count(x) 等聚合：追溯到内部列（args 是 FunctionArguments enum）
            if let sqlparser::ast::FunctionArguments::List(list) = &f.args {
                for arg in &list.args {
                    match arg {
                        sqlparser::ast::FunctionArg::Unnamed(
                            sqlparser::ast::FunctionArgExpr::Expr(inner),
                        ) => return expr_origin(inner),
                        // count(*)：聚合自全部列，来源列记为 "*"，
                        // emit_edges 会把 "*" 表展开到所有源表
                        sqlparser::ast::FunctionArg::Unnamed(
                            sqlparser::ast::FunctionArgExpr::Wildcard,
                        ) => return Some(("*".into(), "*".into())),
                        _ => {}
                    }
                }
            }
            None
        }
        _ => None,
    }
}

fn emit_edges(cols: &[Projected], ctx: &mut Ctx) {
    for c in cols {
        if let Some((table, column)) = &c.origin {
            let tables: Vec<String> = if table == "*" {
                ctx.sources.clone()
            } else {
                vec![table.clone()]
            };
            for t in tables {
                ctx.edges.push(ColumnEdge {
                    target_column: c.name.clone(),
                    source_table: t.clone(),
                    source_column: column.clone(),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basic_select_from_parquet() {
        let l = analyze(
            "SELECT dt, area, count(*) AS orders FROM read_parquet('/lake/orders/*.parquet') GROUP BY dt, area",
        )
        .unwrap();
        assert_eq!(l.sources, vec!["/lake/orders/*.parquet"]);
        let names: Vec<&str> = l
            .column_lineage
            .iter()
            .map(|e| e.target_column.as_str())
            .collect();
        assert!(names.contains(&"dt"));
        assert!(names.contains(&"area"));
        assert!(names.contains(&"orders"));
    }

    #[test]
    fn copy_to_form() {
        let sql =
            "COPY (SELECT area, sum(orders) AS total FROM input GROUP BY area) TO '/out/a.parquet' (FORMAT PARQUET);";
        let l = analyze(sql).unwrap();
        assert_eq!(l.sources, vec!["input"]);
        assert!(l.column_lineage.iter().any(|e| e.target_column == "total"));
        assert!(l
            .column_lineage
            .iter()
            .any(|e| e.target_column == "area" && e.source_table == "input"));
    }

    #[test]
    fn join_two_tables() {
        let sql = "SELECT a.dt, b.name FROM orders a JOIN areas b ON a.area = b.code";
        let l = analyze(sql).unwrap();
        assert!(l.sources.contains(&"orders".to_string()));
        assert!(l.sources.contains(&"areas".to_string()));
        assert!(l
            .column_lineage
            .iter()
            .any(|e| e.target_column == "dt" && e.source_column == "dt"));
        assert!(l
            .column_lineage
            .iter()
            .any(|e| e.target_column == "name" && e.source_column == "name"));
    }

    #[test]
    fn union_collects_both_sides() {
        let sql = "SELECT id FROM a UNION ALL SELECT id FROM b";
        let l = analyze(sql).unwrap();
        assert!(l.sources.contains(&"a".to_string()));
        assert!(l.sources.contains(&"b".to_string()));
    }

    #[test]
    fn wildcard_projection() {
        let sql = "SELECT * FROM read_parquet('/x/*.parquet')";
        let l = analyze(sql).unwrap();
        assert_eq!(l.sources, vec!["/x/*.parquet"]);
    }

    #[test]
    fn invalid_sql_returns_error() {
        assert!(analyze("SELEKT bogus").is_err());
    }
}
