//! dbops-lineage：解析 DuckDB SQL 生成表级 + 字段级血缘。
//!
//! 输入：duckdb_query 步骤的 SQL（DuckDB 方言；read_parquet/read_csv
//! 函数路径按表处理）。
//! 输出：[`Lineage`]（源表→目标表 + 字段映射）。
//!
//! 设计范围（M3）：覆盖项目的实际查询形态——SELECT ... FROM ... JOIN /
//! 子查询 / COPY (SELECT..) TO / CTE。DDL 语义级推导（UDF 跨层传播）
//! 暂不做，字段映射只到「直接投影/别名」级。

use dbops_core::Result;
use serde::{Deserialize, Serialize};
use sqlparser::ast::{Query, SetExpr, Statement, TableFactor, TableWithJoins};
use sqlparser::dialect::DuckDbDialect;
use sqlparser::parser::Parser;

/// 一次血缘解析的完整结果。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Lineage {
    /// 上游表（含函数路径，如 read_parquet 的参数字符串）。
    pub sources: Vec<String>,
    /// 目标（本地语境 = lineage 所属步骤产出）。
    pub target: Option<String>,
    /// 字段映射：目标列 -> (来源表, 来源列)。ALL 表示 SELECT *。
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
                let cols = walk_query(q, &mut ctx);
                emit_edges(&cols, q, &mut ctx);
            }
            Statement::Copy { source, .. } => {
                // COPY (SELECT ...) TO '...'：分析内层查询
                if let sqlparser::ast::CopySource::Query(q) = source.as_ref() {
                    let cols = walk_query(q, &mut ctx);
                    emit_edges(&cols, q, &mut ctx);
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
    /// 输出列名。
    name: String,
    /// 来源 (表, 列)；SELECT * 为 None。
    origin: Option<(String, String)>,
}

fn walk_query(q: &Query, ctx: &mut Ctx) -> Vec<Projected> {
    match q.body.as_ref() {
        SetExpr::Select(sel) => {
            // FROM 表
            for t in &sel.from {
                walk_table(&t.table, ctx);
            }
            // 逗号分隔的多个 from 项
            for extra in sel.from.len()..0 {
                let _ = extra;
            }
            // 投影
            let mut cols = vec![];
            for item in &sel.projection {
                match item {
                    sqlparser::ast::SelectItem::UnnamedExpr(e) => {
                        cols.push(Projected {
                            name: expr_name(e),
                            origin: expr_origin(e),
                        });
                    }
                    sqlparser::ast::SelectItem::ExprWithAlias { expr, alias } => {
                        cols.push(Projected {
                            name: alias.value.clone(),
                            origin: expr_origin(expr),
                        });
                    }
                    sqlparser::ast::SelectItem::Wildcard(_) => {
                        cols.push(Projected {
                            name: "*".into(),
                            origin: None,
                        });
                    }
                    sqlparser::ast::SelectItem::QualifiedWildcard(_, _) => {
                        cols.push(Projected {
                            name: "*".into(),
                            origin: None,
                        });
                    }
                }
            }
            cols
        }
        SetExpr::Query(inner) => walk_query(inner, ctx),
        SetExpr::SetOperation { left, right, .. } => {
            // UNION/EXCEPT：两边都收，投影取左
            let mut cols = walk_setexpr(left, ctx);
            let _ = walk_setexpr(right, ctx);
            cols.drain(..)
                .map(|c| Projected {
                    name: c.name,
                    origin: None,
                })
                .collect()
        }
        _ => vec![],
    }
}

fn walk_setexpr(se: &SetExpr, ctx: &mut Ctx) -> Vec<Projected> {
    match se {
        SetExpr::Query(q) => walk_query(q, ctx),
        SetExpr::Select(sel) => walk_query(
            &Query {
                with: None,
                body: Box::new(SetExpr::Select(sel.clone())),
                order_by: None,
                limit: None,
                limit_by: vec![],
                offset: None,
                fetch: None,
                locks: vec![],
                for_clause: None,
                settings: None,
                format_clause: None,
            },
            ctx,
        ),
        _ => vec![],
    }
}

fn walk_table(t: &TableWithJoins, ctx: &mut Ctx) {
    match &t.table {
        TableFactor::Table { name, args, .. } => {
            if let Some(args) = args {
                // 函数表：read_parquet('path') 等——取首个字符串参数作为“表名”
                if let Some(arg) = args.first() {
                    if let sqlparser::ast::FunctionArg::Unnamed(
                        sqlparser::ast::FunctionArgExpr::Expr(e),
                    ) = arg
                    {
                        match e {
                            sqlparser::ast::Expr::Value(
                                sqlparser::ast::Value::SingleQuotedString(s),
                            ) => ctx.push_source(s),
                            sqlparser::ast::Expr::Identifier(id) => {
                                ctx.push_source(&format!("{{}}{}", id.value))
                            }
                            _ => {
                                ctx.push_source(&name.to_string());
                            }
                        }
                    }
                }
            } else {
                ctx.push_source(&name.to_string());
            }
        }
        TableFactor::Derived { subquery, .. } => {
            let _ = walk_query(subquery, ctx);
        }
        TableFactor::TableFunction { expr, .. } => {
            // 兼容版本差异：部分版本 read_parquet(...) 是 TableFunction
            let s = expr.to_string();
            ctx.push_source(&s);
        }
        _ => {}
    }
}

fn expr_name(e: &sqlparser::ast::Expr) -> String {
    match e {
        sqlparser::ast::Expr::Identifier(i) => i.value.clone(),
        sqlparser::ast::Expr::CompoundIdentifier(parts) => parts
            .iter()
            .map(|p| p.value.clone())
            .collect::<Vec<_>>()
            .join("."),
        sqlparser::ast::Expr::Function(f) => f.name.to_string(),
        sqlparser::ast::Expr::Cast { .. } => "cast".into(),
        _ => "expr".into(),
    }
}

fn expr_origin(e: &sqlparser::ast::Expr) -> Option<(String, String)> {
    match e {
        sqlparser::ast::Expr::Identifier(i) => Some(("*".into(), i.value.clone())),
        sqlparser::ast::Expr::CompoundIdentifier(parts) if parts.len() >= 2 => Some((
            parts[parts.len() - 2].value.clone(),
            parts[parts.len() - 1].value.clone(),
        )),
        sqlparser::ast::Expr::Function(f) => {
            // count(x) 等聚合：追溯到内部列
            for arg in &f.args {
                if let sqlparser::ast::FunctionArg::Unnamed(
                    sqlparser::ast::FunctionArgExpr::Expr(inner),
                ) = arg
                {
                    return expr_origin(inner);
                }
            }
            None
        }
        _ => None,
    }
}

fn emit_edges(cols: &[Projected], _q: &Query, ctx: &mut Ctx) {
    for c in cols {
        if let Some((table, column)) = &c.origin {
            // 表限定名还原：去掉 "t.col" 中 t 是别名的情况——保守策略：全表候选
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
        let l = analyze("SELECT dt, area, count(*) AS orders FROM read_parquet('/lake/orders/*.parquet') GROUP BY dt, area").unwrap();
        assert_eq!(l.sources, vec!["/lake/orders/*.parquet"]);
        // count(*) 有别名 orders；dt/area 直接投影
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
        // duckdb_query 组件实际下发的形态
        let sql = "COPY (SELECT area, sum(orders) AS total FROM input GROUP BY area) TO '/out/a.parquet' (FORMAT PARQUET);";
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
