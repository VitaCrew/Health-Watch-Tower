use std::{ops::ControlFlow, sync::Arc};

use anyhow::{anyhow, ensure, Context, Result};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, Duration, Utc};
use datafusion_common::{config::ConfigOptions, plan_err, DFSchema, ScalarValue, TableReference};
use datafusion_expr::{
    expr_fn::create_udf,
    logical_plan::builder::LogicalTableSource,
    planner::{ExprPlanner, PlannerResult, RawBinaryExpr},
    AggregateUDF, HigherOrderUDF, ScalarUDF, TableSource, Volatility, WindowUDF,
};
use datafusion_functions::core::coalesce;
use datafusion_functions_aggregate::{
    average::avg_udaf,
    count::count_udaf,
    min_max::{max_udaf, min_udaf},
    sum::sum_udaf,
};
use datafusion_sql::{
    planner::{ContextProvider, SqlToRel},
    unparser::{dialect::PostgreSqlDialect as OutputDialect, Unparser},
};
use deadpool_postgres::Pool;
use serde::Deserialize;
use serde_json::{json, Value};
use sqlparser::{
    ast::{
        BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Query, Select,
        SetExpr, Statement, TableFactor, Value as SqlValue, ValueWithSpan, Visit, VisitMut,
        Visitor, VisitorMut,
    },
    dialect::PostgreSqlDialect,
    parser::Parser,
};
use tokio::sync::Semaphore;

use crate::workload::{bounded_query, Busy, QUERY_STATEMENT_TIMEOUT};

const MAX_ROWS: usize = 100;
const MAX_BYTES: i32 = 256 * 1024;
static CONCURRENCY: Semaphore = Semaphore::const_new(2);

pub(super) fn tool() -> Value {
    json!({"name":"query_data_sql",
        "description":"Run one read-only SQL SELECT on data in one authorized domain and time window. Tables: events(kind, source_id, event_key, occurred_at, payload); series(kind, source_id, sample_key, occurred_at, value); records(kind, source_id, id, occurred_at, payload). Timestamps are timestamptz. JSON fields can be read with ->> and cast to numeric. Series value is JSON. Use unique output aliases, JOIN, GROUP BY, COUNT, SUM, AVG, MIN, MAX or COALESCE. Returns rows as JSON. Specify a deterministic ORDER BY when requesting a subset.",
        "inputSchema":{"type":"object","additionalProperties":false,"required":["domain_id","start","end","sql"],
            "properties":{"domain_id":{"type":"string"},"start":{"type":"string","format":"date-time"},
            "end":{"type":"string","format":"date-time"},"sql":{"type":"string","maxLength":8192}}},
        "annotations":{"readOnlyHint":true,"destructiveHint":false,"openWorldHint":false}})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    domain_id: String,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    sql: String,
}

pub(super) async fn run(pool: &Pool, subject: &str, domain: &str, args: &Value) -> Result<Value> {
    bounded_query(|_| query(pool, subject, domain, args)).await
}

async fn query(pool: &Pool, subject: &str, domain: &str, args: &Value) -> Result<Value> {
    let request: Request = serde_json::from_value(args.clone())?;
    ensure!(
        request.domain_id == domain && !subject.is_empty(),
        "missing authorized domain"
    );
    ensure!(
        request.start < request.end && request.end - request.start <= Duration::days(7),
        "provide a nonempty SQL query window of at most seven days"
    );
    ensure!(
        !request.sql.is_empty() && request.sql.len() <= 8192,
        "SQL must be between 1 and 8192 bytes"
    );
    let permit = CONCURRENCY.try_acquire().map_err(|_| Busy)?;
    let (send, receive) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("watch-tower-sql".into())
        .stack_size(32 * 1024 * 1024)
        .spawn(move || {
            let converted = compile(&request.sql);
            let _ = send.send((converted, permit));
        })?;
    let (converted, _permit) = receive.await.context("SQL planner stopped")?;
    let query = converted?;
    let mut db = pool.get().await?;
    let tx = db.build_transaction().read_only(true).start().await?;
    tx.batch_execute(&format!(
        "SET LOCAL search_path = pg_catalog; SET LOCAL TIME ZONE 'UTC';\
        SET LOCAL standard_conforming_strings = on; {QUERY_STATEMENT_TIMEOUT}"
    ))
    .await?;
    // Bind scope independently of the model's query. Only these projected relations are visible.
    let sql = format!("WITH
        events AS (
            SELECT kind,source_id,event_key,occurred_at,payload FROM watch_tower.retained_ingest_event
            WHERE (subject_id,domain_id)=($1,$2) AND occurred_at >= $3 AND occurred_at < $4
        ), series AS (
            SELECT kind,source_id,sample_key,occurred_at,value FROM watch_tower.series_read
            WHERE (subject_id,domain_id)=($1,$2) AND occurred_at >= $3 AND occurred_at < $4
        ), records AS (
            SELECT r.record_type AS kind,r.source AS source_id,r.id,r.occurred_at,r.payload
            FROM watch_tower.timeline_records($1,$2,$3,$4,true,NULL,NULL,NULL,false) v
            CROSS JOIN LATERAL (SELECT (v.record_row).*) r
        ), result AS MATERIALIZED (
            SELECT row_to_json(q) AS item FROM ({query}) q LIMIT {fetch}
        ), sized AS (
            SELECT count(*) AS n, sum(octet_length(item::text)) AS bytes FROM result
        )
        SELECT n, CASE WHEN bytes + n + 1 <= $5::integer AND n <= {MAX_ROWS} THEN
             (SELECT json_agg(item) FROM result) END AS rows FROM sized", fetch = MAX_ROWS + 1);
    let row = tx
        .query_one(
            &sql,
            &[&subject, &domain, &request.start, &request.end, &MAX_BYTES],
        )
        .await?;
    let count: i64 = row.get(0);
    ensure!(
        count <= MAX_ROWS as i64,
        "result exceeds 100 rows; filter, group, or add LIMIT"
    );
    let rows = if count == 0 {
        json!([])
    } else {
        row.get::<_, Option<Value>>(1)
            .context("result exceeds 256 KiB; select fewer columns or rows")?
    };
    tx.commit().await?;
    Ok(json!({"rows":rows}))
}

struct Catalog(ConfigOptions, [Arc<dyn ExprPlanner>; 1]);
const JSON_TEXT_FUNCTION: &str = "watch_tower_json_text";

#[derive(Debug)]
struct JsonTextPlanner(ScalarUDF);

impl ExprPlanner for JsonTextPlanner {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        _: &DFSchema,
    ) -> datafusion_common::Result<PlannerResult<RawBinaryExpr>> {
        if expr.op != BinaryOperator::LongArrow {
            return Ok(PlannerResult::Original(expr));
        }
        if !matches!(
            &expr.right,
            datafusion_expr::Expr::Literal(
                ScalarValue::Utf8(Some(_)) | ScalarValue::Utf8View(Some(_)),
                _
            )
        ) {
            return plan_err!("use a quoted JSON object key after ->>");
        }
        Ok(PlannerResult::Planned(
            self.0.call(vec![expr.left, expr.right]),
        ))
    }
}

// DataFusion needs the operator's output type to plan an aggregate. Restore
// the original PostgreSQL operator in the emitted AST, where JSONB is evaluated.
struct RestoreJsonText;

impl VisitorMut for RestoreJsonText {
    type Break = &'static str;

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(function) = expr else {
            return ControlFlow::Continue(());
        };
        if function.name.to_string() != JSON_TEXT_FUNCTION {
            return ControlFlow::Continue(());
        }
        let FunctionArguments::List(arguments) = &function.args else {
            return ControlFlow::Break("could not regenerate JSON key access");
        };
        let [FunctionArg::Unnamed(FunctionArgExpr::Expr(left)), FunctionArg::Unnamed(FunctionArgExpr::Expr(right))] =
            arguments.args.as_slice()
        else {
            return ControlFlow::Break("could not regenerate JSON key access");
        };
        *expr = Expr::Nested(Box::new(Expr::BinaryOp {
            left: Box::new(left.clone()),
            op: BinaryOperator::LongArrow,
            right: Box::new(right.clone()),
        }));
        ControlFlow::Continue(())
    }
}

fn fields(table: &str) -> Option<Arc<Schema>> {
    let (key, data) = match table {
        "events" => ("event_key", "payload"),
        "series" => ("sample_key", "value"),
        "records" => ("id", "payload"),
        _ => return None,
    };
    Some(Arc::new(Schema::new(vec![
        Field::new("kind", DataType::Utf8, false),
        Field::new("source_id", DataType::Utf8, true),
        Field::new(key, DataType::Utf8, false),
        Field::new(
            "occurred_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        // DataFusion plans JSON access operators. PostgreSQL evaluates them on the JSONB value.
        Field::new(data, DataType::Utf8, true),
    ])))
}

impl ContextProvider for Catalog {
    fn get_expr_planners(&self) -> &[Arc<dyn ExprPlanner>] {
        &self.1
    }

    fn get_table_source(
        &self,
        name: TableReference,
    ) -> datafusion_common::Result<Arc<dyn TableSource>> {
        if let TableReference::Bare { table } = name {
            if let Some(schema) = fields(&table) {
                return Ok(Arc::new(LogicalTableSource::new(schema)));
            }
        }
        plan_err!("use only events, series, or records")
    }
    fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
        (name == "coalesce").then(coalesce)
    }
    fn get_higher_order_meta(&self, _: &str) -> Option<Arc<HigherOrderUDF>> {
        None
    }
    fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
        match name {
            "count" => Some(count_udaf()),
            "sum" => Some(sum_udaf()),
            "avg" => Some(avg_udaf()),
            "min" => Some(min_udaf()),
            "max" => Some(max_udaf()),
            _ => None,
        }
    }
    fn get_window_meta(&self, _: &str) -> Option<Arc<WindowUDF>> {
        None
    }
    fn get_variable_type(&self, _: &[String]) -> Option<DataType> {
        None
    }
    fn options(&self) -> &ConfigOptions {
        &self.0
    }
    fn udf_names(&self) -> Vec<String> {
        vec!["coalesce".into()]
    }
    fn higher_order_function_names(&self) -> Vec<String> {
        vec![]
    }
    fn udaf_names(&self) -> Vec<String> {
        ["count", "sum", "avg", "min", "max"]
            .map(str::to_owned)
            .to_vec()
    }
    fn udwf_names(&self) -> Vec<String> {
        vec![]
    }
}

fn compile(sql: &str) -> Result<String> {
    let mut statements = Parser::new(&PostgreSqlDialect {})
        .with_recursion_limit(48)
        .try_with_sql(sql)?
        .parse_statements()?;
    ensure!(statements.len() == 1, "provide one SELECT statement");
    let statement = statements.pop().unwrap();
    validate(&statement, false)?;
    let mut options = ConfigOptions::new();
    options.execution.time_zone = Some("UTC".parse()?);
    let json_text = create_udf(
        JSON_TEXT_FUNCTION,
        vec![DataType::Utf8; 2],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|_| plan_err!("JSON key access is executed by PostgreSQL")),
    );
    let plan = SqlToRel::new(&Catalog(options, [Arc::new(JsonTextPlanner(json_text))]))
        .sql_statement_to_plan(statement)?;
    let mut names = std::collections::HashSet::new();
    ensure!(
        plan.schema()
            .fields()
            .iter()
            .all(|field| names.insert(field.name())),
        "use unique output column names"
    );
    let mut statement = Unparser::new(&OutputDialect {}).plan_to_sql(&plan)?;
    if let ControlFlow::Break(message) = VisitMut::visit(&mut statement, &mut RestoreJsonText) {
        return Err(anyhow!(message));
    }
    // Check the final text's PostgreSQL parse before embedding it in the server query.
    let output = statement.to_string();
    let parsed = Parser::parse_sql(&PostgreSqlDialect {}, &output)?;
    ensure!(
        parsed.len() == 1,
        "could not regenerate one SELECT statement"
    );
    validate(&parsed[0], true)?;
    Ok(parsed[0].to_string())
}

fn validate(statement: &Statement, emitted: bool) -> Result<()> {
    match statement.visit(&mut SelectOnly { emitted, nodes: 0 }) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(message) => Err(anyhow!(message)),
    }
}

struct SelectOnly {
    emitted: bool,
    nodes: usize,
}

impl Visitor for SelectOnly {
    type Break = &'static str;

    fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<Self::Break> {
        if !matches!(statement, Statement::Query(_)) {
            return ControlFlow::Break("provide one SELECT statement");
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        self.nodes += 1;
        if self.nodes > 32
            || !matches!(query.body.as_ref(), SetExpr::Select(_) | SetExpr::Query(_))
            || !query.locks.is_empty()
            || query.for_clause.is_some()
            || query.settings.is_some()
            || query.format_clause.is_some()
            || !query.pipe_operators.is_empty()
            || query
                .with
                .as_ref()
                .is_some_and(|with| self.emitted || with.recursive)
        {
            return ControlFlow::Break("unsupported SELECT clause or query complexity");
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Self::Break> {
        if select.into.is_some() {
            return ControlFlow::Break("SELECT INTO is unavailable");
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        match factor {
            TableFactor::Table {
                name,
                args: None,
                with_hints,
                version: None,
                with_ordinality: false,
                partitions,
                json_path: None,
                sample: None,
                index_hints,
                ..
            } if with_hints.is_empty()
                && partitions.is_empty()
                && index_hints.is_empty()
                && (!self.emitted
                    || ["events", "series", "records"].iter().any(|table| {
                        name.to_string() == *table || name.to_string() == format!("\"{table}\"")
                    })) =>
            {
                ControlFlow::Continue(())
            }
            TableFactor::Derived { sample: None, .. } => ControlFlow::Continue(()),
            _ => ControlFlow::Break("use ordinary tables or SELECT subqueries"),
        }
    }

    fn pre_visit_value(&mut self, value: &ValueWithSpan) -> ControlFlow<Self::Break> {
        if matches!(value.value, SqlValue::Placeholder(_)) {
            return ControlFlow::Break("SQL parameters are reserved for server scope");
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if !self.emitted {
            return ControlFlow::Continue(());
        }
        let allowed = match expr {
            Expr::Function(f) => ["count", "sum", "avg", "min", "max", "coalesce"]
                .contains(&f.name.to_string().as_str()),
            Expr::Cast {
                data_type,
                format: None,
                ..
            } => [
                "BIGINT",
                "INTEGER",
                "SMALLINT",
                "DOUBLE PRECISION",
                "REAL",
                "TEXT",
                "BOOLEAN",
                "DATE",
                "TIMESTAMP",
                "TIMESTAMP WITH TIME ZONE",
                "NUMERIC",
                "DECIMAL",
            ]
            .contains(&data_type.to_string().as_str()),
            Expr::BinaryOp { op, .. } => matches!(
                op,
                BinaryOperator::Plus
                    | BinaryOperator::Minus
                    | BinaryOperator::Multiply
                    | BinaryOperator::Divide
                    | BinaryOperator::Modulo
                    | BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::And
                    | BinaryOperator::Or
                    | BinaryOperator::Arrow
                    | BinaryOperator::LongArrow
            ),
            Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::Value(_)
            | Expr::Nested(_)
            | Expr::Case { .. }
            | Expr::Subquery(_)
            | Expr::Exists { .. }
            | Expr::InSubquery { .. }
            | Expr::InList { .. }
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::Between { .. }
            | Expr::UnaryOp { .. } => true,
            _ => false,
        };
        if allowed {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break("unsupported SQL expression or function")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{compile, run};

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
    async fn sql_query_uses_shared_budget_and_recovers() -> anyhow::Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let pool = crate::store::connect(fixture.url()).await?;
        let mut db = pool.get().await?;
        let lock = db.transaction().await?;
        lock.batch_execute("LOCK TABLE watch_tower.record IN ACCESS EXCLUSIVE MODE")
            .await?;
        let now = chrono::Utc::now();
        let args = serde_json::json!({
            "domain_id":"budget", "start":now-chrono::Duration::hours(1), "end":now,
            "sql":"SELECT COUNT(*) AS n FROM records"
        });
        let error = run(&pool, "budget-subject", "budget", &args)
            .await
            .expect_err("query should end at its database budget");
        let response = super::super::tool_execution_error(&error);
        assert_eq!(response["structuredContent"]["code"], "query_budget_exceeded");
        assert_eq!(response["structuredContent"]["retryable"], false);

        lock.rollback().await?;
        let response = run(&pool, "budget-subject", "budget", &args).await?;
        assert_eq!(response["rows"], serde_json::json!([{"n":0}]));
        Ok(())
    }

    #[test]
    fn sql_query_regenerates_json_key_inside_aggregate() -> anyhow::Result<()> {
        let sql =
            compile("SELECT SUM(CAST(payload ->> 'amount' AS BIGINT)) AS total FROM records")?;
        assert!(sql.contains("->> 'amount'"), "{sql}");
        Ok(())
    }

    #[test]
    fn sql_query_preserves_offset_cast() -> anyhow::Result<()> {
        let sql = compile("SELECT COUNT(*) AS n FROM events WHERE occurred_at >= TIMESTAMPTZ '2026-12-04T05:00:00+09:00'")?;
        assert!(sql.contains("TIMESTAMP WITH TIME ZONE"), "{sql}");
        assert!(sql.contains("+09:00"), "{sql}");
        Ok(())
    }

    #[test]
    fn sql_query_only_accepts_scoped_selects() {
        for sql in [
            "SELECT COUNT(*) FROM unrelated",
            "SELECT COUNT(*) FROM public.events",
            "SELECT 1; SELECT 2",
            "CREATE TABLE example (id BIGINT)",
            "SELECT * INTO new_table FROM events",
            "SELECT * FROM events FOR UPDATE",
            "SELECT $1",
        ] {
            assert!(compile(sql).is_err(), "accepted {sql}");
        }
    }
}
