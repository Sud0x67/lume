//! Framework-independent use cases and ports.
mod checkpoint_lifecycle;
pub use checkpoint_lifecycle::*;
mod explain;
pub use explain::*;
mod cte;
mod join_scope;
mod relational;
mod sql_journal;
pub use sql_journal::*;
mod control_journal;
pub use control_journal::*;
mod computed;
mod expression;
pub use computed::ComputedColumns;
mod operation;
pub use operation::*;
mod kafka;
mod service;
mod state;
pub use expression::{bind, infer};
use expression::{check_grouped, column_index, common_expression_type};
pub use kafka::*;
use lume_core::*;
pub use service::*;
pub use state::*;
use std::collections::BTreeMap;

pub trait SqlFrontend: Send + Sync {
    fn parse(&self, sql: &str) -> Result<Vec<Statement>>;
}
pub trait CatalogRepository {
    fn table(&self, name: &str) -> Option<&Table>;
    fn tables(&self) -> Vec<&Table>;
    fn create(&mut self, table: Table, if_not_exists: bool) -> Result<()>;
    fn drop_table(&mut self, name: &str, if_exists: bool) -> Result<()>;
}
#[derive(Clone, Default)]
pub struct Catalog {
    tables: BTreeMap<String, Table>,
}
impl CatalogRepository for Catalog {
    fn table(&self, name: &str) -> Option<&Table> {
        self.tables.get(&name.to_lowercase())
    }
    fn tables(&self) -> Vec<&Table> {
        self.tables.values().collect()
    }
    fn create(&mut self, table: Table, if_not_exists: bool) -> Result<()> {
        let name = table.name.to_lowercase();
        if self.tables.contains_key(&name) {
            return if if_not_exists {
                Ok(())
            } else {
                Err(Error::validation(format!(
                    "table '{}' already exists",
                    table.name
                )))
            };
        }
        self.tables.insert(name, table);
        Ok(())
    }
    fn drop_table(&mut self, name: &str, if_exists: bool) -> Result<()> {
        if self.tables.remove(&name.to_lowercase()).is_none() && !if_exists {
            Err(Error::validation(format!("table '{name}' does not exist")))
        } else {
            Ok(())
        }
    }
}
#[derive(Clone, Debug)]
pub struct SessionConfig {
    pub mode: ExecutionMode,
    pub timezone: String,
    pub checkpoint_interval_ms: Option<u64>,
    pub parallelism: usize,
    pub memory_limit_bytes: usize,
    pub state: StateConfig,
}
impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            mode: ExecutionMode::Streaming,
            timezone: "UTC".into(),
            checkpoint_interval_ms: None,
            parallelism: 1,
            memory_limit_bytes: 64 * 1024 * 1024,
            state: StateConfig::default(),
        }
    }
}
impl SessionConfig {
    pub fn set(&mut self, key: &str, value: &str) -> Result<()> {
        match key {
            "execution.runtime-mode" => {
                self.mode = match value.to_lowercase().as_str() {
                    "streaming" => ExecutionMode::Streaming,
                    "batch" => ExecutionMode::Batch,
                    "automatic" => {
                        return Err(Error::unsupported(
                            "SQL automatic mode is a Lume extension; use explicit streaming or batch",
                        ));
                    }
                    _ => {
                        return Err(Error::validation(
                            "execution.runtime-mode must be streaming or batch",
                        ));
                    }
                }
            }
            "table.local-time-zone" => {
                if !matches!(value, "UTC" | "Asia/Shanghai" | "+00:00" | "+08:00") {
                    return Err(Error::unsupported(format!(
                        "timezone '{value}' is not supported yet"
                    )));
                }
                self.timezone = value.into();
            }
            "execution.checkpointing.interval" => {
                self.checkpoint_interval_ms = Some(duration_ms(value)? as u64)
            }
            "parallelism.default" => {
                self.parallelism = value
                    .parse()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(|| Error::validation("parallelism must be positive"))?
            }
            "lume.memory.limit" => {
                self.memory_limit_bytes = value
                    .parse()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(|| Error::validation("memory budget must be positive bytes"))?
            }
            "lume.state.backend" => {
                self.state.backend = match value {
                    "memory" => StateBackend::Memory,
                    "disk" => StateBackend::Disk,
                    _ => {
                        return Err(Error::validation(
                            "lume.state.backend must be memory or disk",
                        ));
                    }
                };
            }
            "lume.state.cache.bytes" => {
                self.state.cache_bytes = value
                    .parse()
                    .ok()
                    .filter(|size| *size >= 65536)
                    .ok_or_else(|| Error::validation("state cache must be at least 65536 bytes"))?;
            }
            "lume.state.local-dir" => {
                if value.is_empty() {
                    return Err(Error::validation("state local directory must not be empty"));
                }
                self.state.local_directory = Some(value.into());
            }
            _ => {
                return Err(Error::unsupported(format!(
                    "configuration '{key}' is not implemented"
                )));
            }
        }
        Ok(())
    }
}
pub fn duration_ms(s: &str) -> Result<i64> {
    let parts = s.split_whitespace().collect::<Vec<_>>();
    let n: i64 = parts
        .first()
        .ok_or_else(|| Error::validation("missing duration"))?
        .parse()
        .map_err(|_| Error::validation("invalid duration"))?;
    let factor = match parts.get(1).unwrap_or(&"ms").to_ascii_lowercase().as_str() {
        "ms" | "milli" | "millisecond" | "milliseconds" => 1,
        "s" | "sec" | "second" | "seconds" => 1000,
        "m" | "min" | "minute" | "minutes" => 60_000,
        "h" | "hour" | "hours" => 3_600_000,
        "d" | "day" | "days" => 86_400_000,
        _ => return Err(Error::validation("unsupported duration unit")),
    };
    n.checked_mul(factor)
        .filter(|n| *n > 0)
        .ok_or_else(|| Error::validation("duration must be positive and in range"))
}

pub fn validate_table(table: &Table) -> Result<()> {
    let mut resolved = table.clone();
    resolved.schema = ComputedColumns::resolve(&table.schema)?.schema;
    let table = &resolved;
    if table.schema.is_empty() {
        return Err(Error::validation("table must have columns"));
    }
    let mut names = std::collections::BTreeSet::new();
    for field in &table.schema {
        if !names.insert(field.name.to_lowercase()) {
            return Err(Error::validation(format!(
                "duplicate column {}",
                field.name
            )));
        }
        if let LogicalType::Timestamp { precision, .. } = field.data_type
            && precision > 3
        {
            return Err(Error::unsupported(
                "execution currently preserves timestamp precision up to milliseconds; use TIMESTAMP(3)",
            ));
        }
    }
    for key in &table.primary_key {
        let f = table
            .schema
            .iter()
            .find(|f| f.name.eq_ignore_ascii_case(key))
            .ok_or_else(|| Error::validation(format!("unknown primary key column {key}")))?;
        if f.nullable {
            return Err(Error::validation(format!(
                "primary key column {key} must be NOT NULL"
            )));
        }
        if f.computed.is_some() {
            return Err(Error::validation(
                "primary keys must reference physical columns",
            ));
        }
    }
    if let Some(w) = &table.watermark {
        let f = table
            .schema
            .iter()
            .find(|f| f.name.eq_ignore_ascii_case(&w.column))
            .ok_or_else(|| Error::validation("unknown watermark column"))?;
        if !matches!(f.data_type, LogicalType::Timestamp { .. }) || w.delay_ms < 0 {
            return Err(Error::validation(
                "watermark requires timestamp and nonnegative delay",
            ));
        }
    }
    let connector = table
        .options
        .get("connector")
        .ok_or_else(|| Error::validation("missing connector option"))?;
    if !matches!(
        connector.as_str(),
        "filesystem" | "print" | "datagen" | "blackhole" | "kafka"
    ) {
        return Err(Error::unsupported(format!(
            "connector '{connector}' is not implemented"
        )));
    }
    if connector == "kafka" {
        validate_kafka_table(table)?;
        return Ok(());
    }
    let common = [
        "connector",
        "path",
        "format",
        "csv.field-delimiter",
        "csv.ignore-first-line",
        "source.monitor-interval",
        "rows-per-second",
        "number-of-rows",
    ];
    for key in table.options.keys() {
        if !common.contains(&key.as_str()) && !key.starts_with("fields.") {
            return Err(Error::unsupported(format!(
                "connector option '{key}' is not implemented"
            )));
        }
    }
    if connector == "filesystem" {
        if !table.options.contains_key("path") {
            return Err(Error::validation("filesystem requires path"));
        }
        if !matches!(
            table.options.get("format").map(String::as_str),
            Some("json" | "csv" | "parquet")
        ) {
            return Err(Error::unsupported(
                "filesystem format must be json, csv, or parquet",
            ));
        }
    }
    Ok(())
}

pub fn compile(
    query: &Query,
    sink: Option<&Table>,
    catalog: &impl CatalogRepository,
    config: &SessionConfig,
) -> Result<PhysicalPlan> {
    if relational::validate_query_shape(query)?.1 {
        let mut expanded = cte::resolve(query, catalog, config)?;
        if config.parallelism > 1 && expanded.from.is_none() {
            // Scalar WITH bodies have no hashable input columns. Retain a
            // unary query boundary so relational stages can execute the one
            // Singleton input and one Final without inventing routing keys.
            expanded = Query {
                projection: vec![NamedExpr {
                    expr: Expr::Wildcard,
                    alias: None,
                }],
                from: Some(Relation::Subquery(Box::new(expanded))),
                filter: None,
                group_by: vec![],
                having: None,
                order_by: vec![],
                limit: None,
                distinct: false,
            };
        }
        let mut plan = compile(&expanded, sink, catalog, config)?;
        if plan.mode == ExecutionMode::Batch {
            relational::optimize_shared(&mut plan)?;
        } else if config.mode == ExecutionMode::Auto {
            return Err(Error::unsupported(
                "automatic streaming WITH mode requires explicit streaming configuration",
            ));
        }
        relational::port_nullability(&mut plan);
        cte::unique_result_names(&mut plan);
        return Ok(plan);
    }
    let physical_sink = sink
        .map(|table| {
            let mut table = table.clone();
            table.schema = ComputedColumns::resolve(&table.schema)?.physical_schema();
            if table.schema.is_empty() {
                return Err(Error::validation("sink requires writable physical columns"));
            }
            if table.watermark.as_ref().is_some_and(|w| {
                !table
                    .schema
                    .iter()
                    .any(|f| f.name.eq_ignore_ascii_case(&w.column))
            }) {
                table.watermark = None;
            }
            Ok(table)
        })
        .transpose()?;
    let sink = physical_sink.as_ref();
    if config.state.backend == StateBackend::Disk
        && config.state.cache_bytes > config.memory_limit_bytes / 2
    {
        return Err(Error::validation(
            "disk state cache must fit within half the task memory budget",
        ));
    }
    let (mut source, mut input_schema, mut window, boundedness, mut scope) =
        source_plan(query.from.as_ref(), catalog, config)?;
    let mode = match config.mode {
        ExecutionMode::Auto => {
            if boundedness == Boundedness::Bounded {
                ExecutionMode::Batch
            } else {
                ExecutionMode::Streaming
            }
        }
        m => m,
    };
    if mode == ExecutionMode::Batch && boundedness == Boundedness::Unbounded {
        return Err(Error::validation(
            "batch execution requires bounded sources",
        ));
    }
    validate_cumulate_time(mode, &source, window.as_ref())?;
    if let Some(window) = &window {
        window.validate()?;
        input_schema.extend([
            Field {
                name: "window_start".into(),
                data_type: LogicalType::Timestamp {
                    precision: 3,
                    local_timezone: false,
                },
                nullable: false,
                computed: None,
            },
            Field {
                name: "window_end".into(),
                data_type: LogicalType::Timestamp {
                    precision: 3,
                    local_timezone: false,
                },
                nullable: false,
                computed: None,
            },
            Field {
                name: "window_time".into(),
                data_type: LogicalType::Timestamp {
                    precision: 3,
                    local_timezone: false,
                },
                nullable: false,
                computed: None,
            },
        ]);
    }
    if window.is_some()
        && let Some(scope) = &mut scope
    {
        scope.append_window_fields(
            &input_schema[source.schema().len()..],
            source.schema().len(),
        );
    }
    prune_computed(&mut source, &mut input_schema, &mut window, query, mode)?;
    let bind_input = |expr: &Expr| {
        if matches!(source, SourcePlan::Relational(_)) {
            scope
                .as_ref()
                .expect("relational namespace")
                .bind(expr, &input_schema)
        } else {
            bind(expr, &input_schema)
        }
    };
    let mut projection = vec![];
    for item in &query.projection {
        let qualified_star = if let Expr::Column(name) = &item.expr {
            name.strip_suffix(".*")
        } else {
            None
        };
        if item.expr == Expr::Wildcard || qualified_star.is_some() {
            if let Some(scope) = &scope {
                projection.extend(scope.star(qualified_star)?);
                continue;
            }
            let mut expanded = 0;
            for (i, field) in input_schema.iter().enumerate() {
                if let Some(qualifier) = qualified_star {
                    if matches!(source, SourcePlan::Relational(_)) {
                        if !field.name.rsplit_once('.').is_some_and(|(q, _)| {
                            q.eq_ignore_ascii_case(qualifier)
                                || q.to_lowercase()
                                    .ends_with(&format!(".{}", qualifier.to_lowercase()))
                        }) {
                            continue;
                        }
                    } else {
                        let known = match query.from.as_ref() {
                            Some(Relation::Table { name, alias }) => alias
                                .as_deref()
                                .unwrap_or(name)
                                .eq_ignore_ascii_case(qualifier),
                            Some(Relation::Values {
                                alias: Some(alias), ..
                            }) => alias.eq_ignore_ascii_case(qualifier),
                            _ => false,
                        };
                        if !known {
                            continue;
                        }
                    }
                }
                expanded += 1;
                projection.push(NamedExpr {
                    expr: Expr::InputRef(i),
                    alias: Some(if matches!(source, SourcePlan::Relational(_)) {
                        field.name.rsplit('.').next().unwrap().to_owned()
                    } else {
                        field.name.clone()
                    }),
                });
            }
            if qualified_star.is_some() && expanded == 0 {
                return Err(Error::validation("unknown wildcard relation qualifier"));
            }
        } else {
            projection.push(NamedExpr {
                expr: bind_input(&item.expr)?,
                alias: item.alias.clone().or_else(|| {
                    if let Expr::Column(n) = &item.expr {
                        Some(n.rsplit('.').next().unwrap_or(n).into())
                    } else {
                        None
                    }
                }),
            });
        }
    }
    let group_by = query
        .group_by
        .iter()
        .map(|expr| {
            if let Some(scope) = &scope {
                scope.bind_group(expr, &input_schema)
            } else {
                bind_input(expr)
            }
        })
        .collect::<Result<Vec<_>>>()?;
    if group_by.iter().any(Expr::aggregate) {
        return Err(Error::validation("GROUP BY cannot contain aggregates"));
    }
    let aggregate = !group_by.is_empty() || projection.iter().any(|p| p.expr.aggregate());
    if aggregate {
        for p in &projection {
            check_grouped(&p.expr, &group_by, false)?;
        }
    }
    if window.is_some() && aggregate {
        let width = input_schema.len();
        if !group_by.contains(&Expr::InputRef(width - 3))
            || !group_by.contains(&Expr::InputRef(width - 2))
        {
            return Err(Error::unsupported(
                "window aggregation currently requires GROUP BY window_start, window_end",
            ));
        }
    }
    if aggregate
        && mode == ExecutionMode::Streaming
        && window.is_none()
        && (query.distinct || !query.order_by.is_empty() || query.limit.is_some())
    {
        return Err(Error::unsupported(
            "DISTINCT, ORDER BY and LIMIT on updating aggregates are not implemented yet",
        ));
    }
    let bind_raw = |expr: &Expr| {
        if let Some(scope) = &scope {
            scope.bind_raw(expr, &input_schema)
        } else {
            bind_input(expr)
        }
    };
    let filter = query.filter.as_ref().map(bind_raw).transpose()?;
    if let Some(f) = &filter {
        if f.aggregate() {
            return Err(Error::validation("WHERE cannot contain aggregates"));
        }
        if infer(f, &input_schema)? != LogicalType::Boolean {
            return Err(Error::validation("WHERE requires boolean expression"));
        }
    }
    let having = query.having.as_ref().map(bind_raw).transpose()?;
    if let Some(h) = &having {
        check_grouped(h, &group_by, false)?;
        if infer(h, &input_schema)? != LogicalType::Boolean {
            return Err(Error::validation("HAVING requires boolean expression"));
        }
    }
    let output_schema = projection
        .iter()
        .enumerate()
        .map(|(i, p)| {
            Ok(Field {
                name: p.alias.clone().unwrap_or_else(|| format!("EXPR${i}")),
                data_type: infer(&p.expr, &input_schema)?,
                nullable: true,
                computed: None,
            })
        })
        .collect::<Result<Schema>>()?;
    let order_by = query
        .order_by
        .iter()
        .map(|o| {
            let expr = match &o.expr {
                Expr::Literal(Value::Int(i)) if *i > 0 && (*i as usize) <= output_schema.len() => {
                    Expr::InputRef(*i as usize - 1)
                }
                _ if matches!(source, SourcePlan::Relational(_)) => scope
                    .as_ref()
                    .expect("relational namespace")
                    .order(&o.expr, &input_schema, &projection, &output_schema)?,
                _ => bind(&o.expr, &output_schema)?,
            };
            Ok(OrderExpr {
                expr,
                ascending: o.ascending,
                nulls_first: o.nulls_first,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    if boundedness == Boundedness::Unbounded && !order_by.is_empty() {
        return Err(Error::unsupported(
            "global ORDER BY on unbounded input has no final result",
        ));
    }
    let changelog = if mode == ExecutionMode::Streaming
        && (aggregate && window.is_none()
            || matches!(&source, SourcePlan::Relational(input) if input.requires_changes()))
    {
        ChangelogMode::Retract
    } else {
        ChangelogMode::Append
    };
    if let Some(table) = sink {
        let connector = table
            .options
            .get("connector")
            .map(String::as_str)
            .unwrap_or("");
        if !matches!(connector, "print" | "filesystem" | "blackhole" | "kafka") {
            return Err(Error::validation("connector is not a sink"));
        }
        if matches!(connector, "filesystem" | "kafka") && changelog != ChangelogMode::Append {
            return Err(Error::validation(
                "append-only sink cannot accept an updating relation; use a final window or batch mode",
            ));
        }
        if connector == "kafka" {
            let options = KafkaSinkOptions::parse(table)?;
            if options.delivery == KafkaDelivery::ExactlyOnce
                && mode == ExecutionMode::Streaming
                && config.checkpoint_interval_ms.is_none()
            {
                return Err(Error::validation(
                    "streaming exactly-once Kafka sink requires execution.checkpointing.interval",
                ));
            }
        }
        if table.schema.len() != output_schema.len() {
            return Err(Error::validation(format!(
                "sink expects {} columns, query produces {}",
                table.schema.len(),
                output_schema.len()
            )));
        }
        for (actual, expected) in output_schema.iter().zip(&table.schema) {
            if !assignable(&actual.data_type, &expected.data_type) {
                return Err(Error::validation(format!(
                    "sink column {} expects {}, got {}",
                    expected.name, expected.data_type, actual.data_type
                )));
            }
        }
    }
    let mut plan = PhysicalPlan {
        mode,
        source,
        input_schema,
        window,
        projection,
        filter,
        group_by,
        having,
        order_by,
        limit: query.limit,
        distinct: query.distinct,
        output_schema,
        sink: sink.cloned(),
        nodes: vec![],
        boundedness,
        changelog,
        aggregate,
    };
    if plan.is_streaming_relational() && (plan.distinct || !plan.order_by.is_empty()) {
        return Err(Error::unsupported(
            "streaming relational DISTINCT/ORDER BY is not implemented",
        ));
    }
    if matches!(plan.source, SourcePlan::Relational(_)) {
        relational::optimize(&mut plan)?;
        relational::port_nullability(&mut plan);
        if scope.as_ref().is_some_and(|s| s.merged) {
            cte::unique_result_names(&mut plan);
        }
    }
    relational::port_nullability(&mut plan);
    if config.parallelism > 1
        && plan.mode == ExecutionMode::Batch
        && plan.distinct
        && !matches!(plan.source, SourcePlan::Relational(_))
    {
        let mut projected = plan.clone();
        projected.distinct = false;
        projected.order_by.clear();
        projected.limit = None;
        projected.sink = None;
        projected.nodes = plan_nodes(&projected);
        let input = RelInput::kernel(projected, None)?;
        let mut outer = plan;
        outer.source = SourcePlan::Relational(Box::new(input));
        outer.input_schema = outer.output_schema.clone();
        outer.projection = outer
            .output_schema
            .iter()
            .enumerate()
            .map(|(i, f)| NamedExpr {
                expr: Expr::InputRef(i),
                alias: Some(f.name.clone()),
            })
            .collect();
        outer.filter = None;
        outer.group_by.clear();
        outer.having = None;
        outer.window = None;
        outer.aggregate = false;
        plan = outer;
    }
    plan.nodes = plan_nodes(&plan);
    Ok(plan)
}
pub(crate) fn plan_nodes(plan: &PhysicalPlan) -> Vec<PlanNode> {
    if plan.contains_shared()
        && let Ok(g) = RelBatchPlan::build(plan)
    {
        return g
            .dag
            .stages
            .iter()
            .map(|s| PlanNode {
                id: s.id as usize,
                label: g.label(s.id).into(),
                inputs: g
                    .parents(s.id)
                    .unwrap_or_default()
                    .into_iter()
                    .map(usize::from)
                    .collect(),
                detail: format!(
                    "{} columns; shared={:?}",
                    s.output.len(),
                    g.shared
                        .iter()
                        .filter(|(_, stage)| **stage == s.id)
                        .map(|(id, _)| *id)
                        .collect::<Vec<_>>()
                ),
            })
            .collect();
    }
    let mut nodes = if let SourcePlan::Relational(input) = &plan.source {
        let mut nodes = vec![];
        relational::nodes(input, &mut nodes);
        nodes
    } else {
        vec![PlanNode {
            id: 0,
            label: match &plan.source {
                SourcePlan::Table(t) => format!("Source: {}", t.name),
                SourcePlan::Values { .. } => "Values".into(),
                SourcePlan::Singleton => "Singleton".into(),
                SourcePlan::Relational(_) => unreachable!(),
            },
            inputs: vec![],
            detail: format!("{:?}", plan.boundedness),
        }]
    };
    let mut add = |label: &str, detail: String| {
        let id = nodes.len();
        nodes.push(PlanNode {
            id,
            label: label.into(),
            inputs: vec![id - 1],
            detail,
        });
    };
    if let SourcePlan::Table(table) = &plan.source {
        let columns = table
            .schema
            .iter()
            .filter(|f| f.computed.is_some())
            .map(|f| format!("{}: {}", f.name, f.data_type))
            .collect::<Vec<_>>();
        if !columns.is_empty() {
            add("ComputedColumns", columns.join(", "));
        }
    }
    if plan.filter.is_some() {
        add("Filter", format!("{:?}", plan.filter));
    }
    if let Some(w) = &plan.window {
        add(
            "WindowAssign",
            format!("{} size={}ms, {:?}", w.kind.name(), w.size_ms, w.kind),
        );
    }
    if plan.aggregate {
        add(
            if plan.mode == ExecutionMode::Streaming {
                "KeyedAggregate"
            } else {
                "HashAggregate"
            },
            format!("keys={:?}, result={:?}", plan.group_by, plan.changelog),
        );
    }
    add(
        "Project",
        plan.output_schema
            .iter()
            .map(|f| format!("{}: {}", f.name, f.data_type))
            .collect::<Vec<_>>()
            .join(", "),
    );
    if plan.distinct {
        add(
            "Distinct",
            if plan.mode == ExecutionMode::Batch {
                "输入结束后输出唯一结果，可溢写磁盘".into()
            } else {
                "增量去重".into()
            },
        );
    }
    if !plan.order_by.is_empty() {
        add("Sort", format!("{:?}", plan.order_by));
    }
    if let Some(n) = plan.limit {
        add("Limit", n.to_string());
    }
    if let Some(s) = &plan.sink {
        add(
            "Sink",
            format!("{} ({:?})", s.name, s.options.get("connector")),
        );
    }

    nodes
}

fn prune_computed(
    source: &mut SourcePlan,
    schema: &mut Schema,
    window: &mut Option<WindowSpec>,
    query: &Query,
    mode: ExecutionMode,
) -> Result<()> {
    let SourcePlan::Table(table) = source else {
        return Ok(());
    };
    if !table.schema.iter().any(|f| f.computed.is_some())
        || query.projection.iter().any(|p| p.expr == Expr::Wildcard)
        || mode == ExecutionMode::Streaming && table.watermark.is_some()
    {
        return Ok(());
    }
    let expressions = query
        .projection
        .iter()
        .map(|p| &p.expr)
        .chain(query.filter.iter())
        .chain(query.group_by.iter())
        .chain(query.having.iter())
        .collect::<Vec<_>>();
    let mut prebound = false;
    for expr in expressions
        .iter()
        .copied()
        .chain(table.schema.iter().filter_map(|f| f.computed.as_ref()))
    {
        expr.visit(&mut |e| prebound |= matches!(e, Expr::InputRef(_)));
    }
    if prebound {
        return Ok(());
    }
    let mut needed = std::collections::BTreeSet::new();
    for expr in expressions {
        needed.extend(ComputedColumns::referenced(expr, schema)?);
    }
    if let Some(w) = window {
        needed.insert(w.time_index);
    }
    let mut pending = needed.iter().copied().collect::<Vec<_>>();
    while let Some(i) = pending.pop() {
        if let Some(expr) = table.schema.get(i).and_then(|f| f.computed.as_ref()) {
            for dependency in ComputedColumns::referenced(expr, schema)? {
                if needed.insert(dependency) {
                    pending.push(dependency);
                }
            }
        }
    }
    let old_width = table.schema.len();
    let kept = (0..old_width)
        .filter(|&i| table.schema[i].computed.is_none() || needed.contains(&i))
        .collect::<Vec<_>>();
    if let Some(w) = window {
        w.time_index = kept
            .iter()
            .position(|&i| i == w.time_index)
            .expect("required time column");
    }
    table.schema = kept.iter().map(|&i| table.schema[i].clone()).collect();
    *schema = kept
        .iter()
        .map(|&i| schema[i].clone())
        .chain(schema[old_width..].iter().cloned())
        .collect();
    if table.watermark.as_ref().is_some_and(|w| {
        !table
            .schema
            .iter()
            .any(|f| f.name.eq_ignore_ascii_case(&w.column))
    }) {
        table.watermark = None;
    }
    Ok(())
}
fn assignable(actual: &LogicalType, expected: &LogicalType) -> bool {
    actual == expected
        || matches!(
            (actual, expected),
            (LogicalType::Int32, LogicalType::Int64)
                | (
                    LogicalType::Int32 | LogicalType::Int64,
                    LogicalType::Decimal { .. }
                )
                | (LogicalType::Decimal { .. }, LogicalType::Decimal { .. })
                | (LogicalType::Timestamp { .. }, LogicalType::Timestamp { .. })
        )
}
// One planning boundary carries the physical source and its SQL namespace.
type PlannedSource = (
    SourcePlan,
    Schema,
    Option<WindowSpec>,
    Boundedness,
    Option<join_scope::Scope>,
);
fn source_plan(
    from: Option<&Relation>,
    catalog: &impl CatalogRepository,
    config: &SessionConfig,
) -> Result<PlannedSource> {
    Ok(match from {
        None => (
            SourcePlan::Singleton,
            vec![],
            None,
            Boundedness::Bounded,
            None,
        ),
        Some(Relation::With { .. }) => {
            return Err(Error::validation(
                "WITH must be resolved before physical planning",
            ));
        }
        Some(from @ Relation::CteRef { .. })
        | Some(from @ Relation::UnionAll { .. })
        | Some(from @ Relation::Join { .. })
        | Some(from @ Relation::Alias { .. })
        | Some(from @ Relation::Subquery(_)) => {
            let bound = join_scope::input(from, catalog, config)?;
            let input = bound.input;
            let schema = input.schema.clone();
            let boundedness = input.boundedness()?;
            (
                SourcePlan::Relational(Box::new(input)),
                schema,
                None,
                boundedness,
                Some(bound.scope),
            )
        }
        Some(Relation::Table { name, .. }) => {
            let mut table = catalog
                .table(name)
                .ok_or_else(|| Error::validation(format!("table '{name}' does not exist")))?
                .clone();
            table.schema = ComputedColumns::resolve(&table.schema)?.schema;
            let kafka_unbounded = table.options.get("connector").is_some_and(|s| s == "kafka")
                && matches!(
                    KafkaSourceOptions::parse(&table)?.bound,
                    KafkaBound::Unbounded
                );
            let bounded = if kafka_unbounded
                || table.options.contains_key("source.monitor-interval")
                || (table
                    .options
                    .get("connector")
                    .is_some_and(|s| s == "datagen")
                    && !table.options.contains_key("number-of-rows"))
            {
                Boundedness::Unbounded
            } else {
                Boundedness::Bounded
            };
            let schema = table.schema.clone();
            (SourcePlan::Table(table), schema, None, bounded, None)
        }
        Some(Relation::Window {
            input,
            time_column,
            size_ms,
            kind,
            offset_ms,
        }) => {
            let (source, schema, _, b, scope) = source_plan(Some(input), catalog, config)?;
            let index = column_index(time_column, &schema)?;
            if !matches!(schema[index].data_type, LogicalType::Timestamp { .. }) {
                return Err(Error::validation(
                    "window descriptor must reference timestamp",
                ));
            }
            if config.mode == ExecutionMode::Streaming
                && matches!(source, SourcePlan::Relational(_))
                && !source.rowtime_columns()?.contains(&index)
            {
                return Err(Error::validation(
                    "streaming window descriptor must be a forwarded WATERMARK time attribute",
                ));
            }
            if let SourcePlan::Table(t) = &source
                && b == Boundedness::Unbounded
                && t.watermark.is_none()
            {
                return Err(Error::validation(
                    "unbounded event-time window requires WATERMARK",
                ));
            }
            (
                source,
                schema,
                Some(WindowSpec {
                    time_index: index,
                    size_ms: *size_ms,
                    kind: *kind,
                    offset_ms: *offset_ms,
                }),
                b,
                scope,
            )
        }
        Some(Relation::Values { rows, columns, .. }) => {
            if rows.is_empty() {
                return Err(Error::validation("VALUES requires rows"));
            }
            let width = rows[0].len();
            if rows.iter().any(|r| r.len() != width) {
                return Err(Error::validation("VALUES rows have different widths"));
            }
            if !columns.is_empty() && columns.len() != width {
                return Err(Error::validation("VALUES column count mismatch"));
            }
            if rows.iter().flatten().any(Expr::aggregate) {
                return Err(Error::validation("VALUES cannot contain aggregates"));
            }
            let rows = rows
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|expr| bind(expr, &vec![]))
                        .collect::<Result<Vec<_>>>()
                })
                .collect::<Result<Vec<_>>>()?;
            let schema = (0..width)
                .map(|i| {
                    Ok(Field {
                        name: columns
                            .get(i)
                            .cloned()
                            .unwrap_or_else(|| format!("EXPR${i}")),
                        data_type: common_expression_type(rows.iter().map(|row| &row[i]), &vec![])?,
                        nullable: true,
                        computed: None,
                    })
                })
                .collect::<Result<Schema>>()?;
            (
                SourcePlan::Values {
                    schema: schema.clone(),
                    rows,
                },
                schema,
                None,
                Boundedness::Bounded,
                None,
            )
        }
    })
}
pub use lume_core::{Change, RowOp};
#[derive(Clone, Debug, Default)]
pub struct Metrics {
    pub input_rows: u64,
    pub output_rows: u64,
    pub late_rows: u64,
    pub batches: u64,
    pub state_bytes: usize,
    pub state_logical_bytes: u64,
    pub state_disk_bytes: u64,
    pub watermark: Option<i64>,
}
pub trait ExecutionControl: Send + Sync {
    fn cancelled(&self) -> bool;
    fn snapshot_request(&self) -> Option<SnapshotKind> {
        None
    }
    fn snapshot_command(&self) -> Option<SnapshotCommand> {
        self.snapshot_request().map(|kind| SnapshotCommand {
            kind,
            correlation_id: None,
        })
    }
    fn snapshot_completed(&self, _command: &SnapshotCommand) {}
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotCommand {
    pub kind: SnapshotKind,
    pub correlation_id: Option<String>,
}
/// A dispatch intent precedes the first remote side effect. It is separate from
/// acceptance, which can be lost when a deployment response never arrives.
#[derive(Clone, Debug)]
pub struct DeploymentIntent {
    pub endpoint: String,
    pub worker_instance: String,
    pub coordinator_id: String,
    pub attempt_id: String,
}
#[derive(Clone, Debug, Default)]
pub struct JoinProgress {
    pub path: String,
    pub kind: String,
    pub phase: String,
    pub algorithm: String,
    pub left_rows: u64,
    pub right_rows: u64,
    pub output_rows: u64,
    pub partitions: u16,
    pub spill_bytes: u64,
    pub peak_build_bytes: usize,
}
pub trait ExecutionObserver: Send {
    fn checkpoint_maintenance(&mut self, _handle: std::sync::Arc<dyn CheckpointMaintenance>) {}
    fn relational_batch(&mut self, _: &RelBatchView) {}
    fn join_progress(&mut self, _: &JoinProgress) {}
    fn attempt_reset(&mut self) {}
    fn restart(&mut self, _restart: &RestartAttempt) {}
    fn deployment_requested(&mut self, _intent: &DeploymentIntent) -> Result<()> {
        Ok(())
    }

    fn batch_stage(&mut self, _stage: &BatchStageProgress) {}
    fn batch_fanout(&mut self, _: &BatchFanoutView) {}
    fn hash_shuffle_progress(&mut self, _: &HashShuffleProgress) {}
    fn shuffle_progress(&mut self, _progress: &ShuffleProgress) {}
    fn sort_progress(&mut self, _progress: &SortProgress) {}
    fn snapshot_started(&mut self, _command: &SnapshotCommand) {}
    fn task_deployed(&mut self, _placement: &TaskPlacement) {}
    fn exchange_metrics(&mut self, _metrics: &ExchangeMetrics) {}
    /// An external deployment has started executing the accepted attempt.
    fn started(&mut self) {}
    fn deployment(&mut self, _placement: &TaskPlacement) {
        self.started();
    }
    fn changes(&mut self, changes: &[Change]);
    fn metrics(&mut self, metrics: &Metrics);
    fn checkpoint_reported(&mut self, point: &CheckpointInfo) -> Result<()> {
        self.checkpoint(point);
        Ok(())
    }
    fn checkpoint(&mut self, _checkpoint: &CheckpointInfo) {}
    fn checkpoint_cleanup(&mut self, _cleanup: &CheckpointCleanup) {}
    fn snapshot_progress(&mut self, attempt: &SnapshotAttempt) -> Result<()> {
        self.snapshot_attempt(attempt);
        Ok(())
    }
    fn snapshot_attempt(&mut self, _attempt: &SnapshotAttempt) {}
    fn checkpoint_decided(&mut self, _checkpoint: &CheckpointInfo) -> Result<()> {
        Ok(())
    }
    fn checkpoint_committed(&mut self, _checkpoint: &CheckpointInfo) -> Result<()> {
        Ok(())
    }
    fn checkpoint_external_ready(&mut self, _checkpoint: &CheckpointInfo) -> Result<()> {
        Ok(())
    }
    /// Recovery readiness: decided output is reconciled and state/source are
    /// installed, before new input is consumed. A restored job may then keep
    /// running; this event completes Restore, not the SQL job itself.
    fn recovery_ready(&mut self, rows: &[Vec<Value>], metrics: &Metrics) -> Result<()> {
        self.restored(rows, metrics);
        Ok(())
    }
    fn restored(&mut self, _rows: &[Vec<Value>], _metrics: &Metrics) {}
}
pub struct NoopObserver;
impl ExecutionObserver for NoopObserver {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
}
#[derive(Clone, Debug)]
pub struct ExecutionResult {
    pub stopped: bool,
    pub schema: Schema,
    pub rows: Vec<Vec<Value>>,
    pub metrics: Metrics,
    pub output_files: Vec<String>,
    pub preview_truncated: bool,
}
/// Durable admission/history use the same application lifecycle as new jobs.
/// Transport DTOs and storage encodings remain in adapters.
#[derive(Clone, Debug)]
pub struct BatchRecoveryStatus {
    pub location: String,
    pub revision: u64,
    pub phase: String,
    pub generation: u32,
    pub retries: u16,
    pub retry_limit: u16,
    pub coordinator_recoveries: u32,
    pub cancellation_requested: bool,
}
#[derive(Clone, Debug)]
pub struct DurableRecoveryStatus {
    pub revision: u64,
    pub phase: String,
    pub coordinator_recoveries: u32,
    pub attempts_used: usize,
    pub attempt_limit: u16,
    pub cancellation_requested: bool,
    pub stop_requested: bool,
    pub last_decision: Option<String>,
}
#[derive(Clone, Debug)]
pub struct RecoveredExecution {
    pub plan: PhysicalPlan,
    pub config: SessionConfig,
    pub context: ExecutionContext,
    pub created_at: u64,
    pub finished_at: Option<u64>,
    pub outcome: Option<Result<ExecutionResult>>,
    pub checkpoints: Vec<CheckpointInfo>,
    pub restart_policy: RestartPolicy,
    pub restarts: Vec<RestartAttempt>,
    pub placements: Vec<TaskPlacement>,
}
pub trait ExecutionRuntime: Send + Sync {
    fn checkpoint_lineage(&self, _location: &str, _allowed_roots: &[String]) -> Result<String> {
        Err(Error::unsupported("checkpoint maintenance is unavailable"))
    }
    fn dispose_savepoint(&self, _location: &str, _key: &str) -> Result<SavepointDisposal> {
        Err(Error::unsupported(
            "checkpoint disposal is not available in this runtime",
        ))
    }
    fn disposed_savepoints(&self, _context: &ExecutionContext) -> Result<Vec<String>> {
        Ok(vec![])
    }

    /// Read-only deployment planning. Never admit tasks or inspect input data.
    fn explain_execution(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
    ) -> Result<ExecutionExplanation> {
        self.validate_execution(plan, config)?;
        let explanation = ExecutionExplanation::single(plan, config, self.execution_layout());
        explanation.validate()?;
        Ok(explanation)
    }
    fn relational_batch(&self, _: &ExecutionContext) -> Option<RelBatchView> {
        None
    }
    fn batch_fanout(&self, _: &ExecutionContext) -> Option<BatchFanoutView> {
        None
    }
    fn sql_journal(&self) -> Option<std::sync::Arc<dyn SqlJournal>> {
        None
    }
    fn control_journal(&self) -> Option<std::sync::Arc<dyn ControlJournal>> {
        None
    }
    fn admit_controlled_execution(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        created: u64,
        policy: RestartPolicy,
        _control: &ControlAdmission,
    ) -> Result<()> {
        if self.control_journal().is_some() {
            return Err(Error::unsupported(
                "runtime must atomically admit restored execution and control",
            ));
        }
        self.admit_execution(p, c, x, created, policy)
    }

    fn durable_jobs(&self) -> bool {
        false
    }
    fn durable_recovery(&self, _context: &ExecutionContext) -> Option<DurableRecoveryStatus> {
        None
    }

    fn batch_recovery(&self, _context: &ExecutionContext) -> Option<BatchRecoveryStatus> {
        None
    }

    fn admit_execution(
        &self,
        _plan: &PhysicalPlan,
        _config: &SessionConfig,
        _context: &ExecutionContext,
        _created_at: u64,
        _policy: RestartPolicy,
    ) -> Result<()> {
        Ok(())
    }
    fn restart_scheduled(
        &self,
        _context: &ExecutionContext,
        _restart: &RestartAttempt,
    ) -> Result<()> {
        Ok(())
    }
    fn snapshot_requested(
        &self,
        _context: &ExecutionContext,
        _command: &SnapshotCommand,
    ) -> Result<()> {
        Ok(())
    }
    fn recover_executions(&self) -> Result<Vec<RecoveredExecution>> {
        Ok(vec![])
    }
    fn cancel_execution(&self, _context: &ExecutionContext) -> Result<()> {
        Ok(())
    }
    fn finish_execution(
        &self,
        _context: &ExecutionContext,
        _outcome: &Result<ExecutionResult>,
    ) -> Result<()> {
        Ok(())
    }

    fn supports_restore(&self) -> bool {
        self.supports_snapshots()
    }
    fn supports_automatic_restart(&self) -> bool {
        false
    }
    /// Resolve the latest durable decision after the previous writer has retired.
    /// This must inspect durable storage, rather than only delivered events.
    fn restart_checkpoint(
        &self,
        _context: &ExecutionContext,
        _control: &dyn ExecutionControl,
    ) -> Result<String> {
        Err(Error::unsupported("automatic restart is not supported"))
    }
    /// None denotes a certified pre-input genesis; adapters without that
    /// guarantee retain the existing requirement for a durable checkpoint.
    fn restart_position(
        &self,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
    ) -> Result<Option<String>> {
        self.restart_checkpoint(context, control).map(Some)
    }
    fn checkpoint_scope(&self) -> &'static str {
        "local_single_task"
    }
    fn correlates_snapshots(&self) -> bool {
        false
    }
    /// Retiring an attempt also invalidates any deployment still in transit.
    fn fences_admission(&self) -> bool {
        false
    }
    fn supports_snapshots(&self) -> bool {
        true
    }
    /// Queue Stop while deployment is in progress, then commit a cut before
    /// releasing initial Source readiness. Other snapshot controls still wait
    /// for a running job.
    fn supports_pre_input_stop(&self) -> bool {
        false
    }
    fn state_key_groups(&self) -> Option<u16> {
        None
    }
    fn execution_layout(&self) -> &'static str {
        "single_task"
    }
    fn validate_execution(&self, _plan: &PhysicalPlan, _config: &SessionConfig) -> Result<()> {
        Ok(())
    }
    /// In-process adapters enter Running immediately; external adapters report
    /// actual deployment through ExecutionObserver::started.
    fn reports_deployment(&self) -> bool {
        false
    }
    fn workers(&self) -> Vec<WorkerView> {
        vec![]
    }
    fn execute(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult>;
    fn execute_with_context(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        let _ = context;
        self.execute(plan, config, control, observer)
    }
    fn recovery_descriptor(&self, _location: &str) -> Result<RecoveryDescriptor> {
        Err(Error::unsupported("this runtime does not support recovery"))
    }
}

/// Cached resource view. A query does not perform network I/O or schedule work.
#[derive(Clone, Debug)]
pub struct WorkerView {
    pub id: String,
    pub endpoint: Option<String>,
    pub instance_id: Option<String>,
    pub process_id: Option<u32>,
    pub state: String,
    pub slots: Option<usize>,
    pub active_tasks: Option<usize>,
    pub memory_bytes: Option<u64>,
    pub reserved_bytes: Option<u64>,
    pub observed_at: Option<u64>,
}
#[derive(Clone, Debug)]
pub struct TaskPlacement {
    pub task_id: Option<usize>,
    pub role: TaskRole,
    pub worker_id: String,
    pub attempt_id: String,
    pub process_id: u32,
}
#[derive(Clone, Copy, Debug, Default)]
pub struct RestartPolicy {
    /// Restarts after the initial execution; zero disables automatic restart.
    pub attempts: u16,
    pub delay_ms: u64,
}
pub trait RestartTimer: Send + Sync {
    /// Return false when cancelled; must remain responsive during the delay.
    fn wait(&self, milliseconds: u64, control: &dyn ExecutionControl) -> bool;
}
#[derive(Clone, Debug)]
pub struct RestartAttempt {
    pub number: u16,
    pub phase: &'static str,
    pub scheduled_at: u64,
    pub started_at: Option<u64>,
    pub ready_at: Option<u64>,
    pub restore_from: Option<String>,
    pub failure: Error,
    pub previous_placements: Vec<TaskPlacement>,
}
#[derive(Clone, Debug)]
pub struct ExchangeMetrics {
    pub edge_id: String,
    pub pending_bytes: u64,
    pub capacity_bytes: u64,
    pub granted_bytes: u64,
    pub produced_frames: u64,
    pub acknowledged_frames: u64,
    pub backpressure_ms: u64,
}
/// Runtime diagnostics, separate from frozen checkpoint metrics.
#[derive(Clone, Debug, Default)]
pub struct SortProgress {
    pub phase: String,
    pub input_rows: u64,
    pub output_rows: u64,
    pub buffer_budget_bytes: u64,
    pub peak_buffer_bytes: u64,
    pub spill_bytes: u64,
    pub spill_runs: u64,
    pub merge_passes: u64,
    pub active_spill_bytes: u64,
}
#[derive(Clone, Debug)]
pub struct PartitionTaskView {
    pub partition: u16,
    pub phase: String,
    pub attempt: Option<String>,
    pub worker_id: Option<String>,
    pub process_id: Option<u32>,
    pub input_rows: u64,
    pub bytes: u64,
    pub error: Option<Error>,
}
#[derive(Clone, Debug)]
pub struct RelStageView {
    pub id: StageId,
    pub partition: Option<u16>,
    pub label: String,
    pub phase: String,
    pub attempt: Option<String>,
    pub worker_id: Option<String>,
    pub process_id: Option<u32>,
    pub rows: u64,
    pub bytes: u64,
}
#[derive(Clone, Debug)]
pub struct RelBatchView {
    pub graph: BatchDag,
    pub stages: Vec<RelStageView>,
}
#[derive(Clone, Debug)]
pub struct BatchFanoutView {
    pub graph: BatchDag,
    pub parallelism: u16,
    pub partitions: u16,
    pub mode: String,
    pub tasks: Vec<PartitionTaskView>,
}
#[derive(Clone, Debug, Default)]
pub struct PartitionProgress {
    pub partition: u16,
    pub rows: u64,
    pub bytes: u64,
    pub frames: u64,
}
#[derive(Clone, Debug)]
pub struct HashShuffleProgress {
    pub phase: String,
    pub routing: HashPartitioning,
    pub partitions: Vec<PartitionProgress>,
}
#[derive(Clone, Debug, Default)]
pub struct ShuffleProgress {
    pub phase: String,
    pub rows: u64,
    pub frames: u64,
    pub bytes: u64,
}
#[derive(Clone, Debug)]
pub struct BatchStageProgress {
    pub stage: u8,
    pub generation: u32,
    pub phase: String,
    pub attempt: Option<String>,
    pub partition: Option<String>,
    pub rows: u64,
    pub bytes: u64,
    pub error: Option<Error>,
}

#[derive(Clone, Default)]
pub struct Session {
    pub catalog: Catalog,
    pub config: SessionConfig,
}
pub enum Prepared {
    Plan(PhysicalPlan),
    Explain(PhysicalPlan),
    Data {
        schema: Schema,
        rows: Vec<Vec<Value>>,
    },
    Acknowledged(String),
}
impl Session {
    pub fn prepare(&mut self, statement: Statement) -> Result<Prepared> {
        Ok(match statement {
            Statement::Set { key, value } => {
                self.config.set(&key, &value)?;
                Prepared::Acknowledged(format!("SET {key}"))
            }
            Statement::Reset(None) => {
                self.config = SessionConfig::default();
                Prepared::Acknowledged("RESET".into())
            }
            Statement::Reset(Some(key)) => {
                let default = SessionConfig::default();
                let v = match key.as_str() {
                    "execution.runtime-mode" => "streaming".into(),
                    "table.local-time-zone" => default.timezone,
                    "parallelism.default" => "1".into(),
                    "lume.memory.limit" => default.memory_limit_bytes.to_string(),
                    "execution.checkpointing.interval" => {
                        self.config.checkpoint_interval_ms = None;
                        return Ok(Prepared::Acknowledged(format!("RESET {key}")));
                    }
                    _ => return Err(Error::unsupported(format!("configuration {key}"))),
                };
                self.config.set(&key, &v)?;
                Prepared::Acknowledged(format!("RESET {key}"))
            }
            Statement::CreateTable {
                mut table,
                if_not_exists,
                ..
            } => {
                table.schema = ComputedColumns::resolve(&table.schema)?.schema;
                validate_table(&table)?;
                let name = table.name.clone();
                self.catalog.create(table, if_not_exists)?;
                Prepared::Acknowledged(format!("CREATE TABLE {name}"))
            }
            Statement::DropTable { name, if_exists } => {
                self.catalog.drop_table(&name, if_exists)?;
                Prepared::Acknowledged(format!("DROP TABLE {name}"))
            }
            Statement::Query(query) => {
                let mut plan = compile(&query, None, &self.catalog, &self.config)?;
                // Result labels are a client boundary. Keep duplicate names in
                // private scopes so ambiguous derived references still fail.
                cte::unique_result_names(&mut plan);
                Prepared::Plan(plan)
            }
            Statement::Insert {
                table,
                columns,
                query,
                overwrite,
            } => {
                if overwrite {
                    return Err(Error::unsupported(
                        "INSERT OVERWRITE is not implemented yet",
                    ));
                }
                if !columns.is_empty() {
                    return Err(Error::unsupported(
                        "INSERT target column lists are not implemented yet",
                    ));
                }
                let sink = self.catalog.table(&table).ok_or_else(|| {
                    Error::validation(format!("sink table '{table}' does not exist"))
                })?;
                Prepared::Plan(compile(&query, Some(sink), &self.catalog, &self.config)?)
            }
            Statement::Explain(statement) => {
                let clone = self.clone();
                let mut session = clone;
                match session.prepare(*statement)? {
                    Prepared::Plan(plan) => Prepared::Explain(plan),
                    _ => return Err(Error::validation("EXPLAIN requires a query or INSERT")),
                }
            }
            Statement::Show(kind) => {
                let rows = match kind.as_str() {
                    "TABLES" => self
                        .catalog
                        .tables()
                        .iter()
                        .map(|t| vec![Value::String(t.name.clone())])
                        .collect(),
                    "SET" => vec![
                        vec![Value::String(format!(
                            "execution.runtime-mode={:?}",
                            self.config.mode
                        ))],
                        vec![Value::String(format!(
                            "table.local-time-zone={}",
                            self.config.timezone
                        ))],
                    ],
                    _ => return Err(Error::unsupported(format!("SHOW {kind}"))),
                };
                Prepared::Data {
                    schema: vec![Field {
                        name: if kind == "TABLES" {
                            "table name"
                        } else {
                            "configuration"
                        }
                        .into(),
                        data_type: LogicalType::Utf8,
                        nullable: false,
                        computed: None,
                    }],
                    rows,
                }
            }
            Statement::Describe(name) => {
                let table = self
                    .catalog
                    .table(&name)
                    .ok_or_else(|| Error::validation(format!("table '{name}' does not exist")))?;
                Prepared::Data {
                    schema: ["name", "type", "nullable"]
                        .into_iter()
                        .map(|name| Field {
                            name: name.into(),
                            data_type: LogicalType::Utf8,
                            nullable: false,
                            computed: None,
                        })
                        .collect(),
                    rows: table
                        .schema
                        .iter()
                        .map(|f| {
                            vec![
                                Value::String(f.name.clone()),
                                Value::String(f.data_type.to_string()),
                                Value::String(f.nullable.to_string()),
                            ]
                        })
                        .collect(),
                }
            }
            Statement::StatementSet(_) => {
                return Err(Error::unsupported(
                    "Statement Set parsing is supported; multi-sink execution is not implemented yet",
                ));
            }
            Statement::Unsupported(feature) => return Err(Error::unsupported(feature)),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotKind {
    Checkpoint,
    Savepoint,
    Stop,
    Final,
}
#[derive(Clone, Debug)]
pub struct SourcePartitionOffset {
    pub source: String,
    pub partition: i32,
    pub next_offset: i64,
    pub stop_offset: Option<i64>,
}
#[derive(Clone, Debug)]
pub struct CheckpointInfo {
    pub id: u64,
    pub location: String,
    pub kind: SnapshotKind,
    pub source_offset: u64,
    pub source_partitions: Vec<SourcePartitionOffset>,
    pub bytes: u64,
    pub metadata_bytes: u64,
    pub state_bytes: u64,
    pub sink_bytes: u64,
    pub created_at: u64,
    pub is_latest: bool,
}
#[derive(Clone, Debug, Default)]
pub struct ExecutionContext {
    pub job_id: String,
    pub checkpoint_root: Option<String>,
    pub restore_from: Option<String>,
    pub sql: String,
    pub retention: CheckpointRetention,
}
/// Deployment policy; restoring a snapshot uses the current deployment's limit.
#[derive(Clone, Copy, Debug)]
pub struct CheckpointRetention {
    pub periodic: std::num::NonZeroUsize,
}
impl Default for CheckpointRetention {
    fn default() -> Self {
        Self {
            periodic: std::num::NonZeroUsize::new(3).unwrap(),
        }
    }
}
#[derive(Clone, Debug, Default)]
pub struct CheckpointCleanup {
    pub removed_locations: Vec<String>,
    /// Unlinked logical bytes, not a claim about filesystem blocks reclaimed.
    pub unlinked_bytes: u64,
    pub unlinked_files: u64,
    pub error: Option<Error>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotAttemptPhase {
    Preparing,
    CommitDecided,
    Completed,
    Failed,
    RecoveryRequired,
}
#[derive(Clone, Debug)]
pub struct SnapshotAttempt {
    pub id: u64,
    pub kind: SnapshotKind,
    pub phase: SnapshotAttemptPhase,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub location: Option<String>,
    pub error: Option<Error>,
}
#[derive(Clone, Debug)]
pub struct RecoveryDescriptor {
    pub plan: PhysicalPlan,
    pub config: SessionConfig,
    pub sql: String,
}

pub fn validate_cumulate_time(
    mode: ExecutionMode,
    source: &SourcePlan,
    window: Option<&WindowSpec>,
) -> Result<()> {
    let Some(window) = window.filter(|w| matches!(w.kind, WindowKind::Cumulate { .. })) else {
        return Ok(());
    };
    let schema = source.schema();
    let field = schema
        .get(window.time_index)
        .ok_or_else(|| Error::validation("invalid CUMULATE descriptor"))?;
    if !matches!(
        field.data_type,
        LogicalType::Timestamp {
            precision: 0..=3,
            local_timezone: false
        }
    ) {
        return Err(Error::unsupported(
            "CUMULATE currently requires millisecond TIMESTAMP without local time zone",
        ));
    }
    if mode == ExecutionMode::Streaming && !source.rowtime_columns()?.contains(&window.time_index) {
        return Err(Error::validation(
            "streaming CUMULATE descriptor must be a WATERMARK time attribute",
        ));
    }
    Ok(())
}

/// Validate the scalar namespace surrounding aggregate calls at adapter boundaries.
pub fn validate_grouped_expression(expr: &Expr, groups: &[Expr]) -> Result<()> {
    expression::check_grouped(expr, groups, false)
}
