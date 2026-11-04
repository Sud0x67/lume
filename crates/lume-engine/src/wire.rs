//! Frozen checkpoint wire format v1. Changes require an explicit migration; do not
//! serialize domain structs directly or silently regenerate an existing version.
pub mod v1 {
    use serde::{Deserialize, Serialize};
    use std::collections::BTreeMap;
    pub type Schema = Vec<Field>;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub enum LogicalType {
        Boolean,
        Int32,
        Int64,
        Float64,
        Decimal { precision: u8, scale: i8 },
        Utf8,
        Timestamp { precision: u8, local_timezone: bool },
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub enum Value {
        Null,
        Boolean(bool),
        Int(i64),
        Float(u64),
        Decimal(i128, i8),
        String(String),
        Timestamp(i64),
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub enum BinaryOp {
        Add,
        Subtract,
        Multiply,
        Divide,
        Modulo,
        Eq,
        NotEq,
        Lt,
        LtEq,
        Gt,
        GtEq,
        And,
        Or,
        Concat,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub enum UnaryOp {
        Not,
        Negate,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub enum Expr {
        Column(String),
        InputRef(usize),
        Literal(Value),
        Wildcard,
        Binary {
            left: Box<Expr>,
            op: BinaryOp,
            right: Box<Expr>,
        },
        Unary {
            op: UnaryOp,
            expr: Box<Expr>,
        },
        Call {
            name: String,
            args: Vec<Expr>,
            distinct: bool,
        },
        Cast {
            expr: Box<Expr>,
            data_type: LogicalType,
        },
        IsNull {
            expr: Box<Expr>,
            negated: bool,
        },
        Between {
            expr: Box<Expr>,
            low: Box<Expr>,
            high: Box<Expr>,
            negated: bool,
        },
        InList {
            expr: Box<Expr>,
            list: Vec<Expr>,
            negated: bool,
        },
        Case {
            branches: Vec<(Expr, Expr)>,
            otherwise: Box<Expr>,
        },
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Field {
        pub name: String,
        pub data_type: LogicalType,
        pub nullable: bool,
        pub computed: Option<Expr>,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Watermark {
        pub column: String,
        pub delay_ms: i64,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Table {
        pub name: String,
        pub schema: Schema,
        pub options: BTreeMap<String, String>,
        pub watermark: Option<Watermark>,
        pub primary_key: Vec<String>,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct NamedExpr {
        pub expr: Expr,
        pub alias: Option<String>,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub enum SourcePlan {
        Table(Table),
        Values {
            schema: Schema,
            rows: Vec<Vec<Expr>>,
        },
        Singleton,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct WindowSpec {
        pub time_index: usize,
        pub size_ms: i64,
        pub slide_ms: Option<i64>,
        pub offset_ms: i64,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct OrderExpr {
        pub expr: Expr,
        pub ascending: bool,
        pub nulls_first: Option<bool>,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct PlanNode {
        pub id: usize,
        pub label: String,
        pub inputs: Vec<usize>,
        pub detail: String,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct PhysicalPlan {
        pub mode: ExecutionMode,
        pub source: SourcePlan,
        pub input_schema: Schema,
        pub window: Option<WindowSpec>,
        pub projection: Vec<NamedExpr>,
        pub filter: Option<Expr>,
        pub group_by: Vec<Expr>,
        pub having: Option<Expr>,
        pub order_by: Vec<OrderExpr>,
        pub limit: Option<usize>,
        pub distinct: bool,
        pub output_schema: Schema,
        pub sink: Option<Table>,
        pub nodes: Vec<PlanNode>,
        pub boundedness: Boundedness,
        pub changelog: ChangelogMode,
        pub aggregate: bool,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub enum ExecutionMode {
        Streaming,
        Batch,
        Auto,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub enum Boundedness {
        Bounded,
        Unbounded,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub enum ChangelogMode {
        Append,
        Upsert(Vec<usize>),
        Retract,
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct SessionConfig {
        pub mode: ExecutionMode,
        pub timezone: String,
        pub checkpoint_interval_ms: Option<u64>,
        pub parallelism: usize,
        pub memory_limit_bytes: usize,
    }
}
impl From<&lume_core::LogicalType> for v1::LogicalType {
    fn from(value: &lume_core::LogicalType) -> Self {
        match value {
            lume_core::LogicalType::Boolean => Self::Boolean,
            lume_core::LogicalType::Int32 => Self::Int32,
            lume_core::LogicalType::Int64 => Self::Int64,
            lume_core::LogicalType::Float64 => Self::Float64,
            lume_core::LogicalType::Decimal { precision, scale } => Self::Decimal {
                precision: *(precision),
                scale: *(scale),
            },
            lume_core::LogicalType::Utf8 => Self::Utf8,
            lume_core::LogicalType::Timestamp {
                precision,
                local_timezone,
            } => Self::Timestamp {
                precision: *(precision),
                local_timezone: *(local_timezone),
            },
        }
    }
}

impl From<v1::LogicalType> for lume_core::LogicalType {
    fn from(value: v1::LogicalType) -> Self {
        match value {
            v1::LogicalType::Boolean => Self::Boolean,
            v1::LogicalType::Int32 => Self::Int32,
            v1::LogicalType::Int64 => Self::Int64,
            v1::LogicalType::Float64 => Self::Float64,
            v1::LogicalType::Decimal { precision, scale } => Self::Decimal {
                precision: (precision),
                scale: (scale),
            },
            v1::LogicalType::Utf8 => Self::Utf8,
            v1::LogicalType::Timestamp {
                precision,
                local_timezone,
            } => Self::Timestamp {
                precision: (precision),
                local_timezone: (local_timezone),
            },
        }
    }
}

impl From<&lume_core::Value> for v1::Value {
    fn from(value: &lume_core::Value) -> Self {
        match value {
            lume_core::Value::Null => Self::Null,
            lume_core::Value::Boolean(f0) => Self::Boolean(*(f0)),
            lume_core::Value::Int(f0) => Self::Int(*(f0)),
            lume_core::Value::Float(f0) => Self::Float(f0.to_bits()),
            lume_core::Value::Decimal(f0, f1) => Self::Decimal(*(f0), *(f1)),
            lume_core::Value::String(f0) => Self::String((f0).clone()),
            lume_core::Value::Timestamp(f0) => Self::Timestamp(*(f0)),
        }
    }
}

impl From<v1::Value> for lume_core::Value {
    fn from(value: v1::Value) -> Self {
        match value {
            v1::Value::Null => Self::Null,
            v1::Value::Boolean(f0) => Self::Boolean(f0),
            v1::Value::Int(f0) => Self::Int(f0),
            v1::Value::Float(f0) => Self::Float(f64::from_bits(f0)),
            v1::Value::Decimal(f0, f1) => Self::Decimal(f0, f1),
            v1::Value::String(f0) => Self::String(f0),
            v1::Value::Timestamp(f0) => Self::Timestamp(f0),
        }
    }
}

impl From<&lume_core::BinaryOp> for v1::BinaryOp {
    fn from(value: &lume_core::BinaryOp) -> Self {
        match value {
            lume_core::BinaryOp::Add => Self::Add,
            lume_core::BinaryOp::Subtract => Self::Subtract,
            lume_core::BinaryOp::Multiply => Self::Multiply,
            lume_core::BinaryOp::Divide => Self::Divide,
            lume_core::BinaryOp::Modulo => Self::Modulo,
            lume_core::BinaryOp::Eq => Self::Eq,
            lume_core::BinaryOp::NotEq => Self::NotEq,
            lume_core::BinaryOp::Lt => Self::Lt,
            lume_core::BinaryOp::LtEq => Self::LtEq,
            lume_core::BinaryOp::Gt => Self::Gt,
            lume_core::BinaryOp::GtEq => Self::GtEq,
            lume_core::BinaryOp::And => Self::And,
            lume_core::BinaryOp::Or => Self::Or,
            lume_core::BinaryOp::Concat => Self::Concat,
        }
    }
}

impl From<v1::BinaryOp> for lume_core::BinaryOp {
    fn from(value: v1::BinaryOp) -> Self {
        match value {
            v1::BinaryOp::Add => Self::Add,
            v1::BinaryOp::Subtract => Self::Subtract,
            v1::BinaryOp::Multiply => Self::Multiply,
            v1::BinaryOp::Divide => Self::Divide,
            v1::BinaryOp::Modulo => Self::Modulo,
            v1::BinaryOp::Eq => Self::Eq,
            v1::BinaryOp::NotEq => Self::NotEq,
            v1::BinaryOp::Lt => Self::Lt,
            v1::BinaryOp::LtEq => Self::LtEq,
            v1::BinaryOp::Gt => Self::Gt,
            v1::BinaryOp::GtEq => Self::GtEq,
            v1::BinaryOp::And => Self::And,
            v1::BinaryOp::Or => Self::Or,
            v1::BinaryOp::Concat => Self::Concat,
        }
    }
}

impl From<&lume_core::UnaryOp> for v1::UnaryOp {
    fn from(value: &lume_core::UnaryOp) -> Self {
        match value {
            lume_core::UnaryOp::Not => Self::Not,
            lume_core::UnaryOp::Negate => Self::Negate,
        }
    }
}

impl From<v1::UnaryOp> for lume_core::UnaryOp {
    fn from(value: v1::UnaryOp) -> Self {
        match value {
            v1::UnaryOp::Not => Self::Not,
            v1::UnaryOp::Negate => Self::Negate,
        }
    }
}

impl From<&lume_core::Expr> for v1::Expr {
    fn from(value: &lume_core::Expr) -> Self {
        match value {
            lume_core::Expr::Column(f0) => Self::Column((f0).clone()),
            lume_core::Expr::InputRef(f0) => Self::InputRef(*(f0)),
            lume_core::Expr::Literal(f0) => Self::Literal(v1::Value::from(f0)),
            lume_core::Expr::Wildcard => Self::Wildcard,
            lume_core::Expr::Binary { left, op, right } => Self::Binary {
                left: Box::new(v1::Expr::from((left).as_ref())),
                op: v1::BinaryOp::from(op),
                right: Box::new(v1::Expr::from((right).as_ref())),
            },
            lume_core::Expr::Unary { op, expr } => Self::Unary {
                op: v1::UnaryOp::from(op),
                expr: Box::new(v1::Expr::from((expr).as_ref())),
            },
            lume_core::Expr::Call {
                name,
                args,
                distinct,
            } => Self::Call {
                name: (name).clone(),
                args: (args).iter().map(v1::Expr::from).collect(),
                distinct: *(distinct),
            },
            lume_core::Expr::Cast { expr, data_type } => Self::Cast {
                expr: Box::new(v1::Expr::from((expr).as_ref())),
                data_type: v1::LogicalType::from(data_type),
            },
            lume_core::Expr::IsNull { expr, negated } => Self::IsNull {
                expr: Box::new(v1::Expr::from((expr).as_ref())),
                negated: *(negated),
            },
            lume_core::Expr::Between {
                expr,
                low,
                high,
                negated,
            } => Self::Between {
                expr: Box::new(v1::Expr::from((expr).as_ref())),
                low: Box::new(v1::Expr::from((low).as_ref())),
                high: Box::new(v1::Expr::from((high).as_ref())),
                negated: *(negated),
            },
            lume_core::Expr::InList {
                expr,
                list,
                negated,
            } => Self::InList {
                expr: Box::new(v1::Expr::from((expr).as_ref())),
                list: (list).iter().map(v1::Expr::from).collect(),
                negated: *(negated),
            },
            lume_core::Expr::Case {
                branches,
                otherwise,
            } => Self::Case {
                branches: (branches)
                    .iter()
                    .map(|item| (v1::Expr::from(&(item).0), v1::Expr::from(&(item).1)))
                    .collect(),
                otherwise: Box::new(v1::Expr::from((otherwise).as_ref())),
            },
        }
    }
}

impl From<v1::Expr> for lume_core::Expr {
    fn from(value: v1::Expr) -> Self {
        match value {
            v1::Expr::Column(f0) => Self::Column(f0),
            v1::Expr::InputRef(f0) => Self::InputRef(f0),
            v1::Expr::Literal(f0) => Self::Literal(lume_core::Value::from(f0)),
            v1::Expr::Wildcard => Self::Wildcard,
            v1::Expr::Binary { left, op, right } => Self::Binary {
                left: Box::new(lume_core::Expr::from(*(left))),
                op: lume_core::BinaryOp::from(op),
                right: Box::new(lume_core::Expr::from(*(right))),
            },
            v1::Expr::Unary { op, expr } => Self::Unary {
                op: lume_core::UnaryOp::from(op),
                expr: Box::new(lume_core::Expr::from(*(expr))),
            },
            v1::Expr::Call {
                name,
                args,
                distinct,
            } => Self::Call {
                name: (name),
                args: (args).into_iter().map(lume_core::Expr::from).collect(),
                distinct: (distinct),
            },
            v1::Expr::Cast { expr, data_type } => Self::Cast {
                expr: Box::new(lume_core::Expr::from(*(expr))),
                data_type: lume_core::LogicalType::from(data_type),
            },
            v1::Expr::IsNull { expr, negated } => Self::IsNull {
                expr: Box::new(lume_core::Expr::from(*(expr))),
                negated: (negated),
            },
            v1::Expr::Between {
                expr,
                low,
                high,
                negated,
            } => Self::Between {
                expr: Box::new(lume_core::Expr::from(*(expr))),
                low: Box::new(lume_core::Expr::from(*(low))),
                high: Box::new(lume_core::Expr::from(*(high))),
                negated: (negated),
            },
            v1::Expr::InList {
                expr,
                list,
                negated,
            } => Self::InList {
                expr: Box::new(lume_core::Expr::from(*(expr))),
                list: (list).into_iter().map(lume_core::Expr::from).collect(),
                negated: (negated),
            },
            v1::Expr::Case {
                branches,
                otherwise,
            } => Self::Case {
                branches: (branches)
                    .into_iter()
                    .map(|item| {
                        (
                            lume_core::Expr::from((item).0),
                            lume_core::Expr::from((item).1),
                        )
                    })
                    .collect(),
                otherwise: Box::new(lume_core::Expr::from(*(otherwise))),
            },
        }
    }
}

impl From<&lume_core::Field> for v1::Field {
    fn from(value: &lume_core::Field) -> Self {
        Self {
            name: value.name.clone(),
            data_type: v1::LogicalType::from(&value.data_type),
            nullable: value.nullable,
            computed: value.computed.as_ref().map(v1::Expr::from),
        }
    }
}

impl From<v1::Field> for lume_core::Field {
    fn from(value: v1::Field) -> Self {
        Self {
            name: (value.name),
            data_type: lume_core::LogicalType::from(value.data_type),
            nullable: (value.nullable),
            computed: (value.computed).map(lume_core::Expr::from),
        }
    }
}

impl From<&lume_core::Watermark> for v1::Watermark {
    fn from(value: &lume_core::Watermark) -> Self {
        Self {
            column: value.column.clone(),
            delay_ms: value.delay_ms,
        }
    }
}

impl From<v1::Watermark> for lume_core::Watermark {
    fn from(value: v1::Watermark) -> Self {
        Self {
            column: (value.column),
            delay_ms: (value.delay_ms),
        }
    }
}

impl From<&lume_core::Table> for v1::Table {
    fn from(value: &lume_core::Table) -> Self {
        Self {
            name: value.name.clone(),
            schema: value.schema.iter().map(v1::Field::from).collect(),
            options: value.options.clone(),
            watermark: value.watermark.as_ref().map(v1::Watermark::from),
            primary_key: value.primary_key.to_vec(),
        }
    }
}

impl From<v1::Table> for lume_core::Table {
    fn from(value: v1::Table) -> Self {
        Self {
            name: (value.name),
            schema: (value.schema)
                .into_iter()
                .map(lume_core::Field::from)
                .collect(),
            options: (value.options),
            watermark: (value.watermark).map(lume_core::Watermark::from),
            primary_key: (value.primary_key).into_iter().collect(),
        }
    }
}

impl From<&lume_core::NamedExpr> for v1::NamedExpr {
    fn from(value: &lume_core::NamedExpr) -> Self {
        Self {
            expr: v1::Expr::from(&value.expr),
            alias: value.alias.clone(),
        }
    }
}

impl From<v1::NamedExpr> for lume_core::NamedExpr {
    fn from(value: v1::NamedExpr) -> Self {
        Self {
            expr: lume_core::Expr::from(value.expr),
            alias: (value.alias),
        }
    }
}

impl TryFrom<&lume_core::SourcePlan> for v1::SourcePlan {
    type Error = lume_core::Error;
    fn try_from(value: &lume_core::SourcePlan) -> lume_core::Result<Self> {
        Ok(match value {
            lume_core::SourcePlan::Table(f0) => Self::Table(v1::Table::from(f0)),
            lume_core::SourcePlan::Values { schema, rows } => Self::Values {
                schema: (schema).iter().map(v1::Field::from).collect(),
                rows: (rows)
                    .iter()
                    .map(|item| (item).iter().map(v1::Expr::from).collect())
                    .collect(),
            },
            lume_core::SourcePlan::Singleton => Self::Singleton,
            lume_core::SourcePlan::Relational(_) => {
                return Err(lume_core::Error::unsupported(
                    "WirePlan v1 cannot encode relational inputs; use v2",
                ));
            }
        })
    }
}

impl From<v1::SourcePlan> for lume_core::SourcePlan {
    fn from(value: v1::SourcePlan) -> Self {
        match value {
            v1::SourcePlan::Table(f0) => Self::Table(lume_core::Table::from(f0)),
            v1::SourcePlan::Values { schema, rows } => Self::Values {
                schema: (schema).into_iter().map(lume_core::Field::from).collect(),
                rows: (rows)
                    .into_iter()
                    .map(|item| (item).into_iter().map(lume_core::Expr::from).collect())
                    .collect(),
            },
            v1::SourcePlan::Singleton => Self::Singleton,
        }
    }
}

impl TryFrom<&lume_core::WindowSpec> for v1::WindowSpec {
    type Error = lume_core::Error;
    fn try_from(value: &lume_core::WindowSpec) -> lume_core::Result<Self> {
        Ok(Self {
            time_index: value.time_index,
            size_ms: value.size_ms,
            offset_ms: value.offset_ms,
            slide_ms: match value.kind {
                lume_core::WindowKind::Tumble => None,
                lume_core::WindowKind::Hop { slide_ms } => Some(slide_ms),
                lume_core::WindowKind::Cumulate { .. } => {
                    return Err(lume_core::Error::unsupported(
                        "CUMULATE requires plan wire version 5",
                    ));
                }
            },
        })
    }
}

impl From<v1::WindowSpec> for lume_core::WindowSpec {
    fn from(value: v1::WindowSpec) -> Self {
        Self {
            time_index: (value.time_index),
            size_ms: (value.size_ms),
            kind: value
                .slide_ms
                .map_or(lume_core::WindowKind::Tumble, |slide_ms| {
                    lume_core::WindowKind::Hop { slide_ms }
                }),
            offset_ms: (value.offset_ms),
        }
    }
}

impl From<&lume_core::OrderExpr> for v1::OrderExpr {
    fn from(value: &lume_core::OrderExpr) -> Self {
        Self {
            expr: v1::Expr::from(&value.expr),
            ascending: value.ascending,
            nulls_first: value.nulls_first.as_ref().map(|item| *(item)),
        }
    }
}

impl From<v1::OrderExpr> for lume_core::OrderExpr {
    fn from(value: v1::OrderExpr) -> Self {
        Self {
            expr: lume_core::Expr::from(value.expr),
            ascending: (value.ascending),
            nulls_first: value.nulls_first,
        }
    }
}

impl From<&lume_core::PlanNode> for v1::PlanNode {
    fn from(value: &lume_core::PlanNode) -> Self {
        Self {
            id: value.id,
            label: value.label.clone(),
            inputs: value.inputs.to_vec(),
            detail: value.detail.clone(),
        }
    }
}

impl From<v1::PlanNode> for lume_core::PlanNode {
    fn from(value: v1::PlanNode) -> Self {
        Self {
            id: (value.id),
            label: (value.label),
            inputs: (value.inputs).into_iter().collect(),
            detail: (value.detail),
        }
    }
}

impl TryFrom<&lume_core::PhysicalPlan> for v1::PhysicalPlan {
    type Error = lume_core::Error;
    fn try_from(value: &lume_core::PhysicalPlan) -> lume_core::Result<Self> {
        Ok(Self {
            mode: v1::ExecutionMode::from(&value.mode),
            source: v1::SourcePlan::try_from(&value.source)?,
            input_schema: value.input_schema.iter().map(v1::Field::from).collect(),
            window: value
                .window
                .as_ref()
                .map(v1::WindowSpec::try_from)
                .transpose()?,
            projection: value.projection.iter().map(v1::NamedExpr::from).collect(),
            filter: value.filter.as_ref().map(v1::Expr::from),
            group_by: value.group_by.iter().map(v1::Expr::from).collect(),
            having: value.having.as_ref().map(v1::Expr::from),
            order_by: value.order_by.iter().map(v1::OrderExpr::from).collect(),
            limit: value.limit.as_ref().map(|item| *(item)),
            distinct: value.distinct,
            output_schema: value.output_schema.iter().map(v1::Field::from).collect(),
            sink: value.sink.as_ref().map(v1::Table::from),
            nodes: value.nodes.iter().map(v1::PlanNode::from).collect(),
            boundedness: v1::Boundedness::from(&value.boundedness),
            changelog: v1::ChangelogMode::from(&value.changelog),
            aggregate: value.aggregate,
        })
    }
}

impl From<v1::PhysicalPlan> for lume_core::PhysicalPlan {
    fn from(value: v1::PhysicalPlan) -> Self {
        Self {
            mode: lume_core::ExecutionMode::from(value.mode),
            source: lume_core::SourcePlan::from(value.source),
            input_schema: (value.input_schema)
                .into_iter()
                .map(lume_core::Field::from)
                .collect(),
            window: (value.window).map(lume_core::WindowSpec::from),
            projection: (value.projection)
                .into_iter()
                .map(lume_core::NamedExpr::from)
                .collect(),
            filter: (value.filter).map(lume_core::Expr::from),
            group_by: (value.group_by)
                .into_iter()
                .map(lume_core::Expr::from)
                .collect(),
            having: (value.having).map(lume_core::Expr::from),
            order_by: (value.order_by)
                .into_iter()
                .map(lume_core::OrderExpr::from)
                .collect(),
            limit: value.limit,
            distinct: (value.distinct),
            output_schema: (value.output_schema)
                .into_iter()
                .map(lume_core::Field::from)
                .collect(),
            sink: (value.sink).map(lume_core::Table::from),
            nodes: (value.nodes)
                .into_iter()
                .map(lume_core::PlanNode::from)
                .collect(),
            boundedness: lume_core::Boundedness::from(value.boundedness),
            changelog: lume_core::ChangelogMode::from(value.changelog),
            aggregate: (value.aggregate),
        }
    }
}

impl From<&lume_core::ExecutionMode> for v1::ExecutionMode {
    fn from(value: &lume_core::ExecutionMode) -> Self {
        match value {
            lume_core::ExecutionMode::Streaming => Self::Streaming,
            lume_core::ExecutionMode::Batch => Self::Batch,
            lume_core::ExecutionMode::Auto => Self::Auto,
        }
    }
}

impl From<v1::ExecutionMode> for lume_core::ExecutionMode {
    fn from(value: v1::ExecutionMode) -> Self {
        match value {
            v1::ExecutionMode::Streaming => Self::Streaming,
            v1::ExecutionMode::Batch => Self::Batch,
            v1::ExecutionMode::Auto => Self::Auto,
        }
    }
}

impl From<&lume_core::Boundedness> for v1::Boundedness {
    fn from(value: &lume_core::Boundedness) -> Self {
        match value {
            lume_core::Boundedness::Bounded => Self::Bounded,
            lume_core::Boundedness::Unbounded => Self::Unbounded,
        }
    }
}

impl From<v1::Boundedness> for lume_core::Boundedness {
    fn from(value: v1::Boundedness) -> Self {
        match value {
            v1::Boundedness::Bounded => Self::Bounded,
            v1::Boundedness::Unbounded => Self::Unbounded,
        }
    }
}

impl From<&lume_core::ChangelogMode> for v1::ChangelogMode {
    fn from(value: &lume_core::ChangelogMode) -> Self {
        match value {
            lume_core::ChangelogMode::Append => Self::Append,
            lume_core::ChangelogMode::Upsert(f0) => Self::Upsert((f0).to_vec()),
            lume_core::ChangelogMode::Retract => Self::Retract,
        }
    }
}

impl From<v1::ChangelogMode> for lume_core::ChangelogMode {
    fn from(value: v1::ChangelogMode) -> Self {
        match value {
            v1::ChangelogMode::Append => Self::Append,
            v1::ChangelogMode::Upsert(f0) => Self::Upsert((f0).into_iter().collect()),
            v1::ChangelogMode::Retract => Self::Retract,
        }
    }
}

impl From<&lume_application::SessionConfig> for v1::SessionConfig {
    fn from(value: &lume_application::SessionConfig) -> Self {
        Self {
            mode: v1::ExecutionMode::from(&value.mode),
            timezone: value.timezone.clone(),
            checkpoint_interval_ms: value.checkpoint_interval_ms.as_ref().map(|item| *(item)),
            parallelism: value.parallelism,
            memory_limit_bytes: value.memory_limit_bytes,
        }
    }
}

impl From<v1::SessionConfig> for lume_application::SessionConfig {
    fn from(value: v1::SessionConfig) -> Self {
        Self {
            mode: lume_core::ExecutionMode::from(value.mode),
            timezone: (value.timezone),
            checkpoint_interval_ms: value.checkpoint_interval_ms,
            parallelism: (value.parallelism),
            memory_limit_bytes: (value.memory_limit_bytes),
            state: lume_application::StateConfig::default(),
        }
    }
}
