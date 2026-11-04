//! Framework-independent SQL, plan, and lifecycle model.
mod rel_batch;
pub use rel_batch::*;
mod relational;
pub use relational::*;
mod event_time;
mod stream_plan;
pub use stream_plan::*;
mod partition;
pub use partition::*;
mod key_group;
pub use key_group::*;
mod batch_dag;
pub use batch_dag::*;
mod batch_plan;
pub use batch_plan::*;
mod batch;
mod credit;
pub use batch::*;
mod execution_graph;
pub use execution_graph::*;
mod deployment;
pub use credit::*;
mod operation;
pub use deployment::*;
pub use operation::*;
use std::collections::BTreeMap;
use std::fmt;
/// Compiler-owned typed expression. SQL binding rejects direct calls to it.
pub const DECIMAL_ARITHMETIC_V1: &str = "$LUME$DECIMAL_V1";

pub type Result<T> = std::result::Result<T, Error>;
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErrorCode {
    Conflict,
    NotFound,
    Syntax,
    Validation,
    UnsupportedFeature,
    ResourceExhausted,
    Cancelled,
    Io,
    Internal,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Span {
    pub offset: usize,
    pub line: usize,
    pub column: usize,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    pub code: ErrorCode,
    pub message: String,
    pub span: Option<Span>,
}
impl Error {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            span: None,
        }
    }
    pub fn validation(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Validation, message)
    }
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::UnsupportedFeature, message)
    }
    pub fn at(mut self, span: Span) -> Self {
        self.span = Some(span);
        self
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)?;
        if let Some(s) = &self.span {
            write!(f, " at {}:{}", s.line, s.column)?;
        }
        Ok(())
    }
}
impl std::error::Error for Error {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogicalType {
    Boolean,
    Int32,
    Int64,
    Float64,
    Decimal { precision: u8, scale: i8 },
    Utf8,
    Timestamp { precision: u8, local_timezone: bool },
}
impl fmt::Display for LogicalType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Boolean => write!(f, "BOOLEAN"),
            Self::Int32 => write!(f, "INT"),
            Self::Int64 => write!(f, "BIGINT"),
            Self::Float64 => write!(f, "DOUBLE"),
            Self::Utf8 => write!(f, "STRING"),
            Self::Decimal { precision, scale } => write!(f, "DECIMAL({precision},{scale})"),
            Self::Timestamp {
                precision,
                local_timezone,
            } => write!(
                f,
                "{}({precision})",
                if *local_timezone {
                    "TIMESTAMP_LTZ"
                } else {
                    "TIMESTAMP"
                }
            ),
        }
    }
}
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Boolean(bool),
    Int(i64),
    Float(f64),
    Decimal(i128, i8),
    String(String),
    Timestamp(i64),
}
impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }
    pub fn sql_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        use Value::*;
        match (self, other) {
            (Null, _) | (_, Null) => None,
            (Boolean(a), Boolean(b)) => Some(a.cmp(b)),
            (Int(a), Int(b)) => Some(a.cmp(b)),
            (Float(a), Float(b)) => Some(a.total_cmp(b)),
            (Int(a), Float(b)) => Some((*a as f64).total_cmp(b)),
            (Float(a), Int(b)) => Some(a.total_cmp(&(*b as f64))),
            (String(a), String(b)) => Some(a.cmp(b)),
            (Timestamp(a), Timestamp(b)) => Some(a.cmp(b)),
            (Decimal(a, sa), Decimal(b, sb)) => {
                let scale = (*sa).max(*sb);
                let a = a.checked_mul(10_i128.checked_pow((scale - sa) as u32)?)?;
                let b = b.checked_mul(10_i128.checked_pow((scale - sb) as u32)?)?;
                Some(a.cmp(&b))
            }
            (Int(a), Decimal(b, s)) => (*a as i128)
                .checked_mul(10_i128.checked_pow(*s as u32)?)
                .map(|a| a.cmp(b)),
            (Decimal(a, s), Int(b)) => (*b as i128)
                .checked_mul(10_i128.checked_pow(*s as u32)?)
                .map(|b| a.cmp(&b)),
            _ => None,
        }
    }
    pub fn key(&self) -> String {
        match self {
            Self::Null => "n".into(),
            Self::Boolean(v) => format!("b{v}"),
            Self::Int(v) => format!("i{v}"),
            Self::Float(v) => format!("f{:016x}", v.to_bits()),
            Self::Decimal(v, s) => format!("d{s}:{v}"),
            Self::String(v) => format!("s{}:{v}", v.len()),
            Self::Timestamp(v) => format!("t{v}"),
        }
    }
}
#[derive(Clone, Debug, PartialEq)]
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
#[derive(Clone, Debug, PartialEq)]
pub enum UnaryOp {
    Not,
    Negate,
}
#[derive(Clone, Debug, PartialEq)]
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
impl Expr {
    pub fn visit(&self, visitor: &mut impl FnMut(&Expr)) {
        visitor(self);
        match self {
            Self::Binary { left, right, .. } => {
                left.visit(visitor);
                right.visit(visitor);
            }
            Self::Unary { expr, .. } | Self::Cast { expr, .. } | Self::IsNull { expr, .. } => {
                expr.visit(visitor)
            }
            Self::Call { args, .. } => {
                for arg in args {
                    arg.visit(visitor);
                }
            }
            Self::Between {
                expr, low, high, ..
            } => {
                for e in [expr, low, high] {
                    e.visit(visitor);
                }
            }
            Self::InList { expr, list, .. } => {
                expr.visit(visitor);
                for e in list {
                    e.visit(visitor);
                }
            }
            Self::Case {
                branches,
                otherwise,
            } => {
                for (a, b) in branches {
                    a.visit(visitor);
                    b.visit(visitor);
                }
                otherwise.visit(visitor);
            }
            _ => {}
        }
    }
    pub fn rewrite_inputs(&self, f: &mut impl FnMut(usize) -> Result<Expr>) -> Result<Expr> {
        Ok(match self {
            Self::InputRef(i) => return f(*i),
            Self::Binary { left, op, right } => Self::Binary {
                left: Box::new(left.rewrite_inputs(f)?),
                op: op.clone(),
                right: Box::new(right.rewrite_inputs(f)?),
            },
            Self::Unary { op, expr } => Self::Unary {
                op: op.clone(),
                expr: Box::new(expr.rewrite_inputs(f)?),
            },
            Self::Cast { expr, data_type } => Self::Cast {
                expr: Box::new(expr.rewrite_inputs(f)?),
                data_type: data_type.clone(),
            },
            Self::Call {
                name,
                args,
                distinct,
            } => Self::Call {
                name: name.clone(),
                args: args
                    .iter()
                    .map(|e| e.rewrite_inputs(f))
                    .collect::<Result<_>>()?,
                distinct: *distinct,
            },
            Self::IsNull { expr, negated } => Self::IsNull {
                expr: Box::new(expr.rewrite_inputs(f)?),
                negated: *negated,
            },
            Self::Between {
                expr,
                low,
                high,
                negated,
            } => Self::Between {
                expr: Box::new(expr.rewrite_inputs(f)?),
                low: Box::new(low.rewrite_inputs(f)?),
                high: Box::new(high.rewrite_inputs(f)?),
                negated: *negated,
            },
            Self::InList {
                expr,
                list,
                negated,
            } => Self::InList {
                expr: Box::new(expr.rewrite_inputs(f)?),
                list: list
                    .iter()
                    .map(|e| e.rewrite_inputs(f))
                    .collect::<Result<_>>()?,
                negated: *negated,
            },
            Self::Case {
                branches,
                otherwise,
            } => Self::Case {
                branches: branches
                    .iter()
                    .map(|(a, b)| Ok((a.rewrite_inputs(f)?, b.rewrite_inputs(f)?)))
                    .collect::<Result<_>>()?,
                otherwise: Box::new(otherwise.rewrite_inputs(f)?),
            },
            _ => self.clone(),
        })
    }
    pub fn aggregate(&self) -> bool {
        match self {
            Self::Call { name, args, .. } => {
                matches!(
                    name.to_uppercase().as_str(),
                    "SUM" | "COUNT" | "AVG" | "MIN" | "MAX"
                ) || args.iter().any(Self::aggregate)
            }
            Self::Binary { left, right, .. } => left.aggregate() || right.aggregate(),
            Self::Unary { expr, .. } | Self::Cast { expr, .. } | Self::IsNull { expr, .. } => {
                expr.aggregate()
            }
            Self::Between {
                expr, low, high, ..
            } => expr.aggregate() || low.aggregate() || high.aggregate(),
            Self::InList { expr, list, .. } => expr.aggregate() || list.iter().any(Self::aggregate),
            Self::Case {
                branches,
                otherwise,
            } => {
                branches
                    .iter()
                    .any(|(condition, result)| condition.aggregate() || result.aggregate())
                    || otherwise.aggregate()
            }
            _ => false,
        }
    }
}
#[derive(Clone, Debug, PartialEq)]
pub struct Field {
    pub name: String,
    pub data_type: LogicalType,
    pub nullable: bool,
    pub computed: Option<Expr>,
}
pub type Schema = Vec<Field>;
#[derive(Clone, Debug, PartialEq)]
pub struct Watermark {
    pub column: String,
    pub delay_ms: i64,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Table {
    pub name: String,
    pub schema: Schema,
    pub options: BTreeMap<String, String>,
    pub watermark: Option<Watermark>,
    pub primary_key: Vec<String>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct NamedExpr {
    pub expr: Expr,
    pub alias: Option<String>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct CommonTableExpression {
    pub name: String,
    pub columns: Vec<String>,
    pub query: Box<Query>,
}
#[derive(Clone, Debug, PartialEq)]
pub enum Relation {
    CteRef {
        binding: u32,
        query: Box<Query>,
        columns: Vec<String>,
    },
    With {
        definitions: Vec<CommonTableExpression>,
        body: Box<Query>,
    },
    UnionAll {
        left: Box<Query>,
        right: Box<Query>,
    },
    Subquery(Box<Query>),
    Join {
        left: Box<Relation>,
        right: Box<Relation>,
        kind: JoinKind,
        constraint: JoinConstraint,
    },
    Alias {
        input: Box<Relation>,
        alias: String,
        columns: Vec<String>,
    },
    Table {
        name: String,
        alias: Option<String>,
    },
    Values {
        rows: Vec<Vec<Expr>>,
        alias: Option<String>,
        columns: Vec<String>,
    },
    Window {
        input: Box<Relation>,
        time_column: String,
        size_ms: i64,
        kind: WindowKind,
        offset_ms: i64,
    },
}
#[derive(Clone, Debug, PartialEq)]
pub struct OrderExpr {
    pub expr: Expr,
    pub ascending: bool,
    pub nulls_first: Option<bool>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub projection: Vec<NamedExpr>,
    pub from: Option<Relation>,
    pub filter: Option<Expr>,
    pub group_by: Vec<Expr>,
    pub having: Option<Expr>,
    pub order_by: Vec<OrderExpr>,
    pub limit: Option<usize>,
    pub distinct: bool,
}
#[derive(Clone, Debug, PartialEq)]
pub enum Statement {
    Set {
        key: String,
        value: String,
    },
    Reset(Option<String>),
    CreateTable {
        table: Table,
        if_not_exists: bool,
        temporary: bool,
    },
    DropTable {
        name: String,
        if_exists: bool,
    },
    Show(String),
    Describe(String),
    Insert {
        table: String,
        columns: Vec<String>,
        query: Query,
        overwrite: bool,
    },
    Query(Query),
    Explain(Box<Statement>),
    StatementSet(Vec<Statement>),
    Unsupported(String),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionMode {
    Streaming,
    Batch,
    Auto,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Boundedness {
    Bounded,
    Unbounded,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangelogMode {
    Append,
    Upsert(Vec<usize>),
    Retract,
}
#[derive(Clone, Debug, PartialEq)]
pub enum SourcePlan {
    Relational(Box<RelInput>),
    Table(Table),
    Values {
        schema: Schema,
        rows: Vec<Vec<Expr>>,
    },
    Singleton,
}
impl SourcePlan {
    pub fn schema(&self) -> Schema {
        match self {
            Self::Table(t) => t.schema.clone(),
            Self::Values { schema, .. } => schema.clone(),
            Self::Singleton => vec![],
            Self::Relational(input) => input.schema.clone(),
        }
    }
}
#[derive(Clone, Debug, PartialEq)]
pub struct WindowSpec {
    pub time_index: usize,
    pub size_ms: i64,
    pub kind: WindowKind,
    pub offset_ms: i64,
}
#[derive(Clone, Debug, PartialEq)]
pub struct PlanNode {
    pub id: usize,
    pub label: String,
    pub inputs: Vec<usize>,
    pub detail: String,
}
#[derive(Clone, Debug, PartialEq)]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobState {
    Created,
    Deploying,
    Running,
    Cancelling,
    Cancelled,
    Succeeded,
    Stopped,
    Failed,
    Recovering,
}
impl JobState {
    pub fn terminal(self) -> bool {
        matches!(
            self,
            Self::Cancelled | Self::Succeeded | Self::Stopped | Self::Failed
        )
    }
    pub fn transition(self, next: Self) -> Result<Self> {
        let allowed = match self {
            Self::Created => matches!(next, Self::Deploying | Self::Cancelled | Self::Failed),
            Self::Deploying => matches!(
                next,
                Self::Running | Self::Cancelling | Self::Failed | Self::Recovering
            ),
            Self::Running => matches!(
                next,
                Self::Succeeded
                    | Self::Stopped
                    | Self::Failed
                    | Self::Cancelling
                    | Self::Recovering
            ),
            // Completion can win the cancellation race after a sink commit.
            Self::Cancelling => matches!(
                next,
                Self::Cancelled | Self::Failed | Self::Succeeded | Self::Stopped
            ),
            Self::Recovering => matches!(next, Self::Deploying | Self::Cancelling | Self::Failed),
            _ => false,
        };
        if allowed {
            Ok(next)
        } else {
            Err(Error::validation(format!(
                "invalid job transition {self:?} → {next:?}"
            )))
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointPhase {
    Aligning,
    Prepared,
    CommitDecided,
    Completed,
    Aborted,
}
#[derive(Clone, Debug)]
pub struct Checkpoint {
    pub id: u64,
    pub participants: usize,
    pub acknowledgements: Vec<usize>,
    pub phase: CheckpointPhase,
}
impl Checkpoint {
    pub fn new(id: u64, participants: usize) -> Result<Self> {
        if participants == 0 {
            return Err(Error::validation("checkpoint requires participants"));
        }
        Ok(Self {
            id,
            participants,
            acknowledgements: vec![],
            phase: CheckpointPhase::Aligning,
        })
    }
    pub fn acknowledge(&mut self, participant: usize) -> Result<()> {
        if self.phase != CheckpointPhase::Aligning || participant >= self.participants {
            return Err(Error::validation("invalid checkpoint acknowledgement"));
        }
        if !self.acknowledgements.contains(&participant) {
            self.acknowledgements.push(participant);
        }
        if self.acknowledgements.len() == self.participants {
            self.phase = CheckpointPhase::Prepared;
        }
        Ok(())
    }
    /// Called only after the application persists the complete manifest and decision.
    pub fn commit_decided(&mut self) -> Result<()> {
        if self.phase != CheckpointPhase::Prepared {
            return Err(Error::validation("checkpoint is not fully prepared"));
        }
        self.phase = CheckpointPhase::CommitDecided;
        Ok(())
    }
    pub fn complete(&mut self) -> Result<()> {
        if self.phase != CheckpointPhase::CommitDecided {
            return Err(Error::validation("missing commit decision"));
        }
        self.phase = CheckpointPhase::Completed;
        Ok(())
    }
    pub fn abort(&mut self) -> Result<()> {
        if matches!(
            self.phase,
            CheckpointPhase::CommitDecided | CheckpointPhase::Completed
        ) {
            return Err(Error::validation("cannot abort a decided checkpoint"));
        }
        self.phase = CheckpointPhase::Aborted;
        Ok(())
    }
}
mod sql_session;
pub use sql_session::*;

mod window;
pub use window::{WindowAssignments, WindowKind};
mod input_gate;
pub use input_gate::*;

mod stream_join_plan;
pub use stream_join_plan::*;

mod join_delta;
pub use join_delta::*;

mod change;
pub use change::*;
mod change_graph;
pub use change_graph::*;

mod change_program;
pub use change_program::*;
