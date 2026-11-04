//! Typed postorder relation execution for changes, independent of connectors and I/O.
use crate::*;
impl RelInput {
    /// A private aggregate or an outer join requires changes to propagate
    /// through every subsequent relational operator.
    pub fn requires_changes(&self) -> bool {
        match &self.kind {
            RelInputKind::Kernel { plan, .. } => {
                plan.aggregate
                    || plan.changelog != ChangelogMode::Append
                    || matches!(&plan.source, SourcePlan::Relational(r) if r.requires_changes())
            }
            RelInputKind::Join {
                left, right, kind, ..
            } => {
                !matches!(kind, JoinKind::Inner | JoinKind::Cross)
                    || left.requires_changes()
                    || right.requires_changes()
            }
            RelInputKind::UnionAll { left, right } => {
                left.requires_changes() || right.requires_changes()
            }
            RelInputKind::Shared { input, .. } => input.requires_changes(),
        }
    }
}
impl PhysicalPlan {
    pub fn is_streaming_changes(&self) -> bool {
        self.mode == ExecutionMode::Streaming
            && matches!(&self.source, SourcePlan::Relational(r) if r.requires_changes())
    }
    /// Frozen append-only streaming profiles use this stricter capability.
    pub fn is_stateless_append_kernel(&self) -> bool {
        !self.aggregate
            && !self.distinct
            && self.window.is_none()
            && self.order_by.is_empty()
            && self.limit.is_none()
            && self.changelog == ChangelogMode::Append
            && self.group_by.is_empty()
            && self.having.is_none()
            && !self.projection.iter().any(|p| p.expr.aggregate())
            && !self.filter.as_ref().is_some_and(Expr::aggregate)
    }
}
#[derive(Clone, Debug, PartialEq)]
pub struct ChangePort {
    pub node: usize,
    pub path: String,
    pub source: SourcePlan,
    pub initial_group: usize,
    pub mode: ChangelogMode,
    pub boundedness: Boundedness,
}
impl ChangePort {
    pub fn raw_plan(&self) -> PhysicalPlan {
        let schema = self.source.schema();
        PhysicalPlan {
            mode: ExecutionMode::Streaming,
            source: self.source.clone(),
            input_schema: schema.clone(),
            window: None,
            projection: schema
                .iter()
                .enumerate()
                .map(|(i, f)| NamedExpr {
                    expr: Expr::InputRef(i),
                    alias: Some(f.name.clone()),
                })
                .collect(),
            filter: None,
            group_by: vec![],
            having: None,
            order_by: vec![],
            limit: None,
            distinct: false,
            output_schema: schema,
            sink: None,
            nodes: vec![],
            boundedness: self.boundedness,
            changelog: ChangelogMode::Append,
            aggregate: false,
        }
    }
}
#[derive(Clone, Debug, PartialEq)]
pub enum ChangeOp {
    Source {
        port: usize,
    },
    Map {
        input: usize,
        transform: StreamTransform,
    },
    Union {
        left: usize,
        right: usize,
    },
    Join {
        left: usize,
        right: usize,
        kind: JoinKind,
        condition: Option<Expr>,
    },
    Aggregate {
        input: usize,
        kernel: Box<PhysicalPlan>,
    },
}
impl ChangeOp {
    pub fn inputs(&self) -> Vec<usize> {
        match self {
            Self::Source { .. } => vec![],
            Self::Map { input, .. } | Self::Aggregate { input, .. } => vec![*input],
            Self::Union { left, right } | Self::Join { left, right, .. } => vec![*left, *right],
        }
    }
}
#[derive(Clone, Debug, PartialEq)]
pub struct ChangeNode {
    pub schema: Schema,
    pub op: ChangeOp,
}
#[derive(Clone, Debug, PartialEq)]
pub struct ChangeGraph {
    pub nodes: Vec<ChangeNode>,
    pub ports: Vec<ChangePort>,
    pub root: usize,
}
impl ChangeGraph {
    pub fn compile(plan: &PhysicalPlan, source_mode: ChangelogMode) -> Result<Self> {
        if matches!(source_mode, ChangelogMode::Upsert(_)) {
            return Err(Error::unsupported(
                "Upsert needs explicit key-to-retraction normalization before the change graph",
            ));
        }
        let mut g = Self {
            nodes: vec![],
            ports: vec![],
            root: 0,
        };
        g.root = g.kernel(
            plan,
            &plan.output_schema,
            &(0..plan.output_schema.len()).collect::<Vec<_>>(),
            "root",
            &source_mode,
            0,
        )?;
        g.validate()?;
        Ok(g)
    }
    fn push(&mut self, schema: Schema, op: ChangeOp) -> Result<usize> {
        if self.nodes.len() >= 256 || schema.len() > 4096 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "change graph node or width limit exceeded",
            ));
        }
        let id = self.nodes.len();
        self.nodes.push(ChangeNode { schema, op });
        Ok(id)
    }
    fn kernel(
        &mut self,
        p: &PhysicalPlan,
        schema: &Schema,
        columns: &[usize],
        path: &str,
        mode: &ChangelogMode,
        depth: usize,
    ) -> Result<usize> {
        if depth > 16
            || p.mode == ExecutionMode::Auto
            || p.window.is_some()
            || p.distinct
            || !p.order_by.is_empty()
            || p.limit.is_some()
            || p.sink.is_some()
        {
            return Err(Error::unsupported(
                "change graph kernels require explicit mode, no window, final ordering/limit/DISTINCT or external Sink",
            ));
        }
        if p.input_schema != p.source.schema() || p.projection.len() != p.output_schema.len() {
            return Err(Error::validation(
                "change kernel input/projection schema mismatch",
            ));
        }
        let mut previous = None;
        for &i in columns {
            if i >= p.output_schema.len() || previous.is_some_and(|old| old >= i) {
                return Err(Error::validation("invalid change kernel selected columns"));
            }
            previous = Some(i);
        }
        if schema.len() != columns.len()
            || schema.iter().zip(columns).any(|(f, i)| {
                f.data_type != p.output_schema[*i].data_type
                    || f.nullable != p.output_schema[*i].nullable
            })
        {
            return Err(Error::validation("change kernel selected schema mismatch"));
        }
        let child = if let SourcePlan::Relational(input) = &p.source {
            self.relation(input, &format!("{path}/input"), mode, depth + 1)?
        } else {
            if self.ports.len() >= MAX_STREAM_SOURCES {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "too many change graph source ports",
                ));
            }
            let port = self.ports.len();
            let initial_group = self
                .ports
                .iter()
                .position(|x| match (&x.source, &p.source) {
                    (SourcePlan::Table(a), SourcePlan::Table(b)) => {
                        a.name.eq_ignore_ascii_case(&b.name) && a.options == b.options
                    }
                    (a, b) => a == b,
                })
                .unwrap_or(port);
            let node = self.push(p.input_schema.clone(), ChangeOp::Source { port })?;
            self.ports.push(ChangePort {
                node,
                path: format!("{path}/source"),
                source: p.source.clone(),
                initial_group,
                mode: mode.clone(),
                boundedness: p.boundedness,
            });
            node
        };
        if p.aggregate {
            let mut input = child;
            if let Some(filter) = &p.filter {
                let raw = self.nodes[child].schema.clone();
                input = self.push(
                    raw.clone(),
                    ChangeOp::Map {
                        input: child,
                        transform: StreamTransform {
                            projection: raw
                                .iter()
                                .enumerate()
                                .map(|(i, f)| NamedExpr {
                                    expr: Expr::InputRef(i),
                                    alias: Some(f.name.clone()),
                                })
                                .collect(),
                            filter: Some(filter.clone()),
                            columns: (0..raw.len()).collect(),
                            schema: raw,
                        },
                    },
                )?;
            }
            let mut kernel = p.clone();
            kernel.source = SourcePlan::Singleton;
            kernel.filter = None;
            kernel.nodes.clear();
            kernel.changelog = ChangelogMode::Retract;
            let aggregate = self.push(
                p.output_schema.clone(),
                ChangeOp::Aggregate {
                    input,
                    kernel: Box::new(kernel),
                },
            )?;
            self.push(
                schema.clone(),
                ChangeOp::Map {
                    input: aggregate,
                    transform: StreamTransform {
                        projection: p
                            .output_schema
                            .iter()
                            .enumerate()
                            .map(|(i, f)| NamedExpr {
                                expr: Expr::InputRef(i),
                                alias: Some(f.name.clone()),
                            })
                            .collect(),
                        filter: None,
                        columns: columns.to_vec(),
                        schema: schema.clone(),
                    },
                },
            )
        } else {
            if !p.group_by.is_empty()
                || p.having.is_some()
                || p.projection.iter().any(|e| e.expr.aggregate())
            {
                return Err(Error::validation("invalid stateless change kernel"));
            }
            self.push(
                schema.clone(),
                ChangeOp::Map {
                    input: child,
                    transform: StreamTransform {
                        projection: p.projection.clone(),
                        filter: p.filter.clone(),
                        columns: columns.to_vec(),
                        schema: schema.clone(),
                    },
                },
            )
        }
    }
    fn relation(
        &mut self,
        node: &RelInput,
        path: &str,
        mode: &ChangelogMode,
        depth: usize,
    ) -> Result<usize> {
        if depth > 16 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "change graph relation depth exceeded",
            ));
        }
        match &node.kind {
            RelInputKind::Shared { .. } => Err(Error::unsupported(
                "shared producers need change fanout and consumer acknowledgements",
            )),
            RelInputKind::Kernel { plan, columns, .. } => {
                self.kernel(plan, &node.schema, columns, path, mode, depth + 1)
            }
            RelInputKind::UnionAll { left, right } => {
                if node.schema != RelInput::union_schema(&left.schema, &right.schema)? {
                    return Err(Error::validation("change UNION schema mismatch"));
                }
                let l = self.relation(left, &format!("{path}/union/left"), mode, depth + 1)?;
                let r = self.relation(right, &format!("{path}/union/right"), mode, depth + 1)?;
                self.push(node.schema.clone(), ChangeOp::Union { left: l, right: r })
            }
            RelInputKind::Join {
                left,
                right,
                kind,
                condition,
            } => {
                if node.schema != RelInput::join_schema(&left.schema, &right.schema, *kind)
                    || (*kind == JoinKind::Cross) != condition.is_none()
                {
                    return Err(Error::validation("change Join schema/kind mismatch"));
                }
                let l = self.relation(left, &format!("{path}/join/left"), mode, depth + 1)?;
                let r = self.relation(right, &format!("{path}/join/right"), mode, depth + 1)?;
                self.push(
                    node.schema.clone(),
                    ChangeOp::Join {
                        left: l,
                        right: r,
                        kind: *kind,
                        condition: condition.clone(),
                    },
                )
            }
        }
    }
    pub fn validate(&self) -> Result<()> {
        if self.nodes.is_empty()
            || self.nodes.len() > 256
            || self.root != self.nodes.len() - 1
            || self.ports.len() > MAX_STREAM_SOURCES
        {
            return Err(Error::validation("invalid change graph shape"));
        }
        let mut paths = std::collections::BTreeSet::new();
        for (i, p) in self.ports.iter().enumerate() {
            if p.path.is_empty() || p.path.len() > 2048 || !paths.insert(&p.path) {
                return Err(Error::validation("duplicate or invalid change source path"));
            }
            let first = self.ports[..i]
                .iter()
                .position(|x| match (&x.source, &p.source) {
                    (SourcePlan::Table(a), SourcePlan::Table(b)) => {
                        a.name.eq_ignore_ascii_case(&b.name) && a.options == b.options
                    }
                    (a, b) => a == b,
                })
                .unwrap_or(i);
            if p.initial_group != first
                || self.ports[first].source.schema() != p.source.schema()
                || self.ports[first].mode != p.mode
                || self.ports[first].boundedness != p.boundedness
            {
                return Err(Error::validation(
                    "change initial Source group disagrees with its descriptor",
                ));
            }
        }
        let mut parents = vec![0usize; self.nodes.len()];
        let mut ports = vec![false; self.ports.len()];
        for (id, node) in self.nodes.iter().enumerate() {
            if node.schema.len() > 4096 {
                return Err(Error::validation("change graph schema is too wide"));
            }
            for input in node.op.inputs() {
                if input >= id {
                    return Err(Error::validation("change graph is not postorder"));
                }
                parents[input] += 1;
            }
            if let ChangeOp::Source { port } = node.op {
                let p = self
                    .ports
                    .get(port)
                    .ok_or_else(|| Error::validation("unknown change graph source port"))?;
                if std::mem::replace(&mut ports[port], true)
                    || p.node != id
                    || p.source.schema() != node.schema
                    || matches!(p.source, SourcePlan::Relational(_))
                    || p.initial_group > port
                    || matches!(p.mode, ChangelogMode::Upsert(_))
                {
                    return Err(Error::validation("invalid change graph source binding"));
                }
            }
        }
        if parents[..self.root].iter().any(|n| *n != 1)
            || parents[self.root] != 0
            || ports.iter().any(|seen| !*seen)
        {
            return Err(Error::validation(
                "change graph has unused nodes, sharing or missing ports",
            ));
        }
        Ok(())
    }
}
