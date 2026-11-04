//! Typed, bounded relational inputs. Leaves contain query kernels; joins own
//! input structure and comparison semantics; UNION aligns positional ports.
//! Neither disguises an additional
//! Source as connector configuration.
use crate::*;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    Cross,
}
#[derive(Clone, Debug, PartialEq)]
pub enum JoinConstraint {
    On(Expr),
    Using(Vec<String>),
    Natural,
    None,
}
#[derive(Clone, Debug, PartialEq)]
pub struct RelInput {
    pub schema: Schema,
    pub kind: RelInputKind,
}
#[derive(Clone, Debug, PartialEq)]
pub enum RelInputKind {
    Shared {
        binding: u32,
        input: Box<RelInput>,
    },
    UnionAll {
        left: Box<RelInput>,
        right: Box<RelInput>,
    },
    Kernel {
        plan: Box<PhysicalPlan>,
        qualifier: Option<String>,
        columns: Vec<usize>,
    },
    Join {
        left: Box<RelInput>,
        right: Box<RelInput>,
        kind: JoinKind,
        condition: Option<Expr>,
    },
}
impl RelInput {
    pub fn execution_mode(&self) -> Result<ExecutionMode> {
        let mut pending = vec![self];
        let mut found = None;
        let mut count = 0;
        while let Some(node) = pending.pop() {
            count += 1;
            if count > 256 {
                return Err(Error::validation("too many relational inputs"));
            }
            match &node.kind {
                RelInputKind::Kernel { plan, .. } => {
                    if plan.mode == ExecutionMode::Auto
                        || found.is_some_and(|mode| mode != plan.mode)
                    {
                        return Err(Error::validation("mixed relational execution modes"));
                    }
                    found = Some(plan.mode);
                }
                RelInputKind::Shared { input, .. } => pending.push(input),
                RelInputKind::Join { left, right, .. } | RelInputKind::UnionAll { left, right } => {
                    pending.push(left);
                    pending.push(right);
                }
            }
        }
        found.ok_or_else(|| Error::validation("relational input has no kernels"))
    }
    pub fn boundedness(&self) -> Result<Boundedness> {
        let mut pending = vec![self];
        let mut result = Boundedness::Bounded;
        let mut count = 0;
        while let Some(node) = pending.pop() {
            count += 1;
            if count > 256 {
                return Err(Error::validation("too many relational inputs"));
            }
            match &node.kind {
                RelInputKind::Kernel { plan, .. } => {
                    if plan.boundedness == Boundedness::Unbounded {
                        result = Boundedness::Unbounded;
                    }
                }
                RelInputKind::Shared { input, .. } => pending.push(input),
                RelInputKind::Join { left, right, .. } | RelInputKind::UnionAll { left, right } => {
                    pending.push(left);
                    pending.push(right);
                }
            }
        }
        Ok(result)
    }
    pub fn shared(binding: u32, input: Self) -> Result<Self> {
        let node = Self {
            schema: input.schema.clone(),
            kind: RelInputKind::Shared {
                binding,
                input: Box::new(input),
            },
        };
        node.validate()?;
        Ok(node)
    }
    pub fn contains_shared(&self) -> bool {
        match &self.kind {
            RelInputKind::Shared { .. } => true,
            RelInputKind::Kernel { plan, .. } => plan.contains_shared(),
            RelInputKind::UnionAll { left, right } | RelInputKind::Join { left, right, .. } => {
                left.contains_shared() || right.contains_shared()
            }
        }
    }
    pub fn contains_union(&self) -> bool {
        match &self.kind {
            RelInputKind::UnionAll { .. } => true,
            RelInputKind::Shared { input, .. } => input.contains_union(),
            RelInputKind::Join { left, right, .. } => {
                left.contains_union() || right.contains_union()
            }
            RelInputKind::Kernel { plan, .. } => plan.contains_union(),
        }
    }
    pub fn union_schema(left: &Schema, right: &Schema) -> Result<Schema> {
        if left.len() != right.len()
            || left
                .iter()
                .zip(right)
                .any(|(l, r)| l.data_type != r.data_type || l.name != r.name)
        {
            return Err(Error::validation(
                "UNION inputs require equal width and aligned column types/names",
            ));
        }
        Ok(left
            .iter()
            .zip(right)
            .map(|(l, r)| {
                let mut f = l.clone();
                f.nullable |= r.nullable;
                f.computed = None;
                f
            })
            .collect())
    }
    pub fn union_all(left: Self, right: Self) -> Result<Self> {
        let input = Self {
            schema: Self::union_schema(&left.schema, &right.schema)?,
            kind: RelInputKind::UnionAll {
                left: Box::new(left),
                right: Box::new(right),
            },
        };
        input.validate()?;
        Ok(input)
    }
    pub fn kernel(plan: PhysicalPlan, qualifier: Option<String>) -> Result<Self> {
        let columns = (0..plan.output_schema.len()).collect();
        Self::projected_kernel(plan, qualifier, columns)
    }
    pub fn projected_kernel(
        plan: PhysicalPlan,
        qualifier: Option<String>,
        columns: Vec<usize>,
    ) -> Result<Self> {
        let mut selected = vec![];
        let mut previous = None;
        for i in &columns {
            if previous.is_some_and(|p| p >= *i) {
                return Err(Error::validation("kernel column selection is not ordered"));
            }
            selected.push(
                plan.output_schema
                    .get(*i)
                    .cloned()
                    .ok_or_else(|| Error::validation("kernel column selection is out of range"))?,
            );
            previous = Some(*i);
        }
        let schema = Self::qualified_schema(&selected, qualifier.as_deref());
        let input = Self {
            schema,
            kind: RelInputKind::Kernel {
                plan: Box::new(plan),
                qualifier,
                columns,
            },
        };
        input.validate()?;
        Ok(input)
    }
    pub fn qualified_schema(schema: &Schema, qualifier: Option<&str>) -> Schema {
        schema
            .iter()
            .map(|f| {
                let mut f = f.clone();
                f.computed = None;
                if let Some(q) = qualifier {
                    f.name = format!("{q}.{}", f.name);
                }
                f
            })
            .collect()
    }
    pub fn join_schema(left: &Schema, right: &Schema, kind: JoinKind) -> Schema {
        left.iter()
            .map(|f| {
                let mut f = f.clone();
                f.nullable |= matches!(kind, JoinKind::Right | JoinKind::Full);
                f
            })
            .chain(right.iter().map(|f| {
                let mut f = f.clone();
                f.nullable |= matches!(kind, JoinKind::Left | JoinKind::Full);
                f
            }))
            .collect()
    }
    pub fn join(left: Self, right: Self, kind: JoinKind, condition: Option<Expr>) -> Result<Self> {
        let schema = Self::join_schema(&left.schema, &right.schema, kind);
        let input = Self {
            schema,
            kind: RelInputKind::Join {
                left: Box::new(left),
                right: Box::new(right),
                kind,
                condition,
            },
        };
        input.validate()?;
        Ok(input)
    }
    pub fn validate(&self) -> Result<()> {
        fn qualifiers(
            node: &RelInput,
            seen: &mut std::collections::BTreeSet<String>,
        ) -> Result<()> {
            let mut pending = vec![node];
            let mut count = 0;
            while let Some(node) = pending.pop() {
                count += 1;
                if count > 256 {
                    return Err(Error::validation("too many relation qualifiers"));
                }
                match &node.kind {
                    RelInputKind::Kernel {
                        qualifier: Some(q), ..
                    } => {
                        if !seen.insert(q.to_lowercase()) {
                            return Err(Error::validation(format!(
                                "duplicate relation qualifier '{q}'"
                            )));
                        }
                    }
                    RelInputKind::Join { left, right, .. } => {
                        pending.push(right);
                        pending.push(left);
                    }
                    _ => {}
                }
            }
            Ok(())
        }
        let mut shared = std::collections::BTreeMap::new();
        let mut pending = vec![(self, 0)];
        let mut nodes = 0;
        while let Some((node, depth)) = pending.pop() {
            nodes += 1;
            if nodes > 256 || depth > 16 || node.schema.len() > 4096 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "relational input exceeds depth, width or node limits",
                ));
            }
            match &node.kind {
                RelInputKind::Shared { binding, input } => {
                    if input.execution_mode()? != ExecutionMode::Batch {
                        return Err(Error::unsupported(
                            "streaming shared inputs are not implemented",
                        ));
                    }
                    if node.schema != input.schema {
                        return Err(Error::validation("shared producer schema mismatch"));
                    }
                    if let Some(previous) = shared.insert(*binding, input.as_ref()) {
                        if previous != input.as_ref() {
                            return Err(Error::validation(
                                "shared binding has conflicting producers",
                            ));
                        }
                    } else {
                        pending.push((input, depth + 1));
                    }
                }
                RelInputKind::Kernel {
                    plan,
                    qualifier,
                    columns,
                } => {
                    if plan.mode == ExecutionMode::Auto
                        || (plan.mode == ExecutionMode::Batch
                            && plan.boundedness != Boundedness::Bounded)
                        || plan.sink.is_some()
                    {
                        return Err(Error::unsupported(
                            "relational input kernels require an explicit mode and no external Sink",
                        ));
                    }
                    let mut selected = vec![];
                    let mut previous = None;
                    for i in columns {
                        if previous.is_some_and(|p| p >= *i) {
                            return Err(Error::validation("invalid kernel projection ordering"));
                        }
                        selected.push(
                            plan.output_schema.get(*i).cloned().ok_or_else(|| {
                                Error::validation("invalid kernel projection index")
                            })?,
                        );
                        previous = Some(*i);
                    }
                    if node.schema != Self::qualified_schema(&selected, qualifier.as_deref()) {
                        return Err(Error::validation(
                            "relational kernel output schema mismatch",
                        ));
                    }
                    if let SourcePlan::Relational(input) = &plan.source {
                        if input.execution_mode()? != plan.mode
                            || input.boundedness()? != plan.boundedness
                        {
                            return Err(Error::validation(
                                "relational kernel mode or boundedness mismatch",
                            ));
                        }
                        pending.push((input, depth + 1));
                    }
                }
                RelInputKind::UnionAll { left, right } => {
                    if left.execution_mode()? != right.execution_mode()? {
                        return Err(Error::validation("UNION execution modes differ"));
                    }
                    if node.schema != Self::union_schema(&left.schema, &right.schema)? {
                        return Err(Error::validation("UNION schema or nullability mismatch"));
                    }
                    pending.push((right, depth + 1));
                    pending.push((left, depth + 1));
                }
                RelInputKind::Join {
                    left,
                    right,
                    kind,
                    condition,
                } => {
                    if left.execution_mode()? != right.execution_mode()? {
                        return Err(Error::validation("Join execution modes differ"));
                    }
                    qualifiers(node, &mut std::collections::BTreeSet::new())?;
                    if (*kind == JoinKind::Cross) != condition.is_none() {
                        return Err(Error::validation("join predicate does not match join kind"));
                    }
                    if node.schema != Self::join_schema(&left.schema, &right.schema, *kind) {
                        return Err(Error::validation(
                            "join schema or outer nullability mismatch",
                        ));
                    }
                    if let Some(expr) = condition {
                        let mut invalid = expr.aggregate();
                        expr.visit(&mut |e|invalid|=matches!(e,Expr::Column(_)|Expr::Wildcard)||matches!(e,Expr::InputRef(i) if *i>=left.schema.len()+right.schema.len()));
                        if invalid {
                            return Err(Error::validation(
                                "join predicate contains invalid or unbound inputs",
                            ));
                        }
                    }
                    pending.push((right, depth + 1));
                    pending.push((left, depth + 1));
                }
            }
        }
        Ok(())
    }
}

impl PhysicalPlan {
    pub fn is_streaming_relational(&self) -> bool {
        self.mode == ExecutionMode::Streaming && matches!(self.source, SourcePlan::Relational(_))
    }
    pub fn contains_shared(&self) -> bool {
        matches!(&self.source,SourcePlan::Relational(input) if input.contains_shared())
    }
    pub fn contains_union(&self) -> bool {
        matches!(&self.source, SourcePlan::Relational(input) if input.contains_union())
    }
}

impl PhysicalPlan {
    pub fn contains_cumulate(&self) -> bool {
        fn visit(r: &RelInput) -> bool {
            match &r.kind {
                RelInputKind::Kernel { plan, .. } => plan.contains_cumulate(),
                RelInputKind::Shared { input, .. } => visit(input),
                RelInputKind::Join { left, right, .. } | RelInputKind::UnionAll { left, right } => {
                    visit(left) || visit(right)
                }
            }
        }
        self.window
            .as_ref()
            .is_some_and(|w| matches!(w.kind, WindowKind::Cumulate { .. }))
            || matches!(&self.source,SourcePlan::Relational(r) if visit(r))
    }
}
