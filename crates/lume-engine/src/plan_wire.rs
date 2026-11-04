//! Versioned plan boundary. Legacy encoding is byte-for-byte v1; relational
//! inputs use explicit v2 (Join) or v3 (UNION) envelopes. Their query kernel
//! markers cannot masquerade as connector Sources.
use crate::wire::v1;
use lume_core::*;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
#[derive(Clone, Debug)]
pub enum Plan {
    V1(Box<v1::PhysicalPlan>),
    V2(Box<v2::PhysicalPlan>),
    V3(Box<v3::PhysicalPlan>),
    V4(Box<v4::PhysicalPlan>),
    V5(Box<v5::PhysicalPlan>),
    V6(Box<v6::PhysicalPlan>),
    V7(Box<v7::PhysicalPlan>),
    V8(Box<v8::PhysicalPlan>),
    V9(Box<v9::PhysicalPlan>),
}
impl Serialize for Plan {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::V1(p) => p.serialize(s),
            Self::V2(p) => p.serialize(s),
            Self::V3(p) => p.serialize(s),
            Self::V4(p) => p.serialize(s),
            Self::V5(p) => p.serialize(s),
            Self::V6(p) => p.serialize(s),
            Self::V7(p) => p.serialize(s),
            Self::V8(p) => p.serialize(s),
            Self::V9(p) => p.serialize(s),
        }
    }
}
impl<'de> Deserialize<'de> for Plan {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = Box::<serde_json::value::RawValue>::deserialize(d)?;
        #[derive(Deserialize)]
        struct Header {
            wire_version: Option<u32>,
        }
        let h: Header = serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)?;
        match h.wire_version {
            None => serde_json::from_str(raw.get())
                .map(|p| Self::V1(Box::new(p)))
                .map_err(serde::de::Error::custom),
            Some(2) => serde_json::from_str(raw.get())
                .map(|p| Self::V2(Box::new(p)))
                .map_err(serde::de::Error::custom),
            Some(3) => serde_json::from_str(raw.get())
                .map(|p| Self::V3(Box::new(p)))
                .map_err(serde::de::Error::custom),
            Some(4) => serde_json::from_str(raw.get())
                .map(|p| Self::V4(Box::new(p)))
                .map_err(serde::de::Error::custom),
            Some(5) => serde_json::from_str(raw.get())
                .map(|p| Self::V5(Box::new(p)))
                .map_err(serde::de::Error::custom),
            Some(6) => serde_json::from_str(raw.get())
                .map(|p| Self::V6(Box::new(p)))
                .map_err(serde::de::Error::custom),
            Some(7) => serde_json::from_str(raw.get())
                .map(|p| Self::V7(Box::new(p)))
                .map_err(serde::de::Error::custom),
            Some(8) => serde_json::from_str(raw.get())
                .map(|p| Self::V8(Box::new(p)))
                .map_err(serde::de::Error::custom),
            Some(9) => serde_json::from_str(raw.get())
                .map(|p| Self::V9(Box::new(p)))
                .map_err(serde::de::Error::custom),
            _ => Err(serde::de::Error::custom("unknown plan wire version")),
        }
    }
}
impl Plan {
    pub fn encode(plan: &PhysicalPlan) -> Result<Self> {
        if plan.is_streaming_changes() {
            return Ok(Self::V9(Box::new(v9::PhysicalPlan::encode(plan)?)));
        }
        if plan.is_streaming_join() {
            return Ok(Self::V8(Box::new(v8::PhysicalPlan::encode(plan)?)));
        }
        if matches!(plan.source, SourcePlan::Relational(_)) && plan.window.is_some() {
            return Ok(Self::V7(Box::new(v7::PhysicalPlan::encode(plan)?)));
        }
        if plan.is_streaming_relational() {
            return Ok(Self::V6(Box::new(v6::PhysicalPlan::encode(plan)?)));
        }
        if plan
            .window
            .as_ref()
            .is_some_and(|w| matches!(w.kind, WindowKind::Cumulate { .. }))
        {
            return Ok(Self::V5(Box::new(v5::PhysicalPlan::encode(plan)?)));
        }
        if let SourcePlan::Relational(input) = &plan.source {
            input.validate()?;
            validate_relational(plan)?;
            if plan.contains_shared() {
                return Ok(Self::V4(Box::new(v4::PhysicalPlan::encode(plan)?)));
            }
            let mut kernel = plan.clone();
            kernel.source = SourcePlan::Singleton;
            if input.contains_union() {
                return Ok(Self::V3(Box::new(v3::PhysicalPlan {
                    wire_version: 3,
                    kernel: (&kernel).try_into()?,
                    input: v3::Input::encode(input)?,
                })));
            }
            Ok(Self::V2(Box::new(v2::PhysicalPlan {
                wire_version: 2,
                kernel: (&kernel).try_into()?,
                input: v2::Input::encode(input)?,
            })))
        } else {
            Ok(Self::V1(Box::new(plan.try_into()?)))
        }
    }
    pub fn decode(self) -> Result<PhysicalPlan> {
        match self {
            Self::V8(p) => p.decode(),
            Self::V9(p) => p.decode(),
            Self::V7(p) => p.decode(),
            Self::V6(p) => p.decode(),
            Self::V5(p) => p.decode(),
            Self::V4(p) => p.decode(),
            Self::V1(p) => Ok((*p).into()),
            Self::V2(p) => {
                if p.wire_version != 2 || !matches!(p.kernel.source, v1::SourcePlan::Singleton) {
                    return Err(Error::validation(
                        "invalid relational plan envelope or kernel Source",
                    ));
                }
                let mut plan: PhysicalPlan = p.kernel.into();
                let input = p.input.decode()?;
                if plan.mode != ExecutionMode::Batch
                    || plan.boundedness != Boundedness::Bounded
                    || plan.window.is_some()
                    || plan.input_schema != input.schema
                {
                    return Err(Error::validation(
                        "relational plan mode or input schema mismatch",
                    ));
                }
                plan.source = SourcePlan::Relational(Box::new(input));
                if plan.contains_union() || plan.contains_shared() {
                    return Err(Error::validation("v2 cannot carry UNION/shared topology"));
                }
                validate_relational(&plan)?;
                Ok(plan)
            }
            Self::V3(p) => {
                if p.wire_version != 3 || !matches!(p.kernel.source, v1::SourcePlan::Singleton) {
                    return Err(Error::validation(
                        "invalid relational plan envelope or kernel Source",
                    ));
                }
                let mut plan: PhysicalPlan = p.kernel.into();
                let input = p.input.decode()?;
                if plan.mode != ExecutionMode::Batch
                    || plan.boundedness != Boundedness::Bounded
                    || plan.window.is_some()
                    || plan.input_schema != input.schema
                {
                    return Err(Error::validation(
                        "relational plan mode or input schema mismatch",
                    ));
                }
                plan.source = SourcePlan::Relational(Box::new(input));
                if !plan.contains_union() || plan.contains_shared() {
                    return Err(Error::validation("v3 requires UNION topology"));
                }
                validate_relational(&plan)?;
                Ok(plan)
            }
        }
    }
    pub fn legacy(&self) -> Option<&v1::PhysicalPlan> {
        match self {
            Self::V1(p) => Some(p),
            _ => None,
        }
    }
    /// Internal admission carrier only. Composite/extended plans must always be
    /// deployed with their complete, explicitly versioned envelope.
    pub fn kernel(&self) -> &v1::PhysicalPlan {
        match self {
            Self::V1(p) => p,
            Self::V2(p) => &p.kernel,
            Self::V3(p) => &p.kernel,
            Self::V4(p) => p.kernel.plan.kernel(),
            Self::V5(p) => &p.kernel,
            Self::V6(p) => &p.kernel,
            Self::V7(p) => &p.kernel,
            Self::V8(p) => &p.kernel,
            Self::V9(p) => &p.kernel,
        }
    }
}
impl TryFrom<&PhysicalPlan> for Plan {
    type Error = Error;
    fn try_from(p: &PhysicalPlan) -> Result<Self> {
        Self::encode(p)
    }
}

pub mod v5 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct PhysicalPlan {
        pub wire_version: u32,
        pub kernel: v1::PhysicalPlan,
        pub window: CumulativeWindow,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct CumulativeWindow {
        pub time_index: usize,
        pub step_ms: i64,
        pub size_ms: i64,
        pub offset_ms: i64,
    }
    impl PhysicalPlan {
        pub fn encode(p: &lume_core::PhysicalPlan) -> Result<Self> {
            let w = p
                .window
                .as_ref()
                .ok_or_else(|| Error::validation("v5 requires CUMULATE"))?;
            let WindowKind::Cumulate { step_ms } = w.kind else {
                return Err(Error::validation("v5 requires CUMULATE"));
            };
            let mut kernel = p.clone();
            kernel.window = None;
            let encoded = Self {
                wire_version: 5,
                kernel: (&kernel).try_into()?,
                window: CumulativeWindow {
                    time_index: w.time_index,
                    step_ms,
                    size_ms: w.size_ms,
                    offset_ms: w.offset_ms,
                },
            };
            encoded.clone().decode()?;
            Ok(encoded)
        }
        pub fn decode(self) -> Result<lume_core::PhysicalPlan> {
            if self.wire_version != 5 || self.kernel.window.is_some() {
                return Err(Error::validation("invalid CUMULATE plan envelope"));
            }
            let mut p: lume_core::PhysicalPlan = self.kernel.into();
            let source = p.source.schema();
            let expected = ["window_start", "window_end", "window_time"];
            if matches!(p.source, SourcePlan::Relational(_))
                || p.mode == ExecutionMode::Auto
                || self.window.time_index >= source.len()
                || !matches!(
                    source[self.window.time_index].data_type,
                    LogicalType::Timestamp { .. }
                )
                || p.input_schema.len() != source.len() + 3
                || !p.input_schema.starts_with(&source)
                || p.input_schema[source.len()..]
                    .iter()
                    .zip(expected)
                    .any(|(f, name)| {
                        f.name != name
                            || f.data_type
                                != LogicalType::Timestamp {
                                    precision: 3,
                                    local_timezone: false,
                                }
                            || f.nullable
                            || f.computed.is_some()
                    })
            {
                return Err(Error::validation(
                    "invalid CUMULATE input schema or descriptor",
                ));
            }
            let w = WindowSpec {
                time_index: self.window.time_index,
                size_ms: self.window.size_ms,
                offset_ms: self.window.offset_ms,
                kind: WindowKind::Cumulate {
                    step_ms: self.window.step_ms,
                },
            };
            w.validate()?;
            p.window = Some(w);
            lume_application::validate_cumulate_time(p.mode, &p.source, p.window.as_ref())?;
            if p.projection.len() != p.output_schema.len() {
                return Err(Error::validation("CUMULATE projection width mismatch"));
            }
            for (item, f) in p.projection.iter().zip(&p.output_schema) {
                if lume_application::infer(&item.expr, &p.input_schema)? != f.data_type {
                    return Err(Error::validation("CUMULATE projection type mismatch"));
                }
            }
            for e in p.filter.iter().chain(p.having.iter()) {
                if lume_application::infer(e, &p.input_schema)? != LogicalType::Boolean {
                    return Err(Error::validation("CUMULATE predicate must be BOOLEAN"));
                }
            }
            for e in &p.group_by {
                lume_application::infer(e, &p.input_schema)?;
            }
            for e in &p.order_by {
                lume_application::infer(&e.expr, &p.output_schema)?;
            }
            Ok(p)
        }
    }
}
fn validate_relational(plan: &PhysicalPlan) -> Result<()> {
    fn kernel(plan: &PhysicalPlan) -> Result<()> {
        if plan.mode != ExecutionMode::Batch
            || plan.boundedness != Boundedness::Bounded
            || plan.projection.len() != plan.output_schema.len()
        {
            return Err(Error::validation("invalid bounded relational query kernel"));
        }
        for (item, field) in plan.projection.iter().zip(&plan.output_schema) {
            if lume_application::infer(&item.expr, &plan.input_schema)? != field.data_type {
                return Err(Error::validation("relational projection type mismatch"));
            }
        }
        for condition in plan.filter.iter().chain(plan.having.iter()) {
            if lume_application::infer(condition, &plan.input_schema)? != LogicalType::Boolean {
                return Err(Error::validation(
                    "relational query predicate must be BOOLEAN",
                ));
            }
        }
        for expr in &plan.group_by {
            lume_application::infer(expr, &plan.input_schema)?;
        }
        for expr in &plan.order_by {
            lume_application::infer(&expr.expr, &plan.output_schema)?;
        }
        if let SourcePlan::Relational(input) = &plan.source {
            if plan.input_schema != input.schema {
                return Err(Error::validation("relational kernel input schema mismatch"));
            }
            visit(input)?;
        } else {
            let source = plan.source.schema();
            if !plan.input_schema.starts_with(&source)
                || (plan.window.is_none() && plan.input_schema != source)
            {
                return Err(Error::validation("relational leaf input schema mismatch"));
            }
        }
        Ok(())
    }
    fn visit(node: &RelInput) -> Result<()> {
        match &node.kind {
            RelInputKind::Kernel { plan, .. } => kernel(plan),
            RelInputKind::Shared { input, .. } => visit(input),
            RelInputKind::UnionAll { left, right } => {
                visit(left)?;
                visit(right)
            }
            RelInputKind::Join {
                left,
                right,
                condition,
                ..
            } => {
                if let Some(condition) = condition
                    && lume_application::infer(condition, &node.schema)? != LogicalType::Boolean
                {
                    return Err(Error::validation(
                        "relational Join predicate must be BOOLEAN",
                    ));
                }
                visit(left)?;
                visit(right)
            }
        }
    }
    kernel(plan)
}
pub mod v2 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct PhysicalPlan {
        pub wire_version: u32,
        pub kernel: v1::PhysicalPlan,
        pub input: Input,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Input {
        pub schema: v1::Schema,
        pub kind: Kind,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case", deny_unknown_fields)]
    pub enum Join {
        Inner,
        Left,
        Right,
        Full,
        Cross,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case", deny_unknown_fields)]
    pub enum Kind {
        Kernel {
            plan: Box<Plan>,
            qualifier: Option<String>,
            columns: Vec<usize>,
        },
        Join {
            left: Box<Input>,
            right: Box<Input>,
            kind: Join,
            condition: Option<v1::Expr>,
        },
    }
    impl Input {
        pub fn encode(input: &RelInput) -> Result<Self> {
            if input.contains_shared() {
                return Err(Error::unsupported("shared input requires plan v4"));
            }
            Ok(Self {
                schema: input.schema.iter().map(Into::into).collect(),
                kind: match &input.kind {
                    RelInputKind::Shared { .. } => {
                        return Err(Error::unsupported("shared input requires plan v4"));
                    }
                    RelInputKind::UnionAll { .. } => {
                        return Err(Error::unsupported("v2 cannot encode UNION"));
                    }
                    RelInputKind::Kernel {
                        plan,
                        qualifier,
                        columns,
                    } => Kind::Kernel {
                        plan: Box::new(Plan::encode(plan)?),
                        qualifier: qualifier.clone(),
                        columns: columns.clone(),
                    },
                    RelInputKind::Join {
                        left,
                        right,
                        kind,
                        condition,
                    } => Kind::Join {
                        left: Box::new(Self::encode(left)?),
                        right: Box::new(Self::encode(right)?),
                        kind: match kind {
                            JoinKind::Inner => Join::Inner,
                            JoinKind::Left => Join::Left,
                            JoinKind::Right => Join::Right,
                            JoinKind::Full => Join::Full,
                            JoinKind::Cross => Join::Cross,
                        },
                        condition: condition.as_ref().map(Into::into),
                    },
                },
            })
        }
        pub fn decode(self) -> Result<RelInput> {
            let input = RelInput {
                schema: self.schema.into_iter().map(Into::into).collect(),
                kind: match self.kind {
                    Kind::Kernel {
                        plan,
                        qualifier,
                        columns,
                    } => RelInputKind::Kernel {
                        plan: Box::new(plan.decode()?),
                        qualifier,
                        columns,
                    },
                    Kind::Join {
                        left,
                        right,
                        kind,
                        condition,
                    } => RelInputKind::Join {
                        left: Box::new(left.decode()?),
                        right: Box::new(right.decode()?),
                        kind: match kind {
                            Join::Inner => JoinKind::Inner,
                            Join::Left => JoinKind::Left,
                            Join::Right => JoinKind::Right,
                            Join::Full => JoinKind::Full,
                            Join::Cross => JoinKind::Cross,
                        },
                        condition: condition.map(Into::into),
                    },
                },
            };
            input.validate()?;
            Ok(input)
        }
    }
}

pub mod v3 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct PhysicalPlan {
        pub wire_version: u32,
        pub kernel: v1::PhysicalPlan,
        pub input: Input,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Input {
        pub schema: v1::Schema,
        pub kind: Kind,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case", deny_unknown_fields)]
    pub enum Join {
        Inner,
        Left,
        Right,
        Full,
        Cross,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case", deny_unknown_fields)]
    pub enum Kind {
        UnionAll {
            left: Box<Input>,
            right: Box<Input>,
        },
        Kernel {
            plan: Box<Plan>,
            qualifier: Option<String>,
            columns: Vec<usize>,
        },
        Join {
            left: Box<Input>,
            right: Box<Input>,
            kind: Join,
            condition: Option<v1::Expr>,
        },
    }
    impl Input {
        pub fn encode(input: &RelInput) -> Result<Self> {
            if input.contains_shared() {
                return Err(Error::unsupported("shared input requires plan v4"));
            }
            Ok(Self {
                schema: input.schema.iter().map(Into::into).collect(),
                kind: match &input.kind {
                    RelInputKind::Shared { .. } => {
                        return Err(Error::unsupported("shared input requires plan v4"));
                    }
                    RelInputKind::UnionAll { left, right } => Kind::UnionAll {
                        left: Box::new(Self::encode(left)?),
                        right: Box::new(Self::encode(right)?),
                    },
                    RelInputKind::Kernel {
                        plan,
                        qualifier,
                        columns,
                    } => Kind::Kernel {
                        plan: Box::new(Plan::encode(plan)?),
                        qualifier: qualifier.clone(),
                        columns: columns.clone(),
                    },
                    RelInputKind::Join {
                        left,
                        right,
                        kind,
                        condition,
                    } => Kind::Join {
                        left: Box::new(Self::encode(left)?),
                        right: Box::new(Self::encode(right)?),
                        kind: match kind {
                            JoinKind::Inner => Join::Inner,
                            JoinKind::Left => Join::Left,
                            JoinKind::Right => Join::Right,
                            JoinKind::Full => Join::Full,
                            JoinKind::Cross => Join::Cross,
                        },
                        condition: condition.as_ref().map(Into::into),
                    },
                },
            })
        }
        pub fn decode(self) -> Result<RelInput> {
            let input = RelInput {
                schema: self.schema.into_iter().map(Into::into).collect(),
                kind: match self.kind {
                    Kind::UnionAll { left, right } => RelInputKind::UnionAll {
                        left: Box::new(left.decode()?),
                        right: Box::new(right.decode()?),
                    },
                    Kind::Kernel {
                        plan,
                        qualifier,
                        columns,
                    } => RelInputKind::Kernel {
                        plan: Box::new(plan.decode()?),
                        qualifier,
                        columns,
                    },
                    Kind::Join {
                        left,
                        right,
                        kind,
                        condition,
                    } => RelInputKind::Join {
                        left: Box::new(left.decode()?),
                        right: Box::new(right.decode()?),
                        kind: match kind {
                            Join::Inner => JoinKind::Inner,
                            Join::Left => JoinKind::Left,
                            Join::Right => JoinKind::Right,
                            Join::Full => JoinKind::Full,
                            Join::Cross => JoinKind::Cross,
                        },
                        condition: condition.map(Into::into),
                    },
                },
            };
            input.validate()?;
            Ok(input)
        }
    }
}

#[path = "plan_wire_v4.rs"]
pub mod v4;

pub mod v6 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct PhysicalPlan {
        pub wire_version: u32,
        pub kernel: v1::PhysicalPlan,
        pub input: v3::Input,
    }
    fn typed(plan: &lume_core::PhysicalPlan) -> Result<()> {
        let aggregate =
            !plan.group_by.is_empty() || plan.projection.iter().any(|p| p.expr.aggregate());
        if plan.mode != ExecutionMode::Streaming
            || plan.window.is_some()
            || plan.distinct
            || !plan.order_by.is_empty()
            || plan.projection.len() != plan.output_schema.len()
            || plan.aggregate != aggregate
            || plan.changelog
                != if aggregate {
                    ChangelogMode::Retract
                } else {
                    ChangelogMode::Append
                }
            || aggregate && plan.limit.is_some()
            || plan.filter.as_ref().is_some_and(Expr::aggregate)
            || plan.group_by.iter().any(Expr::aggregate)
        {
            return Err(Error::validation(
                "invalid streaming relational query kernel",
            ));
        }
        for (p, f) in plan.projection.iter().zip(&plan.output_schema) {
            if lume_application::infer(&p.expr, &plan.input_schema)? != f.data_type {
                return Err(Error::validation("streaming projection type mismatch"));
            }
        }
        for e in plan.filter.iter().chain(plan.having.iter()) {
            if lume_application::infer(e, &plan.input_schema)? != LogicalType::Boolean {
                return Err(Error::validation("streaming predicate must be BOOLEAN"));
            }
        }
        for e in &plan.group_by {
            lume_application::infer(e, &plan.input_schema)?;
        }
        if plan.input_schema != plan.source.schema() {
            return Err(Error::validation("streaming input schema mismatch"));
        }
        if let SourcePlan::Table(t) = &plan.source
            && t.schema.iter().any(|f| f.computed.is_some())
            && lume_application::ComputedColumns::resolve(&t.schema)?.schema != t.schema
        {
            return Err(Error::validation(
                "invalid streaming computed Source schema",
            ));
        }
        if let SourcePlan::Relational(input) = &plan.source {
            validate_input(input)?;
            if input.boundedness()? != plan.boundedness {
                return Err(Error::validation("streaming boundedness mismatch"));
            }
        }
        Ok(())
    }
    pub(super) fn validate_input(input: &RelInput) -> Result<()> {
        input.validate()?;
        match &input.kind {
            RelInputKind::Kernel { plan, .. } => {
                if !plan.is_stateless_append_kernel() {
                    return Err(Error::unsupported(
                        "Plan6 private kernels require stateless append operators",
                    ));
                }
                typed(plan)
            }
            RelInputKind::UnionAll { left, right } => {
                validate_input(left)?;
                validate_input(right)
            }
            _ => Err(Error::unsupported(
                "streaming input topology requires UNION ALL and stateless kernels",
            )),
        }
    }
    impl PhysicalPlan {
        pub fn encode(plan: &lume_core::PhysicalPlan) -> Result<Self> {
            typed(plan)?;
            let SourcePlan::Relational(input) = &plan.source else {
                return Err(Error::validation("v6 requires streaming relational input"));
            };
            let mut kernel = plan.clone();
            kernel.source = SourcePlan::Singleton;
            Ok(Self {
                wire_version: 6,
                kernel: (&kernel).try_into()?,
                input: v3::Input::encode(input)?,
            })
        }
        pub fn decode(self) -> Result<lume_core::PhysicalPlan> {
            if self.wire_version != 6 || !matches!(self.kernel.source, v1::SourcePlan::Singleton) {
                return Err(Error::validation("invalid streaming relational envelope"));
            }
            let mut plan: lume_core::PhysicalPlan = self.kernel.into();
            plan.source = SourcePlan::Relational(Box::new(self.input.decode()?));
            typed(&plan)?;
            Ok(plan)
        }
    }
}

#[path = "plan_wire_v7.rs"]
pub mod v7;

#[path = "plan_wire_v8.rs"]
pub mod v8;

#[path = "plan_wire_v9.rs"]
pub mod v9;
