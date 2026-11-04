//! Root event-time window over stateless streaming relation inputs. Old Plan6
//! stays strict and cannot be relabeled to execute a different time contract.
use super::*;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhysicalPlan {
    pub wire_version: u32,
    pub kernel: v1::PhysicalPlan,
    pub input: Input,
    pub window: Window,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Input {
    Tree {
        input: v3::Input,
    },
    Shared {
        input: v4::Input,
        #[serde(deserialize_with = "v4::binding_map")]
        bindings: std::collections::BTreeMap<u32, v4::Input>,
    },
}
impl Input {
    fn encode(input: &RelInput) -> Result<Self> {
        if input.contains_shared() {
            let (input, bindings) = v4::encode_input(input)?;
            Ok(Self::Shared { input, bindings })
        } else {
            Ok(Self::Tree {
                input: v3::Input::encode(input)?,
            })
        }
    }
    fn decode(self) -> Result<RelInput> {
        match self {
            Self::Tree { input } => input.decode(),
            Self::Shared { input, bindings } => v4::decode_input(input, bindings),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Window {
    pub time_index: usize,
    pub size_ms: i64,
    pub offset_ms: i64,
    pub kind: Kind,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Kind {
    Tumble,
    Hop { slide_ms: i64 },
    Cumulate { step_ms: i64 },
}
impl From<&WindowSpec> for Window {
    fn from(w: &WindowSpec) -> Self {
        Self {
            time_index: w.time_index,
            size_ms: w.size_ms,
            offset_ms: w.offset_ms,
            kind: match w.kind {
                WindowKind::Tumble => Kind::Tumble,
                WindowKind::Hop { slide_ms } => Kind::Hop { slide_ms },
                WindowKind::Cumulate { step_ms } => Kind::Cumulate { step_ms },
            },
        }
    }
}
impl Window {
    fn decode(self) -> WindowSpec {
        WindowSpec {
            time_index: self.time_index,
            size_ms: self.size_ms,
            offset_ms: self.offset_ms,
            kind: match self.kind {
                Kind::Tumble => WindowKind::Tumble,
                Kind::Hop { slide_ms } => WindowKind::Hop { slide_ms },
                Kind::Cumulate { step_ms } => WindowKind::Cumulate { step_ms },
            },
        }
    }
}
fn validate(p: &lume_core::PhysicalPlan) -> Result<()> {
    let SourcePlan::Relational(input) = &p.source else {
        return Err(Error::validation("Plan7 requires relational input"));
    };
    let w = p
        .window
        .as_ref()
        .ok_or_else(|| Error::validation("Plan7 requires a root window"))?;
    w.validate()?;
    input.validate()?;
    if p.mode == ExecutionMode::Streaming {
        v6::validate_input(input)?;
    }
    let schema = p.source.schema();
    if p.mode == ExecutionMode::Auto
        || p.mode != input.execution_mode()?
        || p.boundedness != input.boundedness()?
        || (p.mode == ExecutionMode::Batch && p.boundedness != Boundedness::Bounded)
        || (p.mode == ExecutionMode::Streaming && (p.distinct || !p.order_by.is_empty()))
        || p.changelog != ChangelogMode::Append
        || p.aggregate
            != (!p.group_by.is_empty() || p.projection.iter().any(|e| e.expr.aggregate()))
        || p.mode == ExecutionMode::Streaming && p.aggregate && p.limit.is_some()
        || p.filter.as_ref().is_some_and(Expr::aggregate)
        || p.group_by.iter().any(Expr::aggregate)
        || p.projection.len() != p.output_schema.len()
        || p.input_schema.len() != schema.len() + 3
        || !p.input_schema.starts_with(&schema)
        || p.mode == ExecutionMode::Streaming
            && !p.source.rowtime_columns()?.contains(&w.time_index)
        || !matches!(
            schema.get(w.time_index).map(|f| &f.data_type),
            Some(LogicalType::Timestamp {
                precision: 0..=3,
                local_timezone: false
            })
        )
    {
        return Err(Error::validation(
            "invalid relational event-time window kernel",
        ));
    }
    for (name, f) in ["window_start", "window_end", "window_time"]
        .iter()
        .zip(&p.input_schema[schema.len()..])
    {
        if f.name != *name
            || f.nullable
            || f.computed.is_some()
            || f.data_type
                != (LogicalType::Timestamp {
                    precision: 3,
                    local_timezone: false,
                })
        {
            return Err(Error::validation("invalid relational window output fields"));
        }
    }
    for (expr, field) in p.projection.iter().zip(&p.output_schema) {
        if lume_application::infer(&expr.expr, &p.input_schema)? != field.data_type {
            return Err(Error::validation(
                "relational window projection type mismatch",
            ));
        }
    }
    for e in p.filter.iter().chain(p.having.iter()) {
        if lume_application::infer(e, &p.input_schema)? != LogicalType::Boolean {
            return Err(Error::validation(
                "relational window predicate must be BOOLEAN",
            ));
        }
    }
    for e in &p.group_by {
        lume_application::infer(e, &p.input_schema)?;
    }
    for e in &p.order_by {
        lume_application::infer(&e.expr, &p.output_schema)?;
    }
    Ok(())
}
impl PhysicalPlan {
    pub fn encode(p: &lume_core::PhysicalPlan) -> Result<Self> {
        validate(p)?;
        let SourcePlan::Relational(input) = &p.source else {
            unreachable!()
        };
        let mut kernel = p.clone();
        kernel.source = SourcePlan::Singleton;
        kernel.window = None;
        Ok(Self {
            wire_version: 7,
            kernel: (&kernel).try_into()?,
            input: Input::encode(input)?,
            window: p.window.as_ref().unwrap().into(),
        })
    }
    pub fn decode(self) -> Result<lume_core::PhysicalPlan> {
        if self.wire_version != 7
            || self.kernel.window.is_some()
            || !matches!(self.kernel.source, v1::SourcePlan::Singleton)
        {
            return Err(Error::validation("invalid Plan7 event-time envelope"));
        }
        let mut p: lume_core::PhysicalPlan = self.kernel.into();
        p.source = SourcePlan::Relational(Box::new(self.input.decode()?));
        p.window = Some(self.window.decode());
        validate(&p)?;
        Ok(p)
    }
}
