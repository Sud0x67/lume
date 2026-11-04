//! Job-wide shared definitions. References do not repeat serialized producers.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhysicalPlan {
    pub wire_version: u32,
    pub kernel: Kernel,
    #[serde(deserialize_with = "binding_map")]
    pub bindings: BTreeMap<u32, Input>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Kernel {
    pub plan: Plan,
    pub input: Option<Box<Input>>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Input {
    pub schema: v1::Schema,
    pub kind: Kind,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Kind {
    Shared {
        binding: u32,
    },
    Kernel {
        kernel: Box<Kernel>,
        qualifier: Option<String>,
        columns: Vec<usize>,
    },
    Join {
        left: Box<Input>,
        right: Box<Input>,
        kind: super::v2::Join,
        condition: Option<v1::Expr>,
    },
    UnionAll {
        left: Box<Input>,
        right: Box<Input>,
    },
}
#[derive(Default)]
struct Encoder {
    bindings: BTreeMap<u32, Input>,
    active: BTreeSet<u32>,
}
impl Encoder {
    fn kernel(&mut self, p: &lume_core::PhysicalPlan) -> Result<Kernel> {
        let mut kernel = p.clone();
        let input = if let SourcePlan::Relational(n) = &p.source {
            kernel.source = SourcePlan::Singleton;
            Some(Box::new(self.input(n)?))
        } else {
            None
        };
        Ok(Kernel {
            plan: (&kernel).try_into()?,
            input,
        })
    }
    fn input(&mut self, n: &RelInput) -> Result<Input> {
        let kind = match &n.kind {
            RelInputKind::Shared { binding, input } => {
                if !self.bindings.contains_key(binding) {
                    if !self.active.insert(*binding) {
                        return Err(Error::validation("cyclic shared binding"));
                    }
                    let body = self.input(input)?;
                    self.active.remove(binding);
                    self.bindings.insert(*binding, body);
                }
                Kind::Shared { binding: *binding }
            }
            RelInputKind::Kernel {
                plan,
                qualifier,
                columns,
            } => Kind::Kernel {
                kernel: Box::new(self.kernel(plan)?),
                qualifier: qualifier.clone(),
                columns: columns.clone(),
            },
            RelInputKind::UnionAll { left, right } => Kind::UnionAll {
                left: Box::new(self.input(left)?),
                right: Box::new(self.input(right)?),
            },
            RelInputKind::Join {
                left,
                right,
                kind,
                condition,
            } => Kind::Join {
                left: Box::new(self.input(left)?),
                right: Box::new(self.input(right)?),
                kind: match kind {
                    JoinKind::Inner => v2::Join::Inner,
                    JoinKind::Left => v2::Join::Left,
                    JoinKind::Right => v2::Join::Right,
                    JoinKind::Full => v2::Join::Full,
                    JoinKind::Cross => v2::Join::Cross,
                },
                condition: condition.as_ref().map(Into::into),
            },
        };
        Ok(Input {
            schema: n.schema.iter().map(Into::into).collect(),
            kind,
        })
    }
}
struct Decoder {
    bindings: BTreeMap<u32, Input>,
    cache: BTreeMap<u32, RelInput>,
    active: BTreeSet<u32>,
    used: BTreeSet<u32>,
    depth: usize,
    nodes: usize,
}
impl Decoder {
    fn kernel(&mut self, k: Kernel) -> Result<lume_core::PhysicalPlan> {
        if !matches!(k.plan, Plan::V1(_) | Plan::V5(_)) {
            return Err(Error::validation(
                "shared kernel contains an invalid nested envelope",
            ));
        }
        let mut plan: lume_core::PhysicalPlan = k.plan.decode()?;
        if let Some(input) = k.input {
            if !matches!(plan.source, SourcePlan::Singleton) {
                return Err(Error::validation(
                    "shared kernel requires explicit relational marker",
                ));
            }
            let input = self.input(*input)?;
            if plan.input_schema != input.schema {
                return Err(Error::validation("shared kernel schema mismatch"));
            }
            plan.source = SourcePlan::Relational(Box::new(input));
        }
        Ok(plan)
    }
    fn binding(&mut self, id: u32) -> Result<RelInput> {
        self.used.insert(id);
        if let Some(n) = self.cache.get(&id) {
            return Ok(n.clone());
        }
        if !self.active.insert(id) {
            return Err(Error::validation("cyclic shared definition registry"));
        }
        let body = self
            .bindings
            .get(&id)
            .cloned()
            .ok_or_else(|| Error::validation("missing shared definition"))?;
        let decoded = self.input(body)?;
        self.active.remove(&id);
        self.cache.insert(id, decoded.clone());
        Ok(decoded)
    }
    fn input(&mut self, n: Input) -> Result<RelInput> {
        self.depth += 1;
        self.nodes += 1;
        if self.depth > 32 || self.nodes > 4096 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "shared wire graph exceeds limits",
            ));
        }
        let kind = match n.kind {
            Kind::Shared { binding } => RelInputKind::Shared {
                binding,
                input: Box::new(self.binding(binding)?),
            },
            Kind::Kernel {
                kernel,
                qualifier,
                columns,
            } => RelInputKind::Kernel {
                plan: Box::new(self.kernel(*kernel)?),
                qualifier,
                columns,
            },
            Kind::UnionAll { left, right } => RelInputKind::UnionAll {
                left: Box::new(self.input(*left)?),
                right: Box::new(self.input(*right)?),
            },
            Kind::Join {
                left,
                right,
                kind,
                condition,
            } => RelInputKind::Join {
                left: Box::new(self.input(*left)?),
                right: Box::new(self.input(*right)?),
                kind: match kind {
                    v2::Join::Inner => JoinKind::Inner,
                    v2::Join::Left => JoinKind::Left,
                    v2::Join::Right => JoinKind::Right,
                    v2::Join::Full => JoinKind::Full,
                    v2::Join::Cross => JoinKind::Cross,
                },
                condition: condition.map(Into::into),
            },
        };
        self.depth -= 1;
        let input = RelInput {
            schema: n.schema.into_iter().map(Into::into).collect(),
            kind,
        };
        input.validate()?;
        Ok(input)
    }
}
impl PhysicalPlan {
    pub fn encode(plan: &lume_core::PhysicalPlan) -> Result<Self> {
        let mut e = Encoder::default();
        let kernel = e.kernel(plan)?;
        Ok(Self {
            wire_version: 4,
            kernel,
            bindings: e.bindings,
        })
    }
    pub fn decode(self) -> Result<lume_core::PhysicalPlan> {
        if self.wire_version != 4 || self.bindings.is_empty() || self.bindings.len() > 256 {
            return Err(Error::validation("invalid shared plan registry"));
        }
        let mut d = Decoder {
            bindings: self.bindings,
            cache: BTreeMap::new(),
            active: BTreeSet::new(),
            used: BTreeSet::new(),
            depth: 0,
            nodes: 0,
        };
        let plan = d.kernel(self.kernel)?;
        if !plan.contains_shared() || d.used.len() != d.bindings.len() {
            return Err(Error::validation(
                "unused shared definitions or missing shared topology",
            ));
        }
        if let SourcePlan::Relational(input) = &plan.source {
            input.validate()?;
        } else {
            return Err(Error::validation("shared root requires relational input"));
        }
        validate_relational(&plan)?;
        Ok(plan)
    }
}

pub(super) fn binding_map<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<BTreeMap<u32, Input>, D::Error> {
    struct Unique;
    impl<'de> serde::de::Visitor<'de> for Unique {
        type Value = BTreeMap<u32, Input>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "unique shared binding identifiers")
        }
        fn visit_map<M: serde::de::MapAccess<'de>>(
            self,
            mut map: M,
        ) -> std::result::Result<Self::Value, M::Error> {
            let mut out = BTreeMap::new();
            while let Some((id, input)) = map.next_entry()? {
                if out.insert(id, input).is_some() {
                    return Err(serde::de::Error::custom(
                        "duplicate shared binding identifier",
                    ));
                }
            }
            Ok(out)
        }
    }
    d.deserialize_map(Unique)
}

// Explicit input registry reuse for newer outer kernels; legacy Plan4 encoding
// and root restrictions are unchanged.
pub(super) fn encode_input(input: &RelInput) -> Result<(Input, BTreeMap<u32, Input>)> {
    let mut e = Encoder::default();
    let root = e.input(input)?;
    Ok((root, e.bindings))
}
pub(super) fn decode_input(input: Input, bindings: BTreeMap<u32, Input>) -> Result<RelInput> {
    if bindings.is_empty() || bindings.len() > 256 {
        return Err(Error::validation("invalid input registry"));
    }
    let mut d = Decoder {
        bindings,
        cache: BTreeMap::new(),
        active: BTreeSet::new(),
        used: BTreeSet::new(),
        depth: 0,
        nodes: 0,
    };
    let input = d.input(input)?;
    if d.used.len() != d.bindings.len() {
        return Err(Error::validation("unused input bindings"));
    }
    Ok(input)
}
