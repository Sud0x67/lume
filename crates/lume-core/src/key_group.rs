//! Stable state shards. Changing worker parallelism moves whole key groups,
//! never changes the group selected by a logical key.
use crate::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyGroupLayout {
    pub version: u32,
    pub groups: u16,
    pub parallelism: u16,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyGroupRange {
    pub first: u16,
    pub last: u16,
}
/// Attempt-local owner stream ordering is separate from the persistent group
/// input/output cursors. A new transport attempt restarts only `sequence`.
#[derive(Clone, Debug)]
pub struct KeyedInput {
    pub sequence: u64,
    pub group: u16,
    pub source_port: usize,
    pub group_sequence: u64,
    pub change: Change,
}
#[derive(Clone, Debug)]
pub struct KeyedOutput {
    pub sequence: u64,
    pub group: u16,
    pub group_sequence: u64,
    pub change: Change,
}
impl KeyGroupLayout {
    pub fn new(groups: u16, parallelism: u16) -> Result<Self> {
        let layout = Self {
            version: 1,
            groups,
            parallelism,
        };
        layout.validate()?;
        Ok(layout)
    }
    pub fn validate(self) -> Result<()> {
        if self.version != 1
            || self.groups == 0
            || self.groups > 32768
            || self.parallelism == 0
            || self.parallelism > self.groups
        {
            return Err(Error::validation(
                "key groups require routing1 and 1 <= parallelism <= groups <= 32768",
            ));
        }
        Ok(())
    }
    pub fn owner(self, group: u16) -> Result<u16> {
        self.validate()?;
        if group >= self.groups {
            return Err(Error::validation("unknown key group"));
        }
        Ok((u32::from(group) * u32::from(self.parallelism) / u32::from(self.groups)) as u16)
    }
    pub fn range(self, owner: u16) -> Result<KeyGroupRange> {
        self.validate()?;
        if owner >= self.parallelism {
            return Err(Error::validation("unknown key group owner"));
        }
        let p = u32::from(self.parallelism);
        let n = u32::from(self.groups);
        Ok(KeyGroupRange {
            first: (u32::from(owner) * n).div_ceil(p) as u16,
            last: ((u32::from(owner + 1) * n).div_ceil(p) - 1) as u16,
        })
    }
    /// FNV-1a over framed SQL equality keys. This is a new routing domain;
    /// existing batch/DISTINCT hashes retain their original interpretation.
    pub fn key_group(self, values: &[Value]) -> Result<u16> {
        self.validate()?;
        if values.is_empty() || values.len() > 64 {
            return Err(Error::validation(
                "key-group routing needs 1..64 key values",
            ));
        }
        let mut hash = 0xcbf29ce484222325u64;
        let mut add = |bytes: &[u8]| {
            for b in bytes {
                hash ^= u64::from(*b);
                hash = hash.wrapping_mul(0x100000001b3);
            }
        };
        add(b"lume-key-group-v1");
        add(&(values.len() as u64).to_le_bytes());
        for value in values {
            let key = match value {
                Value::Float(n) if !n.is_finite() => {
                    return Err(Error::validation("key-group DOUBLE must be finite"));
                }
                Value::Float(n) if *n == 0.0 => Value::Float(0.0).key(),
                v => v.key(),
            };
            add(&(key.len() as u64).to_le_bytes());
            add(key.as_bytes());
        }
        Ok((hash % u64::from(self.groups)) as u16)
    }
}

/// A stateless prefix is evaluated before redistribution, so filtered rows do
/// not evaluate later expressions and UNION inputs can merge into one port.
#[derive(Clone, Debug, PartialEq)]
pub struct KeyedInputRoute {
    pub input: usize,
    pub transforms: Vec<StreamTransform>,
    pub keys: Vec<Expr>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct KeyedChangeStage {
    pub layout: KeyGroupLayout,
    pub keyed: bool,
    pub original: ChangeProgram,
    pub program: ChangeProgram,
    pub routes: Vec<KeyedInputRoute>,
}
impl KeyedChangeStage {
    pub fn compile(stage: &ChangeStage, requested: KeyGroupLayout) -> Result<Self> {
        requested.validate()?;
        let original = &stage.program;
        original.validate()?;
        let stateful = original
            .nodes
            .iter()
            .enumerate()
            .filter_map(|(i, n)| {
                matches!(n.op, ChangeOp::Join { .. } | ChangeOp::Aggregate { .. }).then_some(i)
            })
            .collect::<Vec<_>>();
        let singleton = || Self {
            layout: KeyGroupLayout {
                parallelism: 1,
                ..requested
            },
            keyed: false,
            original: original.clone(),
            program: original.clone(),
            routes: original
                .ports
                .iter()
                .enumerate()
                .map(|(input, _)| KeyedInputRoute {
                    input,
                    transforms: vec![],
                    keys: vec![],
                })
                .collect(),
        };
        let [stateful] = stateful.as_slice() else {
            return Ok(singleton());
        };
        let stateful = *stateful;
        let node = &original.nodes[stateful];
        let entries = node.op.inputs();
        let keys = match &node.op {
            ChangeOp::Aggregate { kernel, .. } if !kernel.group_by.is_empty() => {
                vec![kernel.group_by.clone()]
            }
            ChangeOp::Join {
                left,
                right,
                condition,
                ..
            } => {
                let pairs = join_equi_keys(
                    condition.as_ref(),
                    &original.nodes[*left].schema,
                    &original.nodes[*right].schema,
                );
                if pairs.is_empty() {
                    return Ok(singleton());
                }
                vec![
                    pairs.iter().map(|(l, _)| Expr::InputRef(*l)).collect(),
                    pairs.iter().map(|(_, r)| Expr::InputRef(*r)).collect(),
                ]
            }
            _ => return Ok(singleton()),
        };
        if keys.iter().any(|k| k.len() > 64) {
            return Err(Error::validation("too many keyed expressions"));
        }
        let modes = original.changelogs()?;
        let mut parents = vec![None; original.nodes.len()];
        for (id, node) in original.nodes.iter().enumerate() {
            for input in node.op.inputs() {
                parents[input] = Some(id);
            }
        }
        let mut routes = vec![];
        for port in &original.ports {
            let mut at = port.node;
            let mut transforms = vec![];
            while !entries.contains(&at) {
                let next = parents[at].ok_or_else(|| {
                    Error::validation("keyed prefix does not reach stateful input")
                })?;
                match &original.nodes[next].op {
                    ChangeOp::Map { transform, .. } => transforms.push(transform.clone()),
                    ChangeOp::Union { .. } => {}
                    _ => {
                        return Err(Error::validation(
                            "keyed prefix contains another stateful operator",
                        ));
                    }
                }
                at = next;
            }
            let input = entries.iter().position(|id| *id == at).unwrap();
            routes.push(KeyedInputRoute {
                input,
                transforms,
                keys: keys[input].clone(),
            });
        }
        let mut program = ChangeProgram {
            nodes: vec![],
            ports: vec![],
            root: 0,
        };
        for (input, entry) in entries.iter().enumerate() {
            program.nodes.push(ChangeNode {
                schema: original.nodes[*entry].schema.clone(),
                op: ChangeOp::Source { port: input },
            });
            program.ports.push(ChangeInputPort {
                node: input,
                mode: modes[*entry].clone(),
            });
        }
        let op = match &node.op {
            ChangeOp::Aggregate { kernel, .. } => ChangeOp::Aggregate {
                input: 0,
                kernel: kernel.clone(),
            },
            ChangeOp::Join {
                kind, condition, ..
            } => ChangeOp::Join {
                left: 0,
                right: 1,
                kind: *kind,
                condition: condition.clone(),
            },
            _ => unreachable!(),
        };
        program.root = program.nodes.len();
        program.nodes.push(ChangeNode {
            schema: node.schema.clone(),
            op,
        });
        let mut at = stateful;
        while let Some(next) = parents[at] {
            let ChangeOp::Map { transform, .. } = &original.nodes[next].op else {
                return Ok(singleton());
            };
            let id = program.nodes.len();
            program.nodes.push(ChangeNode {
                schema: original.nodes[next].schema.clone(),
                op: ChangeOp::Map {
                    input: program.root,
                    transform: transform.clone(),
                },
            });
            program.root = id;
            at = next;
        }
        program.validate()?;
        Ok(Self {
            layout: requested,
            keyed: true,
            original: original.clone(),
            program,
            routes,
        })
    }
}
