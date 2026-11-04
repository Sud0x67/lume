//! Connector-free change programs and canonical stateful stage boundaries.
use crate::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq)]
pub struct ChangeInputPort {
    pub node: usize,
    pub mode: ChangelogMode,
}
#[derive(Clone, Debug, PartialEq)]
pub struct ChangeProgram {
    pub nodes: Vec<ChangeNode>,
    pub ports: Vec<ChangeInputPort>,
    pub root: usize,
}
impl ChangeGraph {
    pub fn program(&self) -> ChangeProgram {
        ChangeProgram {
            nodes: self.nodes.clone(),
            root: self.root,
            ports: self
                .ports
                .iter()
                .map(|p| ChangeInputPort {
                    node: p.node,
                    mode: p.mode.clone(),
                })
                .collect(),
        }
    }
}
impl ChangeProgram {
    pub fn validate(&self) -> Result<()> {
        if self.nodes.is_empty()
            || self.nodes.len() > 256
            || self.root != self.nodes.len() - 1
            || self.ports.is_empty()
            || self.ports.len() > MAX_STREAM_SOURCES
        {
            return Err(Error::validation("invalid change program shape"));
        }
        let mut parents = vec![0; self.nodes.len()];
        let mut used = vec![false; self.ports.len()];
        for (id, node) in self.nodes.iter().enumerate() {
            if node.schema.len() > 4096 {
                return Err(Error::validation("change program schema is too wide"));
            }
            for input in node.op.inputs() {
                if input >= id {
                    return Err(Error::validation("change program is not postorder"));
                }
                parents[input] += 1;
            }
            if let ChangeOp::Source { port } = node.op {
                let p = self
                    .ports
                    .get(port)
                    .ok_or_else(|| Error::validation("unknown program input"))?;
                if std::mem::replace(&mut used[port], true)
                    || p.node != id
                    || matches!(p.mode, ChangelogMode::Upsert(_))
                {
                    return Err(Error::validation("invalid program input binding"));
                }
            }
        }
        if used.contains(&false)
            || parents[..self.root].iter().any(|n| *n != 1)
            || parents[self.root] != 0
        {
            return Err(Error::validation(
                "change program contains sharing or unreachable nodes/ports",
            ));
        }
        Ok(())
    }
    pub fn changelogs(&self) -> Result<Vec<ChangelogMode>> {
        self.validate()?;
        let mut modes: Vec<ChangelogMode> = vec![];
        for node in &self.nodes {
            let mode = match &node.op {
                ChangeOp::Source { port } => self.ports[*port].mode.clone(),
                ChangeOp::Map { input, .. } => modes[*input].clone(),
                ChangeOp::Aggregate { .. } => ChangelogMode::Retract,
                ChangeOp::Union { left, right } => merge(&modes[*left], &modes[*right]),
                ChangeOp::Join {
                    left, right, kind, ..
                } => {
                    if matches!(kind, JoinKind::Inner | JoinKind::Cross) {
                        merge(&modes[*left], &modes[*right])
                    } else {
                        ChangelogMode::Retract
                    }
                }
            };
            modes.push(mode);
        }
        Ok(modes)
    }
}
fn merge(a: &ChangelogMode, b: &ChangelogMode) -> ChangelogMode {
    if a == &ChangelogMode::Append && b == &ChangelogMode::Append {
        ChangelogMode::Append
    } else {
        ChangelogMode::Retract
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangeStageInput {
    Source(usize),
    Stage(usize),
}
#[derive(Clone, Debug, PartialEq)]
pub struct ChangeStage {
    pub id: usize,
    pub global_root: usize,
    /// One global node per local program node. Input proxies do not own it.
    pub global_nodes: Vec<usize>,
    pub owned: Vec<usize>,
    pub inputs: Vec<ChangeStageInput>,
    pub program: ChangeProgram,
}
#[derive(Clone, Debug, PartialEq)]
pub struct ChangeStages {
    pub stages: Vec<ChangeStage>,
    pub root: usize,
}
impl ChangeStages {
    pub fn compile(graph: &ChangeGraph) -> Result<Self> {
        graph.validate()?;
        let modes = graph.program().changelogs()?;
        let mut parents = vec![None; graph.nodes.len()];
        for (id, node) in graph.nodes.iter().enumerate() {
            for input in node.op.inputs() {
                parents[input] = Some(id);
            }
        }
        let mut roots = BTreeSet::from([graph.root]);
        for (id, node) in graph.nodes.iter().enumerate() {
            if matches!(node.op, ChangeOp::Join { .. } | ChangeOp::Aggregate { .. }) {
                let mut root = id;
                while let Some(parent) = parents[root] {
                    if !matches!(graph.nodes[parent].op, ChangeOp::Map { .. }) {
                        break;
                    }
                    root = parent;
                }
                roots.insert(root);
            }
        }
        let indices: BTreeMap<_, _> = roots.iter().enumerate().map(|(i, n)| (*n, i)).collect();
        let mut stages = vec![];
        for &root in &roots {
            let mut build = Builder {
                graph,
                modes: &modes,
                roots: &indices,
                stage: ChangeStage {
                    id: indices[&root],
                    global_root: root,
                    global_nodes: vec![],
                    owned: vec![],
                    inputs: vec![],
                    program: ChangeProgram {
                        nodes: vec![],
                        ports: vec![],
                        root: 0,
                    },
                },
            };
            let local = build.visit(root)?;
            build.stage.program.root = local;
            build.stage.program.validate()?;
            stages.push(build.stage);
        }
        let result = Self {
            root: stages.len() - 1,
            stages,
        };
        // Ownership is total and unique for every executable operator. External
        // source nodes belong to reader tasks, and are always input proxies.
        let actual: Vec<_> = result
            .stages
            .iter()
            .flat_map(|s| s.owned.iter().copied())
            .collect();
        let unique: BTreeSet<_> = actual.iter().copied().collect();
        let expected: BTreeSet<_> = graph
            .nodes
            .iter()
            .enumerate()
            .filter_map(|(i, n)| (!matches!(n.op, ChangeOp::Source { .. })).then_some(i))
            .collect();
        if unique != expected || unique.len() != actual.len() {
            return Err(Error::validation(
                "stage compiler lost or duplicated an operator",
            ));
        }
        Ok(result)
    }
}
struct Builder<'a> {
    graph: &'a ChangeGraph,
    modes: &'a [ChangelogMode],
    roots: &'a BTreeMap<usize, usize>,
    stage: ChangeStage,
}
impl Builder<'_> {
    fn input(&mut self, global: usize, origin: ChangeStageInput) -> usize {
        let port = self.stage.inputs.len();
        let node = self.stage.program.nodes.len();
        self.stage.program.ports.push(ChangeInputPort {
            node,
            mode: self.modes[global].clone(),
        });
        self.stage.inputs.push(origin);
        self.push(global, ChangeOp::Source { port })
    }
    fn push(&mut self, global: usize, op: ChangeOp) -> usize {
        let id = self.stage.program.nodes.len();
        self.stage.program.nodes.push(ChangeNode {
            schema: self.graph.nodes[global].schema.clone(),
            op,
        });
        self.stage.global_nodes.push(global);
        id
    }
    fn visit(&mut self, global: usize) -> Result<usize> {
        if global != self.stage.global_root
            && let Some(stage) = self.roots.get(&global)
        {
            if *stage >= self.stage.id {
                return Err(Error::validation("stage edge is not postorder"));
            }
            return Ok(self.input(global, ChangeStageInput::Stage(*stage)));
        }
        let op = match self.graph.nodes[global].op.clone() {
            ChangeOp::Source { port } => {
                return Ok(self.input(global, ChangeStageInput::Source(port)));
            }
            ChangeOp::Map { input, transform } => ChangeOp::Map {
                input: self.visit(input)?,
                transform,
            },
            ChangeOp::Union { left, right } => ChangeOp::Union {
                left: self.visit(left)?,
                right: self.visit(right)?,
            },
            ChangeOp::Join {
                left,
                right,
                kind,
                condition,
            } => ChangeOp::Join {
                left: self.visit(left)?,
                right: self.visit(right)?,
                kind,
                condition,
            },
            ChangeOp::Aggregate { input, kernel } => ChangeOp::Aggregate {
                input: self.visit(input)?,
                kernel,
            },
        };
        self.stage.owned.push(global);
        Ok(self.push(global, op))
    }
}
