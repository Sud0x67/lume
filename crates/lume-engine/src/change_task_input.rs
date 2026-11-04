//! Raw append Source adapters for one changing-relation Compute task.
//! A coordinated adapter owns its barriers and exposes the complete raw cut;
//! the relation task owns when that cut may be durably acknowledged.
use crate::{
    change_task_sources::{Poll, Sources},
    source::{InputPoll, SourceState},
    stream_state::StreamCut,
    task_input::TaskInput,
};
use lume_application::*;
use lume_core::*;
use std::{path::Path, time::Duration};

pub(crate) enum TaskSources {
    Local(Sources),
    Coordinated(Box<dyn TaskInput>),
}
impl TaskSources {
    pub fn open(
        graph: &ChangeGraph,
        config: &SessionConfig,
        directory: &Path,
        control: &dyn ExecutionControl,
        saved: Option<&StreamCut>,
        input: Option<Box<dyn TaskInput>>,
    ) -> Result<Self> {
        let Some(mut input) = input else {
            return Sources::open(graph, config, directory, control, saved).map(Self::Local);
        };
        if !input.coordinates_checkpoints()
            || input.checkpoint_participants() != graph.ports.len() + 1
        {
            return Err(Error::validation(
                "change input needs a complete coordinated Source vector",
            ));
        }
        let expected = saved.map(|c| SourceState {
            offset: c.rows,
            files: vec![],
            kafka: None,
        });
        input.initialize(expected.as_ref())?;
        let source = Self::Coordinated(input);
        let cut = source.cut()?;
        let differs = saved
            .map(|old| -> Result<bool> {
                Ok(
                    serde_json::to_vec(old).map_err(|e| Error::validation(e.to_string()))?
                        != serde_json::to_vec(&cut)
                            .map_err(|e| Error::validation(e.to_string()))?,
                )
            })
            .transpose()?
            .unwrap_or(false);
        if !source.initialized()
            || cut.version != 1
            || cut.cursor >= graph.ports.len()
            || cut.inputs.len() != graph.ports.len()
            || differs
            || cut.rows != cut.input_rows
            || cut.inputs.iter().zip(&graph.ports).any(|(s, p)| {
                s.path != p.path
                    || s.state.offset != s.delivered
                    || s.max_event.is_some()
                    || s.watermark.is_some()
            })
            || cut
                .inputs
                .iter()
                .try_fold(0u64, |n, s| n.checked_add(s.delivered))
                != Some(cut.rows)
        {
            return Err(Error::validation(
                "initialized change input differs from the decided Source cut",
            ));
        }
        Ok(source)
    }
    fn initialized(&self) -> bool {
        match self {
            Self::Local(_) => true,
            Self::Coordinated(i) => i.initialized(),
        }
    }
    pub fn coordinated(&self) -> bool {
        matches!(self, Self::Coordinated(_))
    }
    pub fn cut(&self) -> Result<StreamCut> {
        match self {
            Self::Local(s) => Ok(s.cut()),
            Self::Coordinated(i) => i
                .stream_cut()
                .ok_or_else(|| Error::validation("change input lost its Source vector")),
        }
    }
    pub fn poll(&mut self) -> Result<Poll> {
        match self {
            Self::Local(s) => s.poll(),
            Self::Coordinated(i) => match i.poll()? {
                InputPoll::Batch(batch) => Ok(Poll::Batch {
                    port: i.source_channel().ok_or_else(|| {
                        Error::validation("change input batch has no Source port")
                    })?,
                    batch,
                }),
                InputPoll::Idle => Ok(Poll::Idle),
                InputPoll::End => Ok(Poll::Complete),
            },
        }
    }
    pub fn delivered(&mut self, port: usize, sequence: u64) -> Result<()> {
        match self {
            Self::Local(s) => s.delivered(port, sequence),
            Self::Coordinated(_) => {
                if self
                    .cut()?
                    .inputs
                    .get(port)
                    .is_none_or(|p| sequence > p.delivered)
                {
                    return Err(Error::validation(
                        "relation advanced beyond its received raw batch",
                    ));
                }
            }
        }
        Ok(())
    }
    pub fn command(&mut self, control: &dyn ExecutionControl) -> Option<SnapshotCommand> {
        match self {
            Self::Local(_) => control.snapshot_command(),
            Self::Coordinated(i) => i.snapshot_command(),
        }
    }
    pub fn validate_cut(&self, kind: SnapshotKind, id: u64) -> Result<()> {
        if let Self::Coordinated(i) = self {
            i.snapshot_cut(kind)?;
            if kind != SnapshotKind::Final && i.checkpoint_epoch() != Some(id) {
                return Err(Error::validation(
                    "change task decision differs from the global input epoch",
                ));
            }
        }
        Ok(())
    }
    pub fn completed(
        &mut self,
        command: &SnapshotCommand,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        match self {
            Self::Local(_) => {
                control.snapshot_completed(command);
                Ok(())
            }
            Self::Coordinated(i) => i.snapshot_completed(command),
        }
    }
    pub fn resume(&mut self) -> Result<()> {
        match self {
            Self::Local(_) => Ok(()),
            Self::Coordinated(i) => i.resume_after_restore(),
        }
    }
    pub fn delay(&self) -> Duration {
        match self {
            Self::Local(s) => s.delay(),
            Self::Coordinated(i) => i.delay(0),
        }
    }
}
