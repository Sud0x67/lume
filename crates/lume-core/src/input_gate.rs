//! Ordered multi-input progress and aligned cuts. No transport or clock lives
//! here; an adapter holds each blocked channel and supplies its Source state.
use crate::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BarrierPurpose {
    Checkpoint,
    Savepoint,
    Stop,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InputBarrier {
    pub epoch: u64,
    pub purpose: BarrierPurpose,
    pub correlation_id: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InputEventKind {
    Ready,
    Data,
    Progress,
    TransitionEnd,
    Idle,
    End,
    Barrier(InputBarrier),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InputEvent {
    pub sequence: u64,
    pub record_position: u64,
    pub rows: u64,
    pub batch_last: bool,
    pub watermark: Option<i64>,
    pub kind: InputEventKind,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InputChannelCut {
    pub channel: u32,
    pub sequence: u64,
    pub record_position: u64,
    pub watermark: Option<i64>,
    pub ended: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AlignedInputCut {
    pub barrier: InputBarrier,
    pub inputs: Vec<InputChannelCut>,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InputProgress {
    pub watermark: Option<i64>,
    pub idle: bool,
    pub ended: bool,
}
/// Raw Source fragments repeat the original batch end; Compute changes advance
/// by each delivered fragment because a stateful transition may stream outputs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum InputPositionKind {
    #[default]
    SourceBatchEnd,
    Changes,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Channel {
    position_kind: InputPositionKind,
    ready: bool,
    sequence: u64,
    position: u64,
    consumed: u64,
    batch_open: bool,
    watermark: Option<i64>,
    watermark_aligned: bool,
    idle: bool,
    ended: bool,
    held: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InputGate {
    channels: BTreeMap<u32, Channel>,
    barrier: Option<InputBarrier>,
    last_epoch: u64,
    progress: InputProgress,
    failed: bool,
}
impl InputGate {
    pub const MAX_CHANNELS: usize = 4096;
    pub fn new(channels: &[u32]) -> Result<Self> {
        Self::resume(channels, 0)
    }
    /// A new attempt resumes the durable global epoch floor, never the previous
    /// attempt's transport sequence. Legacy attempt-local gates use new().
    pub fn resume(channels: &[u32], last_epoch: u64) -> Result<Self> {
        if channels.is_empty() || channels.len() > Self::MAX_CHANNELS {
            return Err(Error::validation("input gate requires 1..4096 channels"));
        }
        let states = channels
            .iter()
            .map(|id| {
                (
                    *id,
                    Channel {
                        watermark_aligned: true,
                        ..Channel::default()
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        if states.len() != channels.len() {
            return Err(Error::validation(
                "input gate channel identities must be unique",
            ));
        }
        Ok(Self {
            channels: states,
            barrier: None,
            last_epoch,
            progress: InputProgress::default(),
            failed: false,
        })
    }
    pub fn resume_typed(channels: &[(u32, InputPositionKind)], last_epoch: u64) -> Result<Self> {
        let mut gate = Self::resume(
            &channels.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            last_epoch,
        )?;
        for (id, kind) in channels {
            gate.channels.get_mut(id).unwrap().position_kind = *kind;
        }
        Ok(gate)
    }
    pub fn initialized(&self) -> bool {
        !self.failed && self.channels.values().all(|c| c.ready)
    }
    pub fn progress(&self) -> InputProgress {
        self.progress
    }
    pub fn at_batch_boundary(&self) -> bool {
        self.initialized() && self.channels.values().all(|c| !c.batch_open)
    }
    /// The adapter must not poll a held input: bytes after its Barrier belong
    /// to the next cut. Idle channels still need to deliver the current Barrier.
    pub fn can_poll(&self, channel: u32) -> bool {
        !self.failed
            && self
                .channels
                .get(&channel)
                .is_some_and(|c| !c.ended && !c.held && (!c.ready || self.initialized()))
    }
    pub fn next_epoch(&self) -> Result<u64> {
        self.last_epoch
            .checked_add(1)
            .ok_or_else(|| Error::validation("input Barrier epoch exhausted"))
    }
    pub fn pending_barrier(&self) -> Option<&InputBarrier> {
        self.barrier.as_ref()
    }
    /// Declare the coordinator-owned round before accepting any Source Barrier.
    /// Data before each matching Barrier remains consumable; held inputs cannot
    /// advance. Exact retries are idempotent, conflicting rounds are atomic errors.
    pub fn expect_barrier(&mut self, mark: &InputBarrier) -> Result<()> {
        if !self.initialized() {
            return Err(Error::validation(
                "Barrier round precedes all Source Ready frames",
            ));
        }
        Self::validate_mark(mark)?;
        if let Some(pending) = &self.barrier {
            return if pending == mark {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::Conflict,
                    "overlapping input Barrier round",
                ))
            };
        }
        if mark.epoch != self.next_epoch()? {
            return Err(Error::new(
                ErrorCode::Conflict,
                "unexpected global Barrier epoch",
            ));
        }
        self.barrier = Some(mark.clone());
        Ok(())
    }
    fn validate_mark(mark: &InputBarrier) -> Result<()> {
        if mark.epoch == 0
            || mark
                .correlation_id
                .as_ref()
                .is_some_and(|id| id.is_empty() || id.len() > 256)
        {
            return Err(Error::validation("invalid input Barrier identity"));
        }
        Ok(())
    }
    pub fn aligned(&self) -> bool {
        !self.failed && self.barrier.is_some() && self.channels.values().all(|c| c.ended || c.held)
    }
    fn cuts(&self) -> Vec<InputChannelCut> {
        self.channels
            .iter()
            .map(|(id, c)| InputChannelCut {
                channel: *id,
                sequence: c.sequence,
                record_position: c.position,
                watermark: c.watermark,
                ended: c.ended,
            })
            .collect()
    }
    pub fn initial_cut(&self) -> Result<Vec<InputChannelCut>> {
        if !self.initialized() || self.channels.values().any(|c| c.sequence != 1) {
            return Err(Error::validation(
                "initial input cut requires every Ready before any data",
            ));
        }
        Ok(self.cuts())
    }
    pub fn aligned_cut(&self) -> Result<AlignedInputCut> {
        if !self.aligned() || !self.at_batch_boundary() {
            return Err(Error::validation("input cut is not fully aligned"));
        }
        Ok(AlignedInputCut {
            barrier: self.barrier.clone().unwrap(),
            inputs: self.cuts(),
        })
    }
    /// Invoke only after the complete operator snapshot and submission decision
    /// have succeeded. A failed snapshot retires this attempt instead.
    pub fn complete(&mut self, barrier: &InputBarrier) -> Result<()> {
        if !self.aligned() || self.barrier.as_ref() != Some(barrier) {
            return Err(Error::validation(
                "input Barrier completion does not match the aligned cut",
            ));
        }
        for channel in self.channels.values_mut() {
            channel.held = false;
        }
        self.last_epoch = barrier.epoch;
        self.barrier = None;
        Ok(())
    }
    /// No continuation from a partially failed cut: the owner cancels channels
    /// and restores a new attempt from a previously decided snapshot.
    pub fn fail(&mut self) {
        self.failed = true;
    }

    pub fn accept(&mut self, channel: u32, event: &InputEvent) -> Result<()> {
        if self.failed {
            return Err(Error::new(
                ErrorCode::Conflict,
                "input gate attempt has failed",
            ));
        }
        let previous = self
            .channels
            .get(&channel)
            .ok_or_else(|| Error::validation("unknown input channel"))?;
        if previous.ended
            || previous.held
            || previous.sequence.checked_add(1) != Some(event.sequence)
            || event.record_position < previous.position
        {
            return Err(Error::new(
                ErrorCode::Conflict,
                "input is ended, held, out of order or has regressed",
            ));
        }
        if !matches!(event.kind, InputEventKind::Ready) && (!previous.ready || !self.initialized())
        {
            return Err(Error::validation(
                "input data precedes all Source Ready frames",
            ));
        }
        if matches!(event.kind, InputEventKind::Ready) && previous.ready {
            return Err(Error::validation("duplicate input Ready"));
        }
        if matches!(event.kind, InputEventKind::TransitionEnd)
            && previous.position_kind != InputPositionKind::Changes
        {
            return Err(Error::validation(
                "raw Source cannot close an incremental transition",
            ));
        }
        if !matches!(event.kind, InputEventKind::Data)
            && (!event.batch_last
                || previous.batch_open && !matches!(event.kind, InputEventKind::TransitionEnd))
        {
            return Err(Error::validation(
                "input control event splits an unfinished Source batch",
            ));
        }
        let consumed = if matches!(event.kind, InputEventKind::Data) {
            let consumed = previous
                .consumed
                .checked_add(event.rows)
                .ok_or_else(|| Error::validation("input row count overflow"))?;
            if match previous.position_kind {
                InputPositionKind::SourceBatchEnd => {
                    consumed > event.record_position
                        || (previous.batch_open && event.record_position != previous.position)
                        || (event.batch_last && consumed != event.record_position)
                }
                InputPositionKind::Changes => consumed != event.record_position,
            } {
                return Err(Error::validation(
                    "producer position differs from delivered batch rows",
                ));
            }
            consumed
        } else {
            if event.rows != 0
                || (!matches!(event.kind, InputEventKind::Ready)
                    && event.record_position != previous.position)
            {
                return Err(Error::validation(
                    "input control event advances record position",
                ));
            }
            event.record_position
        };
        if let InputEventKind::Barrier(mark) = &event.kind {
            Self::validate_mark(mark)?;
            if let Some(pending) = &self.barrier {
                if mark != pending {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "overlapping or mismatched input Barrier",
                    ));
                }
            } else if mark.epoch <= self.last_epoch {
                return Err(Error::new(ErrorCode::Conflict, "stale input Barrier epoch"));
            }
        }
        // All validation precedes mutation, including epoch and sequence. An
        // invalid event cannot acknowledge progress or make a partial cut ready.
        let became_inactive =
            !previous.idle && matches!(event.kind, InputEventKind::Idle | InputEventKind::End);
        let watermark_increased = event.batch_last
            && event
                .watermark
                .is_some_and(|w| previous.watermark.is_none_or(|old| w > old));
        let current = self.channels.get_mut(&channel).unwrap();
        current.ready = true;
        current.sequence = event.sequence;
        current.position = event.record_position;
        current.consumed = consumed;
        current.batch_open = !event.batch_last;
        if event.batch_last
            && let Some(w) = event.watermark
        {
            current.watermark = Some(current.watermark.map_or(w, |old| old.max(w)));
        }
        match &event.kind {
            InputEventKind::Idle => {
                current.idle = true;
                current.watermark_aligned = false;
            }
            InputEventKind::Data | InputEventKind::Progress | InputEventKind::TransitionEnd => {
                current.idle = false;
                if !current.watermark_aligned {
                    current.watermark_aligned = self
                        .progress
                        .watermark
                        .is_none_or(|floor| current.watermark.is_some_and(|w| w >= floor));
                }
            }
            InputEventKind::End => current.ended = true,
            InputEventKind::Barrier(mark) => {
                current.held = true;
                self.last_epoch = mark.epoch;
                self.barrier = Some(mark.clone());
            }
            InputEventKind::Ready => {}
        }
        let advance_watermark = (became_inactive && current.watermark == self.progress.watermark)
            || matches!(event.kind, InputEventKind::End)
            || (watermark_increased && !current.idle);
        self.advance_progress(advance_watermark);
        Ok(())
    }
    fn advance_progress(&mut self, advance_watermark: bool) {
        if !self.initialized() {
            return;
        }
        self.progress.ended = self.channels.values().all(|c| c.ended);
        self.progress.idle =
            !self.progress.ended && self.channels.values().all(|c| c.ended || c.idle);
        if !advance_watermark {
            return;
        }
        if self.progress.idle {
            if let Some(maximum) = self
                .channels
                .values()
                .filter(|c| !c.ended)
                .filter_map(|c| c.watermark)
                .max()
            {
                self.progress.watermark = Some(
                    self.progress
                        .watermark
                        .map_or(maximum, |old| old.max(maximum)),
                );
            }
            return;
        }
        let mut minimum = None;
        let mut known = true;
        for input in self
            .channels
            .values()
            .filter(|c| !c.ended && !c.idle && c.watermark_aligned)
        {
            if let Some(w) = input.watermark {
                minimum = Some(minimum.map_or(w, |m: i64| m.min(w)));
            } else {
                known = false;
            }
        }
        if known && let Some(w) = minimum {
            self.progress.watermark = Some(self.progress.watermark.map_or(w, |old| old.max(w)));
        }
    }
}
