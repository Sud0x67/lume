//! Ordered byte credits. No transport, buffers, clock or side effects live here.
use crate::*;
use std::collections::VecDeque;
#[derive(Clone, Debug)]
pub struct CreditWindow {
    capacity: u64,
    frame_limit: usize,
    granted: u64,
    pending: u64,
    frames: VecDeque<(u64, u64)>,
    sequence: u64,
    delivered: u64,
    ack: u64,
    ended: bool,
}
impl CreditWindow {
    pub fn new(capacity: u64, frame_limit: usize) -> Result<Self> {
        if capacity == 0 || frame_limit == 0 {
            return Err(Error::validation(
                "credit capacity and frame limit must be positive",
            ));
        }
        Ok(Self {
            capacity,
            frame_limit,
            granted: 0,
            pending: 0,
            frames: VecDeque::new(),
            sequence: 0,
            delivered: 0,
            ack: 0,
            ended: false,
        })
    }
    pub fn grant(&mut self, bytes: u64) -> Result<()> {
        if bytes == 0 || bytes > self.capacity || bytes < self.pending {
            return Err(Error::validation(
                "receive window is outside capacity or below outstanding credits",
            ));
        }
        self.granted = bytes;
        Ok(())
    }
    pub fn reserve(&mut self, bytes: u64, end: bool) -> Result<u64> {
        if self.ended {
            return Err(Error::new(ErrorCode::Conflict, "data follows EndOfInput"));
        }
        if bytes == 0 || bytes > self.capacity {
            return Err(Error::validation("frame is outside channel byte capacity"));
        }
        if self.frames.len() >= self.frame_limit
            || bytes > self.granted.saturating_sub(self.pending)
        {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "waiting for receiver credit",
            ));
        }
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| Error::validation("channel sequence exhausted"))?;
        self.frames.push_back((self.sequence, bytes));
        self.pending += bytes;
        self.ended = end;
        Ok(self.sequence)
    }
    pub fn deliver(&mut self, sequence: u64) -> Result<()> {
        if self.frames.front().map(|(id, _)| *id) != Some(sequence) {
            return Err(Error::new(
                ErrorCode::Conflict,
                "delivery must follow channel order",
            ));
        }
        self.delivered = sequence;
        Ok(())
    }
    pub fn acknowledge(&mut self, sequence: u64) -> Result<()> {
        if sequence < self.ack || sequence > self.delivered {
            return Err(Error::new(
                ErrorCode::Conflict,
                "acknowledgement is stale or precedes delivery",
            ));
        }
        while self.frames.front().is_some_and(|(id, _)| *id <= sequence) {
            let (_, bytes) = self.frames.pop_front().unwrap();
            self.pending -= bytes;
        }
        self.ack = sequence;
        Ok(())
    }
    pub fn pending_bytes(&self) -> u64 {
        self.pending
    }
    pub fn granted_bytes(&self) -> u64 {
        self.granted
    }
    pub fn sequence(&self) -> u64 {
        self.sequence
    }
    pub fn acknowledged(&self) -> u64 {
        self.ack
    }
    pub fn ended(&self) -> bool {
        self.ended
    }
    pub fn end_acknowledged(&self) -> bool {
        self.ended && self.ack == self.sequence
    }
}
