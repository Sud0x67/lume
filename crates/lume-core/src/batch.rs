//! Blocking-stage ordering and bounded retries, without storage or transport.
use crate::*;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchPhase {
    Pending,
    Producing,
    Sealed,
    Consuming,
    Completed,
    Failed,
}
#[derive(Clone, Debug)]
pub struct BatchSchedule {
    pub phase: BatchPhase,
    pub generation: u32,
    pub retries: u16,
    limit: u16,
}
impl BatchSchedule {
    pub fn new(plan: &PhysicalPlan, retries: u16) -> Result<Self> {
        if plan.mode != ExecutionMode::Batch || plan.boundedness != Boundedness::Bounded {
            return Err(Error::unsupported(
                "blocking stages require a bounded batch plan",
            ));
        }
        Ok(Self {
            phase: BatchPhase::Pending,
            generation: 0,
            retries: 0,
            limit: retries,
        })
    }
    /// Rehydrate only legal scheduler states. Storage cannot reset retry budgets.
    pub fn recover(
        plan: &PhysicalPlan,
        phase: BatchPhase,
        generation: u32,
        retries: u16,
        limit: u16,
    ) -> Result<Self> {
        Self::new(plan, limit)?;
        if retries > limit
            || generation > u32::from(retries) + 1
            || (generation == 0 && (phase != BatchPhase::Pending || retries != 0))
            || (phase == BatchPhase::Pending && generation > u32::from(retries))
            || (phase == BatchPhase::Failed && retries != limit)
        {
            return Err(Error::validation("invalid durable batch schedule"));
        }
        Ok(Self {
            phase,
            generation,
            retries,
            limit,
        })
    }
    pub fn retry_limit(&self) -> u16 {
        self.limit
    }
    pub fn produce(&mut self) -> Result<()> {
        if self.phase != BatchPhase::Pending {
            return Err(Error::validation("Source stage is not ready"));
        }
        self.generation += 1;
        self.phase = BatchPhase::Producing;
        Ok(())
    }
    pub fn seal(&mut self) -> Result<()> {
        if self.phase != BatchPhase::Producing {
            return Err(Error::validation("only a successful producer can seal"));
        }
        self.phase = BatchPhase::Sealed;
        Ok(())
    }
    pub fn consume(&mut self) -> Result<()> {
        if self.phase != BatchPhase::Sealed {
            return Err(Error::validation(
                "Compute needs an accepted sealed partition",
            ));
        }
        self.phase = BatchPhase::Consuming;
        Ok(())
    }
    pub fn complete(&mut self) -> Result<()> {
        if self.phase != BatchPhase::Consuming {
            return Err(Error::validation("only Compute can complete a batch"));
        }
        self.phase = BatchPhase::Completed;
        Ok(())
    }
    pub fn retry(&mut self, partition_available: bool) -> Result<()> {
        if !matches!(self.phase, BatchPhase::Producing | BatchPhase::Consuming) {
            return Err(Error::validation("only an active stage can retry"));
        }
        if self.retries >= self.limit {
            self.phase = BatchPhase::Failed;
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "batch stage retry budget exhausted",
            ));
        }
        self.retries += 1;
        self.phase = if partition_available {
            BatchPhase::Sealed
        } else {
            BatchPhase::Pending
        };
        Ok(())
    }
}
