//! Match-count transitions shared by incremental inner and outer joins.
//! NULL-extension changes happen only at the zero/nonzero boundary.
use crate::{Error, JoinKind, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinSide {
    Left,
    Right,
}
impl JoinSide {
    pub fn index(self) -> usize {
        match self {
            Self::Left => 0,
            Self::Right => 1,
        }
    }
    pub fn other(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }
}
impl JoinKind {
    pub fn preserves(self, side: JoinSide) -> bool {
        matches!(
            (self, side),
            (Self::Full, _) | (Self::Left, JoinSide::Left) | (Self::Right, JoinSide::Right)
        )
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JoinAssociation {
    pub matches: u64,
    /// -1 retracts a previous NULL extension, +1 creates a new one.
    pub null_delta: i8,
}
impl JoinAssociation {
    pub fn change(matches: u64, insert: bool, preserved: bool) -> Result<Self> {
        let next = if insert {
            matches.checked_add(1)
        } else {
            matches.checked_sub(1)
        }
        .ok_or_else(|| Error::validation("Join association count underflow or overflow"))?;
        Ok(Self {
            matches: next,
            null_delta: if preserved && matches == 0 {
                -1
            } else if preserved && next == 0 {
                1
            } else {
                0
            },
        })
    }
}
