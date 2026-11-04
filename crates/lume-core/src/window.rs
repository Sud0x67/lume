//! Event-time window assignment, independent of storage and execution frameworks.
use crate::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowKind {
    Tumble,
    Hop { slide_ms: i64 },
    Cumulate { step_ms: i64 },
}
impl WindowKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Tumble => "TUMBLE",
            Self::Hop { .. } => "HOP",
            Self::Cumulate { .. } => "CUMULATE",
        }
    }
}
impl WindowSpec {
    pub fn validate(&self) -> Result<()> {
        let step = match self.kind {
            WindowKind::Tumble => self.size_ms,
            WindowKind::Hop { slide_ms } => slide_ms,
            WindowKind::Cumulate { step_ms } => step_ms,
        };
        if self.size_ms <= 0 || step <= 0 {
            return Err(Error::validation("window intervals must be positive"));
        }
        if matches!(self.kind, WindowKind::Cumulate { .. }) && self.size_ms % step != 0 {
            return Err(Error::validation(
                "CUMULATE size must be an integral multiple of step",
            ));
        }
        if (i128::from(self.size_ms) + i128::from(step) - 1) / i128::from(step) > 10_000 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "too many overlapping windows",
            ));
        }
        Ok(())
    }
    /// Only one pair is retained at a time, even for a high fanout TVF.
    pub fn assign(&self, timestamp: i64) -> Result<WindowAssignments> {
        self.validate()?;
        let t = i128::from(timestamp);
        let offset = i128::from(self.offset_ms);
        let size = i128::from(self.size_ms);
        Ok(match self.kind {
            WindowKind::Cumulate { step_ms } => {
                let step = i128::from(step_ms);
                let start = (t - offset).div_euclid(size) * size + offset;
                WindowAssignments {
                    start,
                    end: (t - offset).div_euclid(step) * step + offset + step,
                    limit: start + size,
                    step,
                    cumulative: true,
                }
            }
            kind => {
                let step = i128::from(match kind {
                    WindowKind::Hop { slide_ms } => slide_ms,
                    _ => self.size_ms,
                });
                let start = (t - offset).div_euclid(step) * step + offset;
                WindowAssignments {
                    start,
                    end: start + size,
                    limit: t,
                    step,
                    cumulative: false,
                }
            }
        })
    }
}
pub struct WindowAssignments {
    start: i128,
    end: i128,
    limit: i128,
    step: i128,
    cumulative: bool,
}
impl Iterator for WindowAssignments {
    type Item = Result<(i64, i64)>;
    fn next(&mut self) -> Option<Self::Item> {
        if if self.cumulative {
            self.end > self.limit
        } else {
            self.end <= self.limit
        } {
            return None;
        }
        let result = i64::try_from(self.start)
            .ok()
            .zip(i64::try_from(self.end).ok())
            .ok_or_else(|| Error::validation("window timestamp overflow"));
        if result.is_err() {
            self.end = if self.cumulative {
                self.limit + 1
            } else {
                self.limit
            };
        } else if self.cumulative {
            self.end += self.step;
        } else {
            self.start -= self.step;
            self.end -= self.step;
        }
        Some(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn spec(step_ms: i64, size_ms: i64, offset_ms: i64) -> WindowSpec {
        WindowSpec {
            time_index: 0,
            kind: WindowKind::Cumulate { step_ms },
            size_ms,
            offset_ms,
        }
    }
    fn bounds(w: &WindowSpec, t: i64) -> Vec<(i64, i64)> {
        w.assign(t).unwrap().collect::<Result<_>>().unwrap()
    }
    #[test]
    fn cumulative_windows_hold_the_start_and_advance_only_the_end_including_negative_time() {
        let w = spec(2_000, 10_000, 0);
        assert_eq!(bounds(&w, 5_000), vec![(0, 6_000), (0, 8_000), (0, 10_000)]);
        assert_eq!(bounds(&w, 6_000), vec![(0, 8_000), (0, 10_000)]);
        assert_eq!(
            bounds(&w, 10_000),
            vec![
                (10_000, 12_000),
                (10_000, 14_000),
                (10_000, 16_000),
                (10_000, 18_000),
                (10_000, 20_000)
            ]
        );
        assert_eq!(bounds(&w, -1), vec![(-10_000, 0)]);
        assert_eq!(
            bounds(&w, -10_000),
            vec![
                (-10_000, -8_000),
                (-10_000, -6_000),
                (-10_000, -4_000),
                (-10_000, -2_000),
                (-10_000, 0)
            ]
        );
        assert_eq!(
            bounds(&spec(2_000, 10_000, 1_000), 5_000),
            vec![(1_000, 7_000), (1_000, 9_000), (1_000, 11_000)]
        );
        assert_eq!(
            bounds(&spec(2_000, 10_000, -1_000), -2_000),
            vec![(-11_000, -1_000)]
        );
    }
    #[test]
    fn fixed_assignment_is_preserved_and_degenerate_cumulative_is_tumbling() {
        for t in [-11, -10, -1, 0, 1, 9, 10, 11] {
            let mut fixed = spec(10, 10, 3);
            fixed.kind = WindowKind::Tumble;
            assert_eq!(bounds(&fixed, t), bounds(&spec(10, 10, 3), t));
        }
        let mut hop = spec(2, 10, 0);
        hop.kind = WindowKind::Hop { slide_ms: 2 };
        assert_eq!(
            bounds(&hop, 5),
            vec![(4, 14), (2, 12), (0, 10), (-2, 8), (-4, 6)]
        );
        hop.size_ms = 1;
        hop.kind = WindowKind::Hop { slide_ms: 10 };
        assert!(bounds(&hop, 5).is_empty());
    }
    #[test]
    fn invalid_steps_and_unbounded_fanout_are_rejected_and_timestamp_overflow_is_fallible() {
        for w in [
            spec(0, 10, 0),
            spec(-2, 10, 0),
            spec(2, 0, 0),
            spec(3, 10, 0),
        ] {
            assert_eq!(w.validate().unwrap_err().code, ErrorCode::Validation);
        }
        assert_eq!(
            spec(1, 10_001, 0).validate().unwrap_err().code,
            ErrorCode::ResourceExhausted
        );
        assert_eq!(spec(1, 10_000, 0).assign(0).unwrap().count(), 10_000);
        let mut iter = spec(1, 2, 0).assign(i64::MAX).unwrap();
        assert!(iter.next().unwrap().is_err());
        assert!(iter.next().is_none());
    }
}
