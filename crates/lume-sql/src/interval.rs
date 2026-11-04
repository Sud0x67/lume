//! Flink/Calcite day-time literal validation at the SQL adapter boundary.
//! Execution consumes normalized milliseconds, never parser-specific types.
use lume_core::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unit {
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
}
impl Unit {
    pub(crate) fn parse(name: &str) -> Result<Self> {
        Ok(match name.to_ascii_uppercase().as_str() {
            "DAY" | "DAYS" => Self::Day,
            "HOUR" | "HOURS" => Self::Hour,
            "MINUTE" | "MINUTES" => Self::Minute,
            "SECOND" | "SECONDS" => Self::Second,
            // Existing native extension, not Flink SQL interval grammar.
            "MILLISECOND" | "MILLISECONDS" => Self::Millisecond,
            _ => return Err(Error::unsupported(format!("day-time interval unit {name}"))),
        })
    }
    fn index(self) -> usize {
        match self {
            Self::Day => 0,
            Self::Hour => 1,
            Self::Minute => 2,
            Self::Second => 3,
            Self::Millisecond => 4,
        }
    }
}

pub(crate) struct Qualifier {
    pub start: Unit,
    pub end: Unit,
    pub leading: u32,
    pub fractional: u32,
}
fn invalid(message: &str) -> Error {
    Error::validation(format!("invalid day-time interval: {message}"))
}
fn unsigned(value: &str) -> Result<i128> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid("expected unsigned digits"));
    }
    value.bytes().try_fold(0i128, |n, b| {
        n.checked_mul(10)
            .and_then(|n| n.checked_add(i128::from(b - b'0')))
            .ok_or_else(|| invalid("numeric field overflow"))
    })
}
impl Qualifier {
    pub fn milliseconds(&self, literal: &str, external_sign: i64) -> Result<i64> {
        let start = self.start.index();
        let end = self.end.index();
        if start > end || (self.start == Unit::Millisecond && self.end != self.start) {
            return Err(invalid("qualifier fields must advance from DAY to SECOND"));
        }
        // Java String.trim(), used by the fixed Calcite literal parser.
        let text = literal.trim_matches(|c: char| c <= '\u{20}');
        let (sign, mut remaining) = match text.as_bytes().first() {
            Some(b'-') => (-i128::from(external_sign), &text[1..]),
            Some(b'+') => (i128::from(external_sign), &text[1..]),
            _ => (i128::from(external_sign), text),
        };
        if self.start == Unit::Millisecond {
            return i64::try_from(unsigned(remaining)? * sign)
                .map_err(|_| invalid("millisecond extension overflow"));
        }
        // TVF consumers in fixed Flink evaluate the qualifier directly, rather
        // than applying the narrower scalar INTERVAL type precision limits.
        if end > 3
            || !(1..=i32::MAX as u32).contains(&self.leading)
            || !(1..=i32::MAX as u32).contains(&self.fractional)
        {
            return Err(invalid("precision is outside the interval consumer range"));
        }
        let mut total = 0i128;
        for (index, factor) in [86_400_000, 3_600_000, 60_000, 1_000]
            .into_iter()
            .enumerate()
            .take(end + 1)
            .skip(start)
        {
            let field;
            if index == end {
                field = remaining;
            } else {
                let delimiter = if index == 0 { ' ' } else { ':' };
                (field, remaining) = remaining
                    .split_once(delimiter)
                    .ok_or_else(|| invalid("missing compound field separator"))?;
            }
            let (whole, fraction) = if index == 3 {
                field
                    .split_once('.')
                    .map_or((field, None), |(w, f)| (w, Some(f)))
            } else {
                (field, None)
            };
            let n = unsigned(whole)?;
            if index == start {
                let limit = if self.leading >= 10 {
                    i128::from(i32::MAX) + 1
                } else {
                    10i128.pow(self.leading)
                };
                if n >= limit {
                    return Err(invalid("leading field exceeds declared precision"));
                }
            } else if whole.len() > 2 || n >= if index == 1 { 24 } else { 60 } {
                return Err(invalid("secondary HOUR/MINUTE/SECOND field out of range"));
            }
            total += n * i128::from(factor);
            if let Some(fraction) = fraction {
                if fraction.is_empty() || fraction.len() > self.fractional as usize {
                    return Err(invalid("fraction exceeds declared precision"));
                }
                if !fraction.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(invalid("expected fractional digits"));
                }
                // Fixed Calcite keeps at most the first three decimal digits;
                // truncate the magnitude before applying either sign.
                let digits = fraction.len().min(3);
                total += unsigned(&fraction[..digits])? * 10i128.pow((3 - digits) as u32);
            }
        }
        i64::try_from(total * sign).map_err(|_| invalid("millisecond overflow"))
    }
}
