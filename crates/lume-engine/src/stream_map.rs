//! Shared stateless branch kernels for colocated and network raw Source input.
use crate::{
    columnar::{batch_rows, to_batch},
    scalar::eval,
};
use arrow::record_batch::RecordBatch;
use lume_core::*;

pub fn map(
    batch: &RecordBatch,
    transforms: &[StreamTransform],
    budget: usize,
) -> Result<RecordBatch> {
    if batch.get_array_memory_size() > budget {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "streaming Source batch exceeds reader budget",
        ));
    }
    let output = transforms
        .last()
        .ok_or_else(|| Error::validation("missing streaming branch kernels"))?;
    let mut data = batch_rows(batch)?;
    for transform in transforms {
        let mut next = vec![];
        let mut bytes = 0usize;
        for row in data {
            if let Some(filter) = &transform.filter
                && eval(filter, &row)? != Value::Boolean(true)
            {
                continue;
            }
            let projected = transform
                .projection
                .iter()
                .map(|p| eval(&p.expr, &row))
                .collect::<Result<Vec<_>>>()?;
            let selected = transform
                .columns
                .iter()
                .map(|i| {
                    projected
                        .get(*i)
                        .cloned()
                        .ok_or_else(|| Error::validation("streaming branch column is out of range"))
                })
                .collect::<Result<Vec<_>>>()?;
            bytes = bytes.saturating_add(
                selected
                    .iter()
                    .map(|v| match v {
                        Value::String(s) => s.len().saturating_add(32),
                        _ => 32,
                    })
                    .fold(0usize, usize::saturating_add),
            );
            if bytes > budget {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "streaming projection exceeds reader budget",
                ));
            }
            next.push(selected);
        }
        data = next;
    }
    let batch = to_batch(&output.schema, &data)?;
    if batch.get_array_memory_size() > budget {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "streaming mapped batch exceeds reader budget",
        ));
    }
    Ok(batch)
}
