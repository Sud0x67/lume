//! Lossless RowOp + Arrow envelope for changing Compute edges. This is not the
//! append-only Source v21 format. Admission/transport versions remain external.
use crate::{
    columnar::{arrow_error, arrow_schema, batch_rows, to_batch},
    state_row::validate_arrow_row,
};
use arrow::{
    array::{Array, ArrayRef, UInt8Array},
    datatypes::{DataType, Field, Schema as ArrowSchema},
    ipc::reader::StreamReader,
    record_batch::RecordBatch,
};
use lume_core::*;
use std::{io::Cursor, sync::Arc};
const OP: &str = "$lume_row_op";
fn wire_schema(schema: &Schema) -> ArrowSchema {
    let raw = arrow_schema(schema);
    ArrowSchema::new(
        std::iter::once(Arc::new(Field::new(OP, DataType::UInt8, false)))
            .chain(raw.fields().iter().cloned())
            .collect::<Vec<_>>(),
    )
}
fn kind(op: RowOp) -> u8 {
    match op {
        RowOp::Insert => 0,
        RowOp::UpdateBefore => 1,
        RowOp::UpdateAfter => 2,
        RowOp::Delete => 3,
    }
}
fn op(kind: u8) -> Result<RowOp> {
    match kind {
        0 => Ok(RowOp::Insert),
        1 => Ok(RowOp::UpdateBefore),
        2 => Ok(RowOp::UpdateAfter),
        3 => Ok(RowOp::Delete),
        _ => Err(Error::validation("unknown change frame RowOp")),
    }
}
pub fn encode(schema: &Schema, changes: &[Change], limit: usize) -> Result<Vec<u8>> {
    if changes.is_empty() || changes.len() > crate::ipc::MAX_ROWS {
        return Err(Error::validation(
            "change frame row count is outside the IPC limit",
        ));
    }
    let estimate = changes.iter().try_fold(0usize, |n, c| {
        c.row.iter().try_fold(n.checked_add(32)?, |n, v| {
            n.checked_add(match v {
                Value::String(s) => s.len().checked_add(32)?,
                _ => 32,
            })
        })
    });
    if estimate.is_none_or(|size| size > limit) {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "change rows exceed encoding budget",
        ));
    }
    for change in changes {
        validate_arrow_row(&change.row, schema)?;
    }
    let rows = to_batch(
        schema,
        &changes.iter().map(|c| c.row.clone()).collect::<Vec<_>>(),
    )?;
    let ops: ArrayRef = Arc::new(UInt8Array::from(
        changes.iter().map(|c| kind(c.op)).collect::<Vec<_>>(),
    ));
    let columns = std::iter::once(ops)
        .chain(rows.columns().iter().cloned())
        .collect();
    let batch =
        RecordBatch::try_new(Arc::new(wire_schema(schema)), columns).map_err(arrow_error)?;
    if batch.get_array_memory_size() > limit {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "change frame exceeds decoded budget",
        ));
    }
    let result = crate::ipc::encode(&batch)?;
    if result.len() > limit {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "change frame exceeds wire budget",
        ));
    }
    crate::ipc::validate(&result)?;
    Ok(result)
}
pub fn decode(schema: &Schema, bytes: &[u8], limit: usize) -> Result<Vec<Change>> {
    if bytes.len() > limit {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "change frame exceeds wire budget",
        ));
    }
    crate::ipc::validate(bytes)?;
    let mut cursor = Cursor::new(bytes);
    let mut reader = StreamReader::try_new(&mut cursor, None).map_err(arrow_error)?;
    if reader.schema().as_ref() != &wire_schema(schema) {
        return Err(Error::validation("change frame schema mismatch"));
    }
    let batch = reader
        .next()
        .transpose()
        .map_err(arrow_error)?
        .ok_or_else(|| Error::validation("missing change batch"))?;
    if batch.num_rows() == 0 || batch.get_array_memory_size() > limit {
        return Err(Error::validation("invalid change frame size"));
    }
    if reader.next().is_some() {
        return Err(Error::validation("change frame contains multiple batches"));
    }
    // Reject trailing records/garbage after the Arrow end marker as well.
    drop(reader);
    if cursor.position() as usize != bytes.len() {
        return Err(Error::validation("trailing change frame bytes"));
    }
    let ops = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt8Array>()
        .ok_or_else(|| Error::validation("missing RowOp array"))?;
    if ops.null_count() != 0 {
        return Err(Error::validation("null RowOp"));
    }
    let raw = RecordBatch::try_new_with_options(
        arrow_schema(schema),
        batch.columns()[1..].to_vec(),
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(arrow_error)?;
    batch_rows(&raw)?
        .into_iter()
        .enumerate()
        .map(|(i, row)| {
            validate_arrow_row(&row, schema)?;
            Ok(Change {
                op: op(ops.value(i))?,
                row,
            })
        })
        .collect()
}
