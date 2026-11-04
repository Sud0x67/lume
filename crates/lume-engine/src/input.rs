//! Input polling and JSON decoding shared by concrete source adapters.
use crate::{columnar::arrow_error, scalar::cast};
use arrow::record_batch::RecordBatch;
use lume_core::*;
/// A temporary lack of records must not close windows or finish a stream.
pub enum InputPoll {
    Batch(RecordBatch),
    Idle,
    End,
}

pub(super) fn json_row(bytes: &[u8], schema: &Schema) -> Result<Vec<Value>> {
    let object: serde_json::Value = serde_json::from_slice(bytes).map_err(arrow_error)?;
    let object = object
        .as_object()
        .ok_or_else(|| Error::validation("JSON input must contain objects"))?;
    schema
        .iter()
        .map(|field| {
            let value = match object.get(&field.name) {
                None | Some(serde_json::Value::Null) => Value::Null,
                Some(serde_json::Value::Bool(value)) => Value::Boolean(*value),
                Some(serde_json::Value::String(value)) => Value::String(value.clone()),
                Some(serde_json::Value::Number(value)) => Value::String(value.to_string()),
                _ => return Err(Error::unsupported("nested JSON values are not implemented")),
            };
            cast(value, &field.data_type)
        })
        .collect()
}
pub const BATCH_SIZE: usize = 1024;
