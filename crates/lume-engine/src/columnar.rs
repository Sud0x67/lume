use crate::scalar::cast;
use arrow::{array::*, datatypes as ad, record_batch::RecordBatch};
use lume_core::*;
use std::sync::Arc;

pub fn arrow_type(t: &LogicalType) -> ad::DataType {
    match t {
        LogicalType::Boolean => ad::DataType::Boolean,
        LogicalType::Int32 => ad::DataType::Int32,
        LogicalType::Int64 => ad::DataType::Int64,
        LogicalType::Float64 => ad::DataType::Float64,
        LogicalType::Decimal { precision, scale } => ad::DataType::Decimal128(*precision, *scale),
        LogicalType::Utf8 => ad::DataType::Utf8,
        LogicalType::Timestamp { .. } => ad::DataType::Timestamp(ad::TimeUnit::Millisecond, None),
    }
}
pub fn arrow_schema(schema: &Schema) -> Arc<ad::Schema> {
    Arc::new(ad::Schema::new(
        schema
            .iter()
            .map(|f| ad::Field::new(&f.name, arrow_type(&f.data_type), f.nullable))
            .collect::<Vec<_>>(),
    ))
}
pub fn to_batch(schema: &Schema, rows: &[Vec<Value>]) -> Result<RecordBatch> {
    let columns = schema
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let vals = rows
                .iter()
                .map(|row| {
                    let v = cast(
                        row.get(i)
                            .cloned()
                            .ok_or_else(|| Error::validation("row width mismatch"))?,
                        &field.data_type,
                    )?;
                    if v.is_null() && !field.nullable {
                        return Err(Error::validation(format!(
                            "column {} cannot be NULL",
                            field.name
                        )));
                    }
                    Ok(v)
                })
                .collect::<Result<Vec<_>>>()?;
            let arr: ArrayRef = match field.data_type {
                LogicalType::Boolean => Arc::new(BooleanArray::from(
                    vals.iter()
                        .map(|v| {
                            if let Value::Boolean(v) = v {
                                Some(*v)
                            } else {
                                None
                            }
                        })
                        .collect::<Vec<_>>(),
                )),
                LogicalType::Int32 => Arc::new(Int32Array::from(
                    vals.iter()
                        .map(|v| {
                            if let Value::Int(v) = v {
                                Some(*v as i32)
                            } else {
                                None
                            }
                        })
                        .collect::<Vec<_>>(),
                )),
                LogicalType::Int64 => Arc::new(Int64Array::from(
                    vals.iter()
                        .map(|v| {
                            if let Value::Int(v) = v {
                                Some(*v)
                            } else {
                                None
                            }
                        })
                        .collect::<Vec<_>>(),
                )),
                LogicalType::Float64 => Arc::new(Float64Array::from(
                    vals.iter()
                        .map(|v| {
                            if let Value::Float(v) = v {
                                Some(*v)
                            } else {
                                None
                            }
                        })
                        .collect::<Vec<_>>(),
                )),
                LogicalType::Decimal { precision, scale } => Arc::new(
                    Decimal128Array::from(
                        vals.iter()
                            .map(|v| {
                                if let Value::Decimal(v, _) = v {
                                    Some(*v)
                                } else {
                                    None
                                }
                            })
                            .collect::<Vec<_>>(),
                    )
                    .with_precision_and_scale(precision, scale)
                    .map_err(arrow_error)?,
                ),
                LogicalType::Utf8 => Arc::new(StringArray::from(
                    vals.iter()
                        .map(|v| {
                            if let Value::String(v) = v {
                                Some(v.as_str())
                            } else {
                                None
                            }
                        })
                        .collect::<Vec<_>>(),
                )),
                LogicalType::Timestamp { .. } => Arc::new(TimestampMillisecondArray::from(
                    vals.iter()
                        .map(|v| {
                            if let Value::Timestamp(v) = v {
                                Some(*v)
                            } else {
                                None
                            }
                        })
                        .collect::<Vec<_>>(),
                )),
            };
            Ok(arr)
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new_with_options(
        arrow_schema(schema),
        columns,
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows.len())),
    )
    .map_err(arrow_error)
}
pub fn value_at(array: &dyn Array, index: usize) -> Result<Value> {
    if array.is_null(index) {
        return Ok(Value::Null);
    }
    macro_rules! val {
        ($ty:ty,$variant:ident) => {{
            Value::$variant(
                array
                    .as_any()
                    .downcast_ref::<$ty>()
                    .ok_or_else(|| Error::new(ErrorCode::Internal, "Arrow array type mismatch"))?
                    .value(index)
                    .into(),
            )
        }};
    }
    Ok(match array.data_type() {
        ad::DataType::Boolean => val!(BooleanArray, Boolean),
        ad::DataType::Int32 => val!(Int32Array, Int),
        ad::DataType::Int64 => val!(Int64Array, Int),
        ad::DataType::Float64 => val!(Float64Array, Float),
        ad::DataType::Float32 => val!(Float32Array, Float),
        ad::DataType::Utf8 => val!(StringArray, String),
        ad::DataType::LargeUtf8 => val!(LargeStringArray, String),
        ad::DataType::Utf8View => val!(StringViewArray, String),
        ad::DataType::Decimal128(_, scale) => Value::Decimal(
            array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .value(index),
            *scale,
        ),
        ad::DataType::Timestamp(ad::TimeUnit::Millisecond, _) => {
            val!(TimestampMillisecondArray, Timestamp)
        }
        ad::DataType::Timestamp(ad::TimeUnit::Microsecond, _) => Value::Timestamp(
            array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(index)
                / 1000,
        ),
        ad::DataType::Timestamp(ad::TimeUnit::Nanosecond, _) => Value::Timestamp(
            array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap()
                .value(index)
                / 1_000_000,
        ),
        ad::DataType::Timestamp(ad::TimeUnit::Second, _) => Value::Timestamp(
            array
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .unwrap()
                .value(index)
                .checked_mul(1000)
                .ok_or_else(|| Error::validation("timestamp overflow"))?,
        ),
        t => {
            return Err(Error::unsupported(format!(
                "Arrow type {t} is not implemented"
            )));
        }
    })
}
pub fn batch_rows(batch: &RecordBatch) -> Result<Vec<Vec<Value>>> {
    (0..batch.num_rows())
        .map(|row| {
            batch
                .columns()
                .iter()
                .map(|col| value_at(col.as_ref(), row))
                .collect()
        })
        .collect()
}
pub fn arrow_error(e: impl std::fmt::Display) -> Error {
    Error::new(ErrorCode::Io, e.to_string())
}
