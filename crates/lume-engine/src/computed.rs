//! Source-side physical-to-logical row projection. No transport or state I/O.
use crate::{
    columnar::{batch_rows, to_batch},
    scalar::{cast, eval},
};
use arrow::record_batch::RecordBatch;
use lume_application::ComputedColumns;
use lume_core::*;

pub struct Projection {
    columns: ComputedColumns,
    budget: usize,
}
pub(crate) fn row_bytes(row: &[Value]) -> usize {
    std::mem::size_of::<Vec<Value>>()
        + row
            .iter()
            .map(|v| {
                std::mem::size_of::<Value>()
                    + match v {
                        Value::String(s) => s.capacity(),
                        _ => 0,
                    }
            })
            .sum::<usize>()
}
impl Projection {
    pub fn new(schema: &Schema, budget: usize) -> Result<Self> {
        Ok(Self {
            columns: ComputedColumns::resolve(schema)?,
            budget,
        })
    }
    pub fn physical_schema(&self) -> Schema {
        self.columns.physical_schema()
    }
    pub fn schema(&self) -> &Schema {
        &self.columns.schema
    }
    pub fn row(&self, physical: Vec<Value>) -> Result<Vec<Value>> {
        if physical.len() != self.columns.physical.len() {
            return Err(Error::validation("computed physical row width mismatch"));
        }
        let mut row = vec![Value::Null; self.columns.schema.len()];
        for (&index, value) in self.columns.physical.iter().zip(physical) {
            row[index] = value;
        }
        for (index, expr) in &self.columns.steps {
            row[*index] = cast(eval(expr, &row)?, &self.columns.schema[*index].data_type)?;
            if row_bytes(&row) > self.budget {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "computed row exceeds Source budget",
                ));
            }
        }
        Ok(row)
    }
    pub fn batch(&self, batch: RecordBatch) -> Result<RecordBatch> {
        if batch.get_array_memory_size() > self.budget {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "physical Source batch exceeds computed projection budget",
            ));
        }
        let mut rows = vec![];
        let mut used = 0usize;
        for physical in batch_rows(&batch)? {
            let row = self.row(physical)?;
            used = used.saturating_add(row_bytes(&row));
            if used > self.budget {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "computed Source batch exceeds budget",
                ));
            }
            rows.push(row);
        }
        let batch = to_batch(&self.columns.schema, &rows)?;
        if batch.get_array_memory_size() > self.budget {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "computed Arrow batch exceeds budget",
            ));
        }
        Ok(batch)
    }
}
