//! Bounded, uncompressed one-batch Arrow IPC frames shared by network and disk exchange.
use arrow::{ipc::writer::StreamWriter, record_batch::RecordBatch};
use lume_core::*;
use std::io::Write;
pub const FRAME_LIMIT: usize = 256 * 1024;
pub const HEADER_LIMIT: usize = 64 * 1024;
pub const MAX_ROWS: usize = crate::input::BATCH_SIZE;
fn io(e: impl std::fmt::Display) -> Error {
    Error::new(ErrorCode::Io, e.to_string())
}
struct BoundedWriter {
    bytes: Vec<u8>,
}
impl Write for BoundedWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.bytes.len() + bytes.len() > FRAME_LIMIT {
            return Err(std::io::Error::other("Arrow frame budget"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
pub fn encode(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut output = BoundedWriter { bytes: Vec::new() };
    {
        let mut writer = StreamWriter::try_new(&mut output, &batch.schema()).map_err(io)?;
        writer.write(batch).map_err(io)?;
        writer.finish().map_err(io)?;
    }
    Ok(output.bytes)
}
pub fn validate(bytes: &[u8]) -> Result<()> {
    let mut cursor = 0;
    let mut schemas = 0;
    let mut batches = 0;
    let mut terminated = false;
    while cursor < bytes.len() {
        if cursor + 4 > bytes.len() {
            return Err(io("truncated Arrow length"));
        }
        let mut length = i32::from_le_bytes(bytes[cursor..cursor + 4].try_into().unwrap());
        cursor += 4;
        if length == -1 {
            if cursor + 4 > bytes.len() {
                return Err(io("truncated Arrow continuation"));
            }
            length = i32::from_le_bytes(bytes[cursor..cursor + 4].try_into().unwrap());
            cursor += 4;
        }
        if length == 0 {
            terminated = true;
            if cursor != bytes.len() {
                return Err(io("data after Arrow stream terminator"));
            }
            break;
        }
        if length < 0 || length as usize > HEADER_LIMIT || cursor + length as usize > bytes.len() {
            return Err(io("Arrow metadata exceeds frame bounds"));
        }
        let message =
            arrow::ipc::root_as_message(&bytes[cursor..cursor + length as usize]).map_err(io)?;
        cursor += length as usize;
        let body = usize::try_from(message.bodyLength()).map_err(io)?;
        if body > FRAME_LIMIT || cursor + body > bytes.len() {
            return Err(io("Arrow declared body exceeds wire frame"));
        }
        match message.header_type() {
            arrow::ipc::MessageHeader::Schema => {
                schemas += 1;
                if batches != 0 {
                    return Err(io("Arrow Schema follows data"));
                }
            }
            arrow::ipc::MessageHeader::RecordBatch => {
                batches += 1;
                let batch = message
                    .header_as_record_batch()
                    .ok_or_else(|| io("invalid Arrow record metadata"))?;
                if batch.compression().is_some()
                    || batch.length() < 0
                    || batch.length() > MAX_ROWS as i64
                {
                    return Err(io("compressed or oversized Arrow batch"));
                }
            }
            _ => return Err(io("unsupported Arrow message kind")),
        }
        cursor += body;
    }
    if !terminated || schemas != 1 || batches != 1 {
        return Err(io("channel requires exactly one Arrow batch"));
    }
    Ok(())
}
