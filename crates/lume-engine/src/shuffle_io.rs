//! Shared frozen LUMESHF1 frame codec. Metadata ownership stays with callers.
use crate::{
    columnar::{arrow_error, arrow_schema},
    ipc,
};
use arrow::{ipc::reader::StreamReader, record_batch::RecordBatch};
use lume_application::ExecutionControl;
use lume_core::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{BufReader, BufWriter, Cursor, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};
const MAGIC: &[u8; 8] = b"LUMESHF1";
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FilePart {
    pub file: String,
    pub bytes: u64,
    pub sha256: String,
    pub rows: u64,
    pub frames: u64,
}
pub(crate) struct Writer {
    root: PathBuf,
    pending: PathBuf,
    file: String,
    out: BufWriter<File>,
    hash: Sha256,
    pub rows: u64,
    pub frames: u64,
    pub bytes: u64,
}
pub(crate) fn check(control: &dyn ExecutionControl) -> Result<()> {
    if control.cancelled() {
        Err(Error::new(ErrorCode::Cancelled, "shuffle cancelled"))
    } else {
        Ok(())
    }
}
impl Writer {
    pub fn create(root: &Path, producer: &str, buffer: usize) -> Result<Self> {
        let file = format!("data-{producer}.lshuf");
        let pending = root.join(format!(".data-{producer}.pending"));
        let mut out = BufWriter::with_capacity(
            buffer,
            File::options()
                .write(true)
                .create_new(true)
                .open(&pending)
                .map_err(arrow_error)?,
        );
        out.write_all(MAGIC).map_err(arrow_error)?;
        let mut hash = Sha256::new();
        hash.update(MAGIC);
        Ok(Self {
            root: root.to_owned(),
            pending,
            file,
            out,
            hash,
            rows: 0,
            frames: 0,
            bytes: 8,
        })
    }
    pub fn append(&mut self, batch: &RecordBatch, control: &dyn ExecutionControl) -> Result<()> {
        let mut slices = vec![batch.clone()];
        while let Some(batch) = slices.pop() {
            check(control)?;
            let bytes = match ipc::encode(&batch) {
                Ok(bytes) => bytes,
                Err(_) if batch.num_rows() > 1 => {
                    let half = batch.num_rows() / 2;
                    slices.push(batch.slice(half, batch.num_rows() - half));
                    slices.push(batch.slice(0, half));
                    continue;
                }
                Err(error) => {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        format!("single Source row exceeds bounded shuffle IPC: {error}"),
                    ));
                }
            };
            ipc::validate(&bytes).map_err(|e| {
                Error::new(
                    ErrorCode::ResourceExhausted,
                    format!("shuffle IPC metadata budget: {e}"),
                )
            })?;
            self.frames += 1;
            let mut header = Vec::with_capacity(44);
            header.extend((bytes.len() as u32).to_le_bytes());
            header.extend(self.frames.to_le_bytes());
            header.extend(Sha256::digest(&bytes));
            self.out.write_all(&header).map_err(arrow_error)?;
            self.out.write_all(&bytes).map_err(arrow_error)?;
            self.hash.update(&header);
            self.hash.update(&bytes);
            self.bytes += header.len() as u64 + bytes.len() as u64;
            self.rows += batch.num_rows() as u64;
        }
        Ok(())
    }
    pub fn seal(mut self) -> Result<FilePart> {
        self.out.flush().map_err(arrow_error)?;
        self.out.get_ref().sync_all().map_err(arrow_error)?;
        drop(self.out);
        fs::hard_link(&self.pending, self.root.join(&self.file)).map_err(arrow_error)?;
        File::open(&self.root)
            .and_then(|f| f.sync_all())
            .map_err(arrow_error)?;
        fs::remove_file(&self.pending).map_err(arrow_error)?;
        Ok(FilePart {
            file: self.file,
            bytes: self.bytes,
            sha256: format!("{:x}", self.hash.finalize()),
            rows: self.rows,
            frames: self.frames,
        })
    }
}
pub(crate) struct Reader {
    reader: BufReader<File>,
    part: FilePart,
    schema: Schema,
    frames: u64,
    rows: u64,
}
impl Reader {
    pub fn open(
        root: &Path,
        part: FilePart,
        schema: Schema,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        if part.file.contains('/')
            || part.file.contains('\\')
            || !part.file.starts_with("data-")
            || !part.file.ends_with(".lshuf")
            || part.bytes < 8
        {
            return Err(Error::validation("invalid shuffle file identity"));
        }
        let path = root.join(&part.file);
        let meta = fs::symlink_metadata(&path).map_err(arrow_error)?;
        if !meta.is_file() || meta.len() != part.bytes {
            return Err(Error::new(
                ErrorCode::Io,
                "sealed shuffle size/type mismatch",
            ));
        }
        let file = File::open(path).map_err(arrow_error)?;
        let mut reader = BufReader::with_capacity(65536, file);
        let mut hash = Sha256::new();
        let mut buffer = [0; 65536];
        loop {
            check(control)?;
            let n = reader.read(&mut buffer).map_err(arrow_error)?;
            if n == 0 {
                break;
            }
            hash.update(&buffer[..n]);
        }
        if format!("{:x}", hash.finalize()) != part.sha256 {
            return Err(Error::new(
                ErrorCode::Io,
                "sealed shuffle checksum mismatch",
            ));
        }
        reader.seek(SeekFrom::Start(0)).map_err(arrow_error)?;
        let mut magic = [0; 8];
        reader.read_exact(&mut magic).map_err(arrow_error)?;
        if &magic != MAGIC {
            return Err(Error::validation("shuffle magic mismatch"));
        }
        Ok(Self {
            reader,
            part,
            schema,
            frames: 0,
            rows: 0,
        })
    }
    pub fn next(&mut self) -> Result<Option<RecordBatch>> {
        if self.frames == self.part.frames {
            let mut extra = [0];
            if self.reader.read(&mut extra).map_err(arrow_error)? != 0
                || self.rows != self.part.rows
            {
                return Err(Error::new(ErrorCode::Io, "shuffle tail/row count mismatch"));
            }
            return Ok(None);
        }
        let mut header = [0; 44];
        self.reader.read_exact(&mut header).map_err(arrow_error)?;
        let size = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        let sequence = u64::from_le_bytes(header[4..12].try_into().unwrap());
        if size > ipc::FRAME_LIMIT || sequence != self.frames + 1 {
            return Err(Error::validation("shuffle frame bounds/sequence mismatch"));
        }
        let mut bytes = vec![0; size];
        self.reader.read_exact(&mut bytes).map_err(arrow_error)?;
        if Sha256::digest(&bytes)[..] != header[12..] {
            return Err(Error::new(ErrorCode::Io, "shuffle frame checksum mismatch"));
        }
        ipc::validate(&bytes)?;
        let mut ipc = StreamReader::try_new(Cursor::new(bytes), None).map_err(arrow_error)?;
        if ipc.schema() != arrow_schema(&self.schema) {
            return Err(Error::validation("shuffle Arrow schema mismatch"));
        }
        let batch = ipc
            .next()
            .ok_or_else(|| Error::validation("missing shuffle Arrow batch"))?
            .map_err(arrow_error)?;
        if ipc.next().is_some() {
            return Err(Error::validation("extra shuffle Arrow batch"));
        }
        self.frames += 1;
        self.rows += batch.num_rows() as u64;
        Ok(Some(batch))
    }
}
