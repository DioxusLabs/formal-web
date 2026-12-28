use std::collections::HashSet;
use std::fs;
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use ipc_messages::content::EventLoopId;
use ipc_messages::filesystem::{
    FileSystemError, FileSystemHandleKind, FileSystemId, FileSystemReplyTarget,
    FileSystemTaskValue, FileSystemWriteChunk, FileSystemWriteData, SerializedBlob,
    SerializedBlobPart, SignedLocator,
};
use uuid::Uuid;

use super::blob_reads::{FileReadSpec, open_reference_file};
use super::{
    ActiveOperation, FileSystemManager, LOCK_OPEN, LOCK_SHARED, MAX_FILE_SIZE, STREAM_CHUNK_SIZE,
    WriteChunkDisk, WriteChunkKind,
};

#[derive(Debug, Clone)]
pub(super) struct WritableState {
    pub(super) entry: u64,
    pub(super) env: EventLoopId,
    pub(super) content_process: Uuid,
    pub(super) storage_key: String,
    pub(super) swap_path: PathBuf,
    pub(super) seek_offset: u64,
    pub(super) open: bool,
}

type WriteBlobCopyPreparation = (Vec<WriteSegment>, u64, bool);

enum WriteSegment {
    Bytes(Vec<u8>),
    File(FileReadSpec),
}

pub(super) fn remove_swap_file(path: &Path) {
    if let Err(error) = fs::remove_file(path)
        && error.kind() != ErrorKind::NotFound
    {
        log::error!("failed to remove file system swap file: {error}");
    }
}

fn net_file_system_value_token(bytes: &[u8]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("v{hash:016x}")
}

/// Writes a Blob's byte-sequence parts into a writable stream's swap file for
/// <https://fs.spec.whatwg.org/#write-a-chunk> step 3.2.3.7.1.
fn write_blob_parts_in_chunks(
    mut swap: fs::File,
    segments: &[WriteSegment],
    start: u64,
    old_size: u64,
    collect_chunks: bool,
) -> Result<(u64, Vec<String>), FileSystemError> {
    swap.seek(SeekFrom::Start(start))
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    let mut cursor = start;
    let mut buffer = [0u8; STREAM_CHUNK_SIZE];
    let mut chunks = Vec::new();
    for segment in segments {
        match segment {
            WriteSegment::Bytes(data) => {
                for chunk in data.chunks(STREAM_CHUNK_SIZE) {
                    swap.write_all(chunk).map_err(|error| {
                        FileSystemError::new("UnknownError", &error.to_string())
                    })?;
                    cursor = cursor.saturating_add(chunk.len() as u64);
                }
            }
            WriteSegment::File(spec) => {
                let (mut file, begin, length) = open_reference_file(spec)
                    .map_err(|error| FileSystemError::new("NotReadableError", &error.message))?;
                let mut remaining = length;
                file.seek(SeekFrom::Start(begin)).map_err(|error| {
                    FileSystemError::new("NotReadableError", &error.to_string())
                })?;
                while remaining > 0 {
                    let want = remaining.min(STREAM_CHUNK_SIZE as u64) as usize;
                    let read = file.read(&mut buffer[..want]).map_err(|error| {
                        FileSystemError::new("NotReadableError", &error.to_string())
                    })?;
                    if read == 0 {
                        break;
                    }
                    swap.write_all(&buffer[..read]).map_err(|error| {
                        FileSystemError::new("UnknownError", &error.to_string())
                    })?;
                    if collect_chunks {
                        chunks.push(net_file_system_value_token(&buffer[..read]));
                    }
                    cursor = cursor.saturating_add(read as u64);
                    remaining -= read as u64;
                }
            }
        }
    }
    swap.set_len(old_size.max(cursor))
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    Ok((cursor, chunks))
}

fn write_blob_copy_to_swap(
    swap_path: &Path,
    prepared: WriteBlobCopyPreparation,
) -> Result<(u64, Vec<String>), FileSystemError> {
    let (segments, write_position, collect_chunks) = prepared;
    let swap = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(swap_path)
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    let old_size = swap
        .metadata()
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?
        .len();
    if write_position > old_size {
        swap.set_len(write_position)
            .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    }
    write_blob_parts_in_chunks(swap, &segments, write_position, old_size, collect_chunks)
}

fn write_inline_to_swap(
    swap_path: &Path,
    data_bytes: &[u8],
    write_position: u64,
) -> Result<u64, FileSystemError> {
    let end = write_position + data_bytes.len() as u64;
    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(swap_path)
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    let old_size = file
        .metadata()
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?
        .len();
    if write_position > old_size {
        file.set_len(write_position)
            .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    }
    file.seek(SeekFrom::Start(write_position))
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    file.write_all(data_bytes)
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    file.set_len(old_size.max(end))
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    Ok(end)
}

fn truncate_swap(swap_path: &Path, size: u64) -> Result<(), FileSystemError> {
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(swap_path)
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    file.set_len(size)
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    Ok(())
}

fn prepare_write_inline(
    data: FileSystemWriteData,
    state: &WritableState,
    position: Option<u64>,
) -> Result<Vec<u8>, FileSystemError> {
    let bytes = match data {
        FileSystemWriteData::Bytes(bytes) => bytes.into_vec(),
        FileSystemWriteData::Text(text) => text.into_bytes(),
        FileSystemWriteData::Blob(blob) => {
            let mut bytes = Vec::new();
            for part in blob.byte_sequence {
                if let SerializedBlobPart::Bytes(data) = part {
                    if bytes.len().saturating_add(data.len()) as u64 > MAX_FILE_SIZE {
                        return Err(FileSystemError::new(
                            "QuotaExceededError",
                            "the blob exceeds the file size limit",
                        ));
                    }
                    bytes.extend_from_slice(&data);
                } else {
                    return Err(FileSystemError::new(
                        "NotReadableError",
                        "the file was removed",
                    ));
                }
            }
            bytes
        }
    };
    let write_position = position.unwrap_or(state.seek_offset);
    let end = write_position.saturating_add(bytes.len() as u64);
    if write_position > MAX_FILE_SIZE || end > MAX_FILE_SIZE {
        return Err(FileSystemError::new(
            "QuotaExceededError",
            "the write exceeds the file size limit",
        ));
    }
    Ok(bytes)
}

impl FileSystemManager {
    pub(super) fn drop_writable_state(&mut self, stream_id: FileSystemId) {
        if let Some(state) = self.writables.remove(&stream_id)
            && state.open
        {
            self.file_entry_lock_release(state.entry);
        }
    }

    /// Validates and collects every file reference in a record for
    /// IndexedDB's put(value, key) algorithm.
    pub(super) fn prepare_create_writable(
        &mut self,
        content_process: Uuid,
        storage_key: &str,
        locator: &SignedLocator,
    ) -> Result<(u64, PathBuf, PathBuf, PathBuf), FileSystemError> {
        let entry_id = self.read_locator_checked(content_process, storage_key, locator)?;
        let entry = self
            .entries
            .get(&entry_id)
            .cloned()
            .ok_or_else(|| FileSystemError::new("NotFoundError", "the file does not exist"))?;
        if entry.kind != FileSystemHandleKind::File {
            return Err(FileSystemError::new("TypeMismatchError", "not a file"));
        }
        if !matches!(entry.lock, LOCK_OPEN | LOCK_SHARED) {
            return Err(FileSystemError::new(
                "NoModificationAllowedError",
                "the file is locked",
            ));
        }
        let swap_directory = self.root.join("filesystem").join("swap");
        let swap_path = swap_directory.join(format!("swap-{}.bin", Uuid::new_v4()));
        Ok((
            entry_id,
            self.entry_data_path(&entry),
            swap_directory,
            swap_path,
        ))
    }

    fn prepare_write_blob_copy(
        &self,
        content_process: Uuid,
        storage_key: &str,
        blob: &SerializedBlob,
        state: &WritableState,
        position: Option<u64>,
    ) -> Result<WriteBlobCopyPreparation, FileSystemError> {
        if !self.storage_key_is_authorized(content_process, storage_key) {
            return Err(FileSystemError::new(
                "SecurityError",
                "the storage key is not authorized",
            ));
        }
        let mut total_length = 0u64;
        let mut segments = Vec::new();
        let mut entry_ids = HashSet::new();
        for part in &blob.byte_sequence {
            match part {
                SerializedBlobPart::Bytes(data) => {
                    total_length = total_length.saturating_add(data.len() as u64);
                    segments.push(WriteSegment::Bytes(data.clone()));
                }
                SerializedBlobPart::File {
                    snapshot_state,
                    offset,
                    length,
                } => {
                    let Some(entry) = self.entries.get(&snapshot_state.entry) else {
                        return Err(FileSystemError::new(
                            "NotFoundError",
                            "the file was removed",
                        ));
                    };
                    if entry.storage_key != storage_key
                        || !self.storage_key_is_authorized(content_process, &entry.storage_key)
                    {
                        return Err(FileSystemError::new(
                            "SecurityError",
                            "the file reference belongs to another storage key",
                        ));
                    }
                    if !self.verify_reference(entry, snapshot_state) {
                        return Err(FileSystemError::new(
                            "NotReadableError",
                            "the file reference is not valid",
                        ));
                    }
                    if !entry.present || entry.kind != FileSystemHandleKind::File {
                        return Err(FileSystemError::new(
                            "NotFoundError",
                            "the file was removed",
                        ));
                    }
                    if entry.version != snapshot_state.version {
                        return Err(FileSystemError::new("NotReadableError", "the file changed"));
                    }
                    entry_ids.insert(snapshot_state.entry);
                    total_length = total_length.saturating_add(*length);
                    segments.push(WriteSegment::File(FileReadSpec {
                        path: self.entry_data_path(entry),
                        offset: *offset,
                        length: *length,
                    }));
                }
            }
        }
        let write_position = position.unwrap_or(state.seek_offset);
        let end = write_position.saturating_add(total_length);
        if write_position > MAX_FILE_SIZE || total_length > MAX_FILE_SIZE || end > MAX_FILE_SIZE {
            return Err(FileSystemError::new(
                "QuotaExceededError",
                "the write exceeds the file size limit",
            ));
        }
        for entry_id in &entry_ids {
            let entry = self
                .entries
                .get(entry_id)
                .ok_or_else(|| FileSystemError::new("NotReadableError", "the file was removed"))?;
            if !matches!(entry.lock, LOCK_OPEN | LOCK_SHARED) {
                return Err(FileSystemError::new(
                    "NotReadableError",
                    "the file is locked",
                ));
            }
        }
        let collect_chunks = blob.byte_sequence.len() == 1
            && matches!(blob.byte_sequence[0], SerializedBlobPart::File { .. });
        Ok((segments, write_position, collect_chunks))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn begin_write_chunk(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        env: EventLoopId,
        content_process: Uuid,
        request_storage_key: &str,
        stream_id: FileSystemId,
        chunk: FileSystemWriteChunk,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
    ) -> Option<ActiveOperation> {
        let state = match self.writable_owned(content_process, env, request_storage_key, stream_id)
        {
            Ok(state) => state,
            Err(error) => {
                self.settle(&reply, call, Err(error));
                return None;
            }
        };
        match chunk {
            FileSystemWriteChunk::Write {
                data: FileSystemWriteData::Blob(blob),
                position,
            } if blob
                .byte_sequence
                .iter()
                .any(|part| matches!(part, SerializedBlobPart::File { .. })) =>
            {
                let prepared = self.prepare_write_blob_copy(
                    content_process,
                    request_storage_key,
                    &blob,
                    &state,
                    position,
                );
                let swap_path = state.swap_path;
                match prepared {
                    Ok(prepared) => {
                        self.submit_operation_io(
                            storage_key,
                            operation_id,
                            move || -> Result<WriteChunkDisk, FileSystemError> {
                                let result = write_blob_copy_to_swap(&swap_path, prepared);
                                if result.is_err() {
                                    remove_swap_file(&swap_path);
                                }
                                result.map(|(seek_end, chunks)| WriteChunkDisk {
                                    seek_end: Some(seek_end),
                                    chunks,
                                })
                            },
                        );
                    }
                    Err(error) => {
                        self.submit_operation_io(
                            storage_key,
                            operation_id,
                            move || -> Result<WriteChunkDisk, FileSystemError> {
                                remove_swap_file(&swap_path);
                                Err(error)
                            },
                        );
                    }
                }
                Some(ActiveOperation::WriteChunk {
                    env,
                    stream_id,
                    reply,
                    call,
                    kind: WriteChunkKind::BlobCopy,
                })
            }
            FileSystemWriteChunk::Write { data, position } => {
                let inline = prepare_write_inline(data, &state, position);
                let write_position = position.unwrap_or(state.seek_offset);
                let swap_path = state.swap_path;
                match inline {
                    Ok(data_bytes) => {
                        self.submit_operation_io(
                            storage_key,
                            operation_id,
                            move || -> Result<WriteChunkDisk, FileSystemError> {
                                let result =
                                    write_inline_to_swap(&swap_path, &data_bytes, write_position);
                                if result.is_err() {
                                    remove_swap_file(&swap_path);
                                }
                                result.map(|seek_end| WriteChunkDisk {
                                    seek_end: Some(seek_end),
                                    chunks: Vec::new(),
                                })
                            },
                        );
                    }
                    Err(error) => {
                        self.submit_operation_io(
                            storage_key,
                            operation_id,
                            move || -> Result<WriteChunkDisk, FileSystemError> {
                                remove_swap_file(&swap_path);
                                Err(error)
                            },
                        );
                    }
                }
                Some(ActiveOperation::WriteChunk {
                    env,
                    stream_id,
                    reply,
                    call,
                    kind: WriteChunkKind::Inline,
                })
            }
            FileSystemWriteChunk::Seek { position } => {
                if let Some(state) = self.writables.get_mut(&stream_id) {
                    state.seek_offset = position;
                }
                self.trace_event(storage_key, "WriteAChunkSteps", vec![env.to_string()]);
                self.settle(&reply, call, Ok(FileSystemTaskValue::Undefined));
                None
            }
            FileSystemWriteChunk::Truncate { size } => {
                let swap_path = state.swap_path;
                if size > MAX_FILE_SIZE {
                    let error = FileSystemError::new(
                        "QuotaExceededError",
                        "the truncate exceeds the file size limit",
                    );
                    self.submit_operation_io(
                        storage_key,
                        operation_id,
                        move || -> Result<WriteChunkDisk, FileSystemError> {
                            remove_swap_file(&swap_path);
                            Err(error)
                        },
                    );
                } else {
                    self.submit_operation_io(
                        storage_key,
                        operation_id,
                        move || -> Result<WriteChunkDisk, FileSystemError> {
                            let result = truncate_swap(&swap_path, size);
                            if result.is_err() {
                                remove_swap_file(&swap_path);
                            }
                            result.map(|()| WriteChunkDisk {
                                seek_end: None,
                                chunks: Vec::new(),
                            })
                        },
                    );
                }
                Some(ActiveOperation::WriteChunk {
                    env,
                    stream_id,
                    reply,
                    call,
                    kind: WriteChunkKind::Truncate { size },
                })
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn complete_write_chunk(
        &mut self,
        storage_key: &str,
        env: EventLoopId,
        stream_id: FileSystemId,
        reply: &FileSystemReplyTarget,
        call: FileSystemId,
        kind: WriteChunkKind,
        result: Result<WriteChunkDisk, FileSystemError>,
    ) {
        self.trace_event(storage_key, "WriteAChunkSteps", vec![env.to_string()]);
        match result {
            Ok(outcome) => {
                for chunk in outcome.chunks {
                    self.trace_event(
                        storage_key,
                        "WriteCopyChunk",
                        vec![env.to_string(), stream_id.to_string(), chunk],
                    );
                }
                if let Some(state) = self.writables.get_mut(&stream_id) {
                    match kind {
                        WriteChunkKind::Truncate { size } => {
                            if state.seek_offset > size {
                                state.seek_offset = size;
                            }
                        }
                        WriteChunkKind::BlobCopy | WriteChunkKind::Inline => {
                            if let Some(seek_end) = outcome.seek_end {
                                state.seek_offset = seek_end;
                            }
                        }
                    }
                }
                self.settle(reply, call, Ok(FileSystemTaskValue::Undefined));
            }
            Err(error) => {
                self.drop_writable_state(stream_id);
                self.settle(reply, call, Err(error));
            }
        }
    }

    pub(super) fn writable_owned(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        storage_key: &str,
        stream_id: FileSystemId,
    ) -> Result<WritableState, FileSystemError> {
        let Some(state) = self.writables.get(&stream_id).cloned() else {
            return Err(FileSystemError::new(
                "TypeMismatchError",
                "the stream is not valid",
            ));
        };
        if !state.open
            || state.content_process != content_process
            || state.env != env
            || state.storage_key != storage_key
        {
            return Err(FileSystemError::new(
                "TypeMismatchError",
                "the stream is not valid",
            ));
        }
        Ok(state)
    }
}
