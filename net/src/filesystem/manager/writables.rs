use std::collections::HashSet;
use std::fs;
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use ipc_messages::content::EventLoopId;
use ipc_messages::filesystem::{
    FileSystemError, FileSystemHandleKind, FileSystemId, FileSystemReplyTarget,
    FileSystemTaskValue, FileSystemWriteChunk, FileSystemWriteData, SerializedBlobPart,
    SignedLocator,
};
use uuid::Uuid;

use super::blob_reads::{FileReadSpec, open_reference_file};
use super::{
    FileSystemJobRun, FileSystemManager, LOCK_OPEN, LOCK_SHARED, MAX_FILE_SIZE, STREAM_CHUNK_SIZE,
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

fn write_chunk_error_job(
    key: String,
    env: EventLoopId,
    stream_id: FileSystemId,
    reply: FileSystemReplyTarget,
    call: FileSystemId,
    error: FileSystemError,
    swap_cleanup: Option<PathBuf>,
) -> FileSystemJobRun {
    Box::new(move || {
        if let Some(path) = &swap_cleanup {
            remove_swap_file(path);
        }
        Box::new(move |manager| {
            manager.drop_writable_state(stream_id);
            manager.trace_event(&key, "WriteAChunkSteps", vec![env.to_string()]);
            manager.settle(&reply, call, Err(error));
        })
    })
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
        _keep_existing_data: bool,
    ) -> Result<(u64, PathBuf, PathBuf, PathBuf, String), FileSystemError> {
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
            storage_key.to_owned(),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn prepare_write_chunk(
        &mut self,
        key: String,
        content_process: Uuid,
        env: EventLoopId,
        storage_key: String,
        stream_id: FileSystemId,
        chunk: FileSystemWriteChunk,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
    ) -> FileSystemJobRun {
        let state = match self.writable_owned(content_process, env, &storage_key, stream_id) {
            Ok(state) => state,
            Err(error) => {
                return Box::new(move || {
                    Box::new(move |manager| {
                        manager.settle(&reply, call, Err(error));
                    })
                });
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
                let prepared = (|| -> Result<WriteBlobCopyPreparation, FileSystemError> {
                    if !self.storage_key_is_authorized(content_process, &storage_key) {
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
                                    || !self.storage_key_is_authorized(
                                        content_process,
                                        &entry.storage_key,
                                    )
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
                                    return Err(FileSystemError::new(
                                        "NotReadableError",
                                        "the file changed",
                                    ));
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
                    if write_position > MAX_FILE_SIZE
                        || total_length > MAX_FILE_SIZE
                        || end > MAX_FILE_SIZE
                    {
                        return Err(FileSystemError::new(
                            "QuotaExceededError",
                            "the write exceeds the file size limit",
                        ));
                    }
                    for entry_id in &entry_ids {
                        let entry = self.entries.get(entry_id).ok_or_else(|| {
                            FileSystemError::new("NotReadableError", "the file was removed")
                        })?;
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
                })();
                let swap_path = state.swap_path.clone();
                Box::new(move || {
                    let result = prepared.and_then(|(segments, write_position, collect_chunks)| {
                        let swap = fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .create(true)
                            .truncate(false)
                            .open(&swap_path)
                            .map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?;
                        let old_size = swap
                            .metadata()
                            .map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?
                            .len();
                        if write_position > old_size {
                            swap.set_len(write_position).map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?;
                        }
                        write_blob_parts_in_chunks(
                            swap,
                            &segments,
                            write_position,
                            old_size,
                            collect_chunks,
                        )
                    });
                    if result.is_err() {
                        remove_swap_file(&swap_path);
                    }
                    Box::new(move |manager| {
                        manager.trace_event(&key, "WriteAChunkSteps", vec![env.to_string()]);
                        match result {
                            Ok((seek_end, chunks)) => {
                                for chunk in chunks {
                                    manager.trace_event(
                                        &key,
                                        "WriteCopyChunk",
                                        vec![env.to_string(), stream_id.to_string(), chunk],
                                    );
                                }
                                if let Some(state) = manager.writables.get_mut(&stream_id) {
                                    state.seek_offset = seek_end;
                                }
                                manager.settle(&reply, call, Ok(FileSystemTaskValue::Undefined));
                            }
                            Err(error) => {
                                manager.drop_writable_state(stream_id);
                                manager.settle(&reply, call, Err(error));
                            }
                        }
                    })
                })
            }
            FileSystemWriteChunk::Write { data, position } => {
                let inline = (|| -> Result<Vec<u8>, FileSystemError> {
                    let bytes = match data {
                        FileSystemWriteData::Bytes(bytes) => bytes.into_vec(),
                        FileSystemWriteData::Text(text) => text.into_bytes(),
                        FileSystemWriteData::Blob(blob) => {
                            let mut bytes = Vec::new();
                            for part in blob.byte_sequence {
                                if let SerializedBlobPart::Bytes(data) = part {
                                    if bytes.len().saturating_add(data.len()) as u64 > MAX_FILE_SIZE
                                    {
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
                })();
                let write_position = position.unwrap_or(state.seek_offset);
                let swap_path = state.swap_path.clone();
                Box::new(move || {
                    let result = inline.and_then(|data_bytes| {
                        let end = write_position + data_bytes.len() as u64;
                        let mut file = fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .create(true)
                            .truncate(false)
                            .open(&swap_path)
                            .map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?;
                        let old_size = file
                            .metadata()
                            .map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?
                            .len();
                        if write_position > old_size {
                            file.set_len(write_position).map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?;
                        }
                        file.seek(SeekFrom::Start(write_position))
                            .map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?;
                        file.write_all(&data_bytes).map_err(|error| {
                            FileSystemError::new("UnknownError", &error.to_string())
                        })?;
                        file.set_len(old_size.max(end)).map_err(|error| {
                            FileSystemError::new("UnknownError", &error.to_string())
                        })?;
                        Ok(end)
                    });
                    if result.is_err() {
                        remove_swap_file(&swap_path);
                    }
                    Box::new(move |manager| {
                        manager.trace_event(&key, "WriteAChunkSteps", vec![env.to_string()]);
                        match result {
                            Ok(end) => {
                                if let Some(state) = manager.writables.get_mut(&stream_id) {
                                    state.seek_offset = end;
                                }
                                manager.settle(&reply, call, Ok(FileSystemTaskValue::Undefined));
                            }
                            Err(error) => {
                                manager.drop_writable_state(stream_id);
                                manager.settle(&reply, call, Err(error));
                            }
                        }
                    })
                })
            }
            FileSystemWriteChunk::Seek { position } => Box::new(move || {
                Box::new(move |manager| {
                    if let Some(state) = manager.writables.get_mut(&stream_id) {
                        state.seek_offset = position;
                    }
                    manager.trace_event(&key, "WriteAChunkSteps", vec![env.to_string()]);
                    manager.settle(&reply, call, Ok(FileSystemTaskValue::Undefined));
                })
            }),
            FileSystemWriteChunk::Truncate { size } => {
                if size > MAX_FILE_SIZE {
                    let error = FileSystemError::new(
                        "QuotaExceededError",
                        "the truncate exceeds the file size limit",
                    );
                    return write_chunk_error_job(
                        key,
                        env,
                        stream_id,
                        reply,
                        call,
                        error,
                        Some(state.swap_path),
                    );
                }
                let swap_path = state.swap_path.clone();
                Box::new(move || {
                    let result = (|| -> Result<(), FileSystemError> {
                        let file = fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .create(true)
                            .truncate(false)
                            .open(&swap_path)
                            .map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?;
                        file.set_len(size).map_err(|error| {
                            FileSystemError::new("UnknownError", &error.to_string())
                        })?;
                        Ok(())
                    })();
                    if result.is_err() {
                        remove_swap_file(&swap_path);
                    }
                    Box::new(move |manager| {
                        manager.trace_event(&key, "WriteAChunkSteps", vec![env.to_string()]);
                        match result {
                            Ok(()) => {
                                if let Some(state) = manager.writables.get_mut(&stream_id)
                                    && state.seek_offset > size
                                {
                                    state.seek_offset = size;
                                }
                                manager.settle(&reply, call, Ok(FileSystemTaskValue::Undefined));
                            }
                            Err(error) => {
                                manager.drop_writable_state(stream_id);
                                manager.settle(&reply, call, Err(error));
                            }
                        }
                    })
                })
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
