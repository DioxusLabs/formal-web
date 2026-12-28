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
use super::io::FileSystemIoOperation;
use super::persistence::now_ms;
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

pub(super) type WriteBlobCopyPreparation = (Vec<WriteSegment>, u64, bool);
type CloseWritablePreparation = (WritableState, PathBuf, u64, i64, Vec<u8>, PathBuf);

pub(super) enum WriteSegment {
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

pub(super) fn write_blob_copy_to_swap(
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

pub(super) fn write_inline_to_swap(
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

pub(super) fn truncate_swap(swap_path: &Path, size: u64) -> Result<(), FileSystemError> {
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

    /// <https://fs.spec.whatwg.org/#dom-filesystemfilehandle-createwritable>
    #[allow(clippy::too_many_arguments)]
    pub(super) fn create_writable(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        content_process: Uuid,
        env: EventLoopId,
        request_storage_key: String,
        locator: SignedLocator,
        keep_existing_data: bool,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
    ) -> Option<ActiveOperation> {
        self.trace_start(storage_key, env);
        // Step 5.1: Let entry be the result of locating an entry given locator.
        // Step 5.2: Let accessResult be the result of running entry’s request access given "readwrite".
        // Step 5.5: Assert: entry is a file entry.
        // Step 5.6: Let lockResult be the result of taking a lock with "shared" on entry.
        let prepared =
            self.prepare_create_writable(content_process, &request_storage_key, &locator);
        match prepared {
            Ok((entry_id, entry_path, swap_directory, swap_path)) => {
                // Step 5.7.3.1: Set stream’s [[buffer]] to a copy of entry’s binary data.
                self.submit_operation_io(
                    storage_key,
                    operation_id,
                    FileSystemIoOperation::CreateWritableSwap {
                        swap_directory,
                        entry_path,
                        swap_path: swap_path.clone(),
                        keep_existing_data,
                    },
                );
                Some(ActiveOperation::CreateWritable {
                    env,
                    content_process,
                    request_storage_key,
                    reply,
                    call,
                    entry_id,
                    swap_path,
                })
            }
            Err(error) => {
                self.trace_event(
                    storage_key,
                    "CreateWritableSteps",
                    vec![env.to_string(), String::from("0")],
                );
                self.settle(&reply, call, Err(error));
                None
            }
        }
    }

    /// <https://fs.spec.whatwg.org/#create-a-new-filesystemwritablefilestream>
    #[allow(clippy::too_many_arguments)]
    pub(super) fn close_writable(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        content_process: Uuid,
        env: EventLoopId,
        request_storage_key: String,
        stream_id: FileSystemId,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
    ) -> Option<ActiveOperation> {
        self.trace_start(storage_key, env);
        // Step 4.2.1: Let accessResult be the result of running file’s query access given "readwrite".
        // Step 4.2.2.3: Set stream’s [[file]]’s binary data to stream’s [[buffer]].
        // Step 4.2.2.4.1: Release the lock on stream’s [[file]].
        let prepared = (|| -> Result<CloseWritablePreparation, FileSystemError> {
            let state =
                self.writable_owned(content_process, env, &request_storage_key, stream_id)?;
            let entry = self
                .entries
                .get(&state.entry)
                .cloned()
                .ok_or_else(|| FileSystemError::new("NotReadableError", "the file is gone"))?;
            assert!(
                entry.present,
                "LockedEntriesArePresent: close writes absent entry {}",
                state.entry
            );
            assert!(
                entry.lock != LOCK_OPEN,
                "ContentsChangeUnderALock: close writes entry {} without a lock",
                state.entry
            );
            let new_version = entry.version + 1;
            let new_last_modified = now_ms();
            let disk_path = self.entry_data_path(&entry);
            let mut persisted = self.persisted_entries_for(&request_storage_key);
            if let Some(persisted_entry) = persisted.iter_mut().find(|item| item.id == entry.id) {
                persisted_entry.version = new_version;
                persisted_entry.last_modified_ms = new_last_modified;
            }
            let table_bytes = self.serialize_persisted_table(&request_storage_key, persisted)?;
            Ok((
                state,
                disk_path,
                new_version,
                new_last_modified,
                table_bytes,
                self.root.clone(),
            ))
        })();
        match prepared {
            Ok((state, disk_path, new_version, new_last_modified, table_bytes, root)) => {
                let swap_path = state.swap_path.clone();
                let storage_key_inner = state.storage_key.clone();
                let entry_id = state.entry;
                self.submit_operation_io(
                    storage_key,
                    operation_id,
                    FileSystemIoOperation::CloseWritable {
                        swap_path: swap_path.clone(),
                        disk_path,
                        root,
                        storage_key: storage_key_inner,
                        table_bytes,
                    },
                );
                Some(ActiveOperation::CloseWritable {
                    env,
                    stream_id,
                    reply,
                    call,
                    entry_id,
                    new_version,
                    new_last_modified,
                })
            }
            Err(error) => {
                self.trace_event(
                    storage_key,
                    "CloseAlgorithmSteps",
                    vec![env.to_string(), String::from("true")],
                );
                self.settle(&reply, call, Err(error));
                None
            }
        }
    }

    /// <https://fs.spec.whatwg.org/#create-a-new-filesystemwritablefilestream>
    pub(super) fn abort_writable(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        content_process: Uuid,
        env: EventLoopId,
        stream_id: FileSystemId,
    ) -> Option<ActiveOperation> {
        self.trace_start(storage_key, env);
        // Step 5.1.1: Release the lock on stream’s [[file]].
        let swap_path = self
            .writables
            .get(&stream_id)
            .filter(|state| {
                state.open && state.content_process == content_process && state.env == env
            })
            .map(|state| state.swap_path.clone());
        match swap_path {
            Some(path) => {
                self.submit_operation_io(
                    storage_key,
                    operation_id,
                    FileSystemIoOperation::RemoveSwapFiles { paths: vec![path] },
                );
                Some(ActiveOperation::AbortWritable { env, stream_id })
            }
            None => {
                self.trace_event(storage_key, "AbortAlgorithmSteps", vec![env.to_string()]);
                None
            }
        }
    }

    /// <https://fs.spec.whatwg.org/#dom-filesystemfilehandle-createwritable>
    pub(super) fn prepare_create_writable(
        &mut self,
        content_process: Uuid,
        storage_key: &str,
        locator: &SignedLocator,
    ) -> Result<(u64, PathBuf, PathBuf, PathBuf), FileSystemError> {
        // Step 5.1: Let entry be the result of locating an entry given locator.
        let entry_id = self.read_locator_checked(content_process, storage_key, locator)?;
        let entry = self
            .entries
            .get(&entry_id)
            .cloned()
            .ok_or_else(|| FileSystemError::new("NotFoundError", "the file does not exist"))?;
        // Step 5.5: Assert: entry is a file entry.
        if entry.kind != FileSystemHandleKind::File {
            return Err(FileSystemError::new("TypeMismatchError", "not a file"));
        }
        // Step 5.6: Let lockResult be the result of taking a lock with "shared" on entry.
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

    /// Resolves the Blob parts of a write-a-chunk command to in-memory bytes or
    /// referenced file ranges (<https://fs.spec.whatwg.org/#write-a-chunk> steps
    /// 3.2.3.7.1 and 3.2.3.8).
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

    /// <https://fs.spec.whatwg.org/#write-a-chunk>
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
        // Step 3.2.2: Let command be input["type"] if input is a dictionary; otherwise "write".
        let state = match self.writable_owned(content_process, env, request_storage_key, stream_id)
        {
            Ok(state) => state,
            Err(error) => {
                self.settle(&reply, call, Err(error));
                return None;
            }
        };
        match chunk {
            // Step 3.2.3: If command is "write":
            // Step 3.2.3.7: Otherwise, if data is a Blob:
            // Step 3.2.3.7.1: Let dataBytes be the result of performing the read operation on data. If this throws an exception, reject p with that exception and abort these steps.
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
                let preparation_error = match prepared {
                    Ok(prepared) => {
                        self.submit_operation_io(
                            storage_key,
                            operation_id,
                            FileSystemIoOperation::WriteBlobCopy {
                                swap_path: swap_path.clone(),
                                prepared,
                            },
                        );
                        None
                    }
                    Err(error) => {
                        self.submit_operation_io(
                            storage_key,
                            operation_id,
                            FileSystemIoOperation::RemoveSwapFiles {
                                paths: vec![swap_path.clone()],
                            },
                        );
                        Some(error)
                    }
                };
                Some(ActiveOperation::WriteChunk {
                    env,
                    stream_id,
                    reply,
                    call,
                    kind: WriteChunkKind::BlobCopy,
                    preparation_error,
                })
            }
            // Step 3.2.3.6: If data is a BufferSource, let dataBytes be a copy of data.
            // Step 3.2.3.8.2: Let dataBytes be the result of UTF-8 encoding data.
            FileSystemWriteChunk::Write { data, position } => {
                let inline = prepare_write_inline(data, &state, position);
                let write_position = position.unwrap_or(state.seek_offset);
                let swap_path = state.swap_path;
                let preparation_error = match inline {
                    Ok(data_bytes) => {
                        self.submit_operation_io(
                            storage_key,
                            operation_id,
                            FileSystemIoOperation::WriteInline {
                                swap_path: swap_path.clone(),
                                data: data_bytes,
                                write_position,
                            },
                        );
                        None
                    }
                    Err(error) => {
                        self.submit_operation_io(
                            storage_key,
                            operation_id,
                            FileSystemIoOperation::RemoveSwapFiles {
                                paths: vec![swap_path.clone()],
                            },
                        );
                        Some(error)
                    }
                };
                Some(ActiveOperation::WriteChunk {
                    env,
                    stream_id,
                    reply,
                    call,
                    kind: WriteChunkKind::Inline,
                    preparation_error,
                })
            }
            // Step 3.2.4.3: Set stream’s [[seekOffset]] to chunk["position"].
            FileSystemWriteChunk::Seek { position } => {
                if let Some(state) = self.writables.get_mut(&stream_id) {
                    state.seek_offset = position;
                }
                self.trace_event(storage_key, "WriteAChunkSteps", vec![env.to_string()]);
                self.settle(&reply, call, Ok(FileSystemTaskValue::Undefined));
                None
            }
            // Step 3.2.5.5: If newSize is larger than oldSize:
            // Step 3.2.5.6: Otherwise, if newSize is smaller than oldSize:
            // Step 3.2.5.7: If stream’s [[seekOffset]] is bigger than newSize, set stream’s [[seekOffset]] to newSize.
            FileSystemWriteChunk::Truncate { size } => {
                let swap_path = state.swap_path;
                let preparation_error = if size > MAX_FILE_SIZE {
                    self.submit_operation_io(
                        storage_key,
                        operation_id,
                        FileSystemIoOperation::RemoveSwapFiles {
                            paths: vec![swap_path.clone()],
                        },
                    );
                    Some(FileSystemError::new(
                        "QuotaExceededError",
                        "the truncate exceeds the file size limit",
                    ))
                } else {
                    self.submit_operation_io(
                        storage_key,
                        operation_id,
                        FileSystemIoOperation::TruncateSwap {
                            swap_path: swap_path.clone(),
                            size,
                        },
                    );
                    None
                };
                Some(ActiveOperation::WriteChunk {
                    env,
                    stream_id,
                    reply,
                    call,
                    kind: WriteChunkKind::Truncate { size },
                    preparation_error,
                })
            }
        }
    }

    /// <https://fs.spec.whatwg.org/#write-a-chunk>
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
        // Step 3.2.3.15: Set stream’s [[seekOffset]] to writePosition + data’s length.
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
