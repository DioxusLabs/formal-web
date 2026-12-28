use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;

use ipc_messages::content::FetchResponse;
use ipc_messages::filesystem::{
    FileReference, FileSystemError, FileSystemHandleKind, SerializedBlob, SerializedBlobPart,
};
use ipc_messages::safe_passing_of_structured_data::SerializedRecord;
use uuid::Uuid;

use super::{
    BlobFetchRequest, CopyRecordRequest, FileSystemJobRun, FileSystemManager, LOCK_OPEN,
    LOCK_SHARED, MAX_FILE_SIZE, STREAM_CHUNK_SIZE,
};

#[derive(Clone)]
pub(super) struct FileReadSpec {
    pub(super) path: PathBuf,
    pub(super) offset: u64,
    pub(super) length: u64,
}

pub(super) enum BlobReadSegment {
    Bytes(Vec<u8>),
    File(FileReadSpec),
}

/// Reads one file-referenced byte range in bounded chunks for
/// <https://w3c.github.io/FileAPI/#snapshot-state> copies.
pub(super) fn read_file_range_in_chunks(
    file: &mut fs::File,
    offset: u64,
    length: u64,
) -> Result<Vec<u8>, FileSystemError> {
    if length > MAX_FILE_SIZE {
        return Err(FileSystemError::new(
            "NotReadableError",
            "the read range is too large",
        ));
    }
    let file_length = file
        .metadata()
        .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?
        .len();
    let start = offset.min(file_length);
    let end = offset.saturating_add(length).min(file_length);
    let total = end.saturating_sub(start);
    if total == 0 {
        return Ok(Vec::new());
    }
    let total = usize::try_from(total)
        .map_err(|_| FileSystemError::new("NotReadableError", "the read range is too large"))?;
    file.seek(SeekFrom::Start(start))
        .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?;
    let mut output = Vec::with_capacity(total.min(STREAM_CHUNK_SIZE));
    let mut remaining = total;
    let mut buffer = [0u8; STREAM_CHUNK_SIZE];
    while remaining > 0 {
        let want = remaining.min(STREAM_CHUNK_SIZE);
        let read = file
            .read(&mut buffer[..want])
            .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?;
        if read == 0 {
            break;
        }
        output.extend_from_slice(&buffer[..read]);
        remaining -= read;
    }
    Ok(output)
}

/// Opens a file reference range and clamps it to the file's current length
/// (<https://w3c.github.io/FileAPI/#snapshot-state>).
pub(super) fn open_reference_file(
    spec: &FileReadSpec,
) -> Result<(fs::File, u64, u64), FileSystemError> {
    let file = fs::File::open(&spec.path)
        .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?;
    let file_length = file
        .metadata()
        .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?
        .len();
    let start = spec.offset.min(file_length);
    let end = spec.offset.saturating_add(spec.length).min(file_length);
    let read_length = end.saturating_sub(start);
    if read_length > MAX_FILE_SIZE {
        return Err(FileSystemError::new(
            "NotReadableError",
            "the read range is too large",
        ));
    }
    Ok((file, start, read_length))
}

/// Reads one file-referenced byte range in one go for
/// <https://w3c.github.io/FileAPI/#readOperation> and blob URL fetches.
pub(super) fn read_open_file_range(
    mut file: fs::File,
    start: u64,
    length: u64,
) -> Result<Vec<u8>, FileSystemError> {
    if length == 0 {
        return Ok(Vec::new());
    }
    let length = usize::try_from(length)
        .map_err(|_| FileSystemError::new("NotReadableError", "the read range is too large"))?;
    file.seek(SeekFrom::Start(start))
        .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?;
    let mut data = vec![0u8; length];
    file.read_exact(&mut data)
        .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?;
    Ok(data)
}

pub(super) fn read_reference_file(spec: &FileReadSpec) -> Result<Vec<u8>, FileSystemError> {
    let (file, start, length) = open_reference_file(spec)?;
    read_open_file_range(file, start, length)
}

/// Reads the prepared byte-sequence parts of a blob URL fetch in one go.
pub(super) fn read_blob_segments(
    segments: Vec<BlobReadSegment>,
) -> Result<Vec<u8>, FileSystemError> {
    let mut bytes = Vec::new();
    for segment in segments {
        let data = match segment {
            BlobReadSegment::Bytes(data) => data,
            BlobReadSegment::File(spec) => read_reference_file(&spec)?,
        };
        if bytes.len().saturating_add(data.len()) as u64 > MAX_FILE_SIZE {
            return Err(FileSystemError::new(
                "QuotaExceededError",
                "the blob exceeds the file size limit",
            ));
        }
        bytes.extend_from_slice(&data);
    }
    Ok(bytes)
}

pub(super) fn format_file_system_error(error: &FileSystemError) -> String {
    format!("{}: {}", error.name, error.message)
}

/// Replaces each file-referenced byte-sequence part of a Blob with the bytes
/// it denotes so the stored snapshot survives later file changes
/// (<https://w3c.github.io/FileAPI/#serialization-steps>); in-memory bytes move
/// through untouched.
fn copy_blob_for_storage(
    blob: SerializedBlob,
    handles: &mut HashMap<u64, fs::File>,
) -> Result<SerializedBlob, FileSystemError> {
    let mut byte_sequence = Vec::with_capacity(blob.byte_sequence.len());
    for part in blob.byte_sequence {
        match part {
            // In-memory bytes move through untouched; net only reads the
            // file-referenced byte-sequence parts.
            SerializedBlobPart::Bytes(data) => {
                byte_sequence.push(SerializedBlobPart::Bytes(data));
            }
            SerializedBlobPart::File {
                snapshot_state,
                offset,
                length,
            } => {
                let Some(file) = handles.get_mut(&snapshot_state.entry) else {
                    return Err(FileSystemError::new(
                        "NotReadableError",
                        "the file was removed",
                    ));
                };
                let data = read_file_range_in_chunks(file, offset, length)?;
                byte_sequence.push(SerializedBlobPart::Bytes(data));
            }
        }
    }
    Ok(SerializedBlob {
        type_: blob.type_,
        byte_sequence,
    })
}

/// Replaces every file-referenced byte-sequence part in a serialized record
/// before IndexedDB's put(value, key) algorithm stores it.
fn replace_file_references(
    record: SerializedRecord,
    handles: &mut HashMap<u64, fs::File>,
) -> Result<SerializedRecord, FileSystemError> {
    match record {
        SerializedRecord::Blob(blob) => Ok(SerializedRecord::Blob(copy_blob_for_storage(
            blob, handles,
        )?)),
        SerializedRecord::File {
            blob,
            name,
            last_modified,
        } => Ok(SerializedRecord::File {
            blob: copy_blob_for_storage(blob, handles)?,
            name,
            last_modified,
        }),
        SerializedRecord::Map(entries) => {
            let mut copied = Vec::with_capacity(entries.len());
            for (key, value) in entries {
                copied.push((
                    replace_file_references(key, handles)?,
                    replace_file_references(value, handles)?,
                ));
            }
            Ok(SerializedRecord::Map(copied))
        }
        SerializedRecord::Set(entries) => {
            let mut copied = Vec::with_capacity(entries.len());
            for entry in entries {
                copied.push(replace_file_references(entry, handles)?);
            }
            Ok(SerializedRecord::Set(copied))
        }
        SerializedRecord::Array { length, properties } => {
            let mut copied = Vec::with_capacity(properties.len());
            for (key, value) in properties {
                copied.push((key, replace_file_references(value, handles)?));
            }
            Ok(SerializedRecord::Array {
                length,
                properties: copied,
            })
        }
        SerializedRecord::Object(properties) => {
            let mut copied = Vec::with_capacity(properties.len());
            for (key, value) in properties {
                copied.push((key, replace_file_references(value, handles)?));
            }
            Ok(SerializedRecord::Object(copied))
        }
        SerializedRecord::Error {
            name,
            message,
            stack,
            cause,
        } => {
            let cause = match cause {
                Some(cause) => Some(Box::new(replace_file_references(*cause, handles)?)),
                None => None,
            };
            Ok(SerializedRecord::Error {
                name,
                message,
                stack,
                cause,
            })
        }
        SerializedRecord::PlatformObject {
            interface_name,
            fields,
        } => {
            let mut copied = HashMap::with_capacity(fields.len());
            for (key, value) in fields {
                copied.insert(key, replace_file_references(value, handles)?);
            }
            Ok(SerializedRecord::PlatformObject {
                interface_name,
                fields: copied,
            })
        }
        other => Ok(other),
    }
}

impl FileSystemManager {
    fn collect_file_entries(
        &self,
        content_process: Uuid,
        storage_key: &str,
        record: &SerializedRecord,
        entries: &mut HashSet<u64>,
    ) -> Result<(), FileSystemError> {
        let check_blob =
            |blob: &SerializedBlob, entries: &mut HashSet<u64>| -> Result<(), FileSystemError> {
                for part in &blob.byte_sequence {
                    if let SerializedBlobPart::File { snapshot_state, .. } = part {
                        let Some(entry) = self.entries.get(&snapshot_state.entry) else {
                            return Err(FileSystemError::new(
                                "NotReadableError",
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
                        if !entry.present
                            || entry.kind != FileSystemHandleKind::File
                            || entry.version != snapshot_state.version
                        {
                            return Err(FileSystemError::new(
                                "NotReadableError",
                                "the file changed or was removed",
                            ));
                        }
                        entries.insert(entry.id);
                    }
                }
                Ok(())
            };
        match record {
            SerializedRecord::Blob(blob) => check_blob(blob, entries)?,
            SerializedRecord::File { blob, .. } => check_blob(blob, entries)?,
            SerializedRecord::Map(entries_vec) => {
                for (key, value) in entries_vec {
                    self.collect_file_entries(content_process, storage_key, key, entries)?;
                    self.collect_file_entries(content_process, storage_key, value, entries)?;
                }
            }
            SerializedRecord::Set(items) => {
                for item in items {
                    self.collect_file_entries(content_process, storage_key, item, entries)?;
                }
            }
            SerializedRecord::Array { properties, .. } | SerializedRecord::Object(properties) => {
                for (_, value) in properties {
                    self.collect_file_entries(content_process, storage_key, value, entries)?;
                }
            }
            SerializedRecord::Error {
                cause: Some(cause), ..
            } => {
                self.collect_file_entries(content_process, storage_key, cause, entries)?;
            }
            SerializedRecord::PlatformObject { fields, .. } => {
                for value in fields.values() {
                    self.collect_file_entries(content_process, storage_key, value, entries)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn reference_read_spec(
        &self,
        content_process: Uuid,
        storage_key: &str,
        reference: &FileReference,
        offset: u64,
        length: u64,
    ) -> Result<FileReadSpec, FileSystemError> {
        if !self.storage_key_is_authorized(content_process, storage_key) {
            return Err(FileSystemError::new(
                "SecurityError",
                "the storage key is not authorized",
            ));
        }
        let Some(entry) = self.entries.get(&reference.entry) else {
            return Err(FileSystemError::new(
                "NotReadableError",
                "the file was removed",
            ));
        };
        if entry.storage_key != storage_key {
            return Err(FileSystemError::new(
                "SecurityError",
                "the file reference belongs to another storage key",
            ));
        }
        if !self.storage_key_is_authorized(content_process, &entry.storage_key) {
            return Err(FileSystemError::new(
                "SecurityError",
                "the file reference belongs to an unauthorized storage key",
            ));
        }
        if !self.verify_reference(entry, reference) {
            return Err(FileSystemError::new(
                "NotReadableError",
                "the file reference is not valid",
            ));
        }
        if !entry.present
            || entry.kind != FileSystemHandleKind::File
            || entry.version != reference.version
        {
            return Err(FileSystemError::new(
                "NotReadableError",
                "the file changed or was removed",
            ));
        }
        Ok(FileReadSpec {
            path: self.entry_data_path(entry),
            offset,
            length,
        })
    }

    pub(super) fn prepare_blob_segments(
        &self,
        content_process: Uuid,
        storage_key: &str,
        blob: &SerializedBlob,
    ) -> Result<Vec<BlobReadSegment>, FileSystemError> {
        let mut segments = Vec::with_capacity(blob.byte_sequence.len());
        for part in &blob.byte_sequence {
            match part {
                SerializedBlobPart::Bytes(data) => {
                    segments.push(BlobReadSegment::Bytes(data.clone()));
                }
                SerializedBlobPart::File {
                    snapshot_state,
                    offset,
                    length,
                } => {
                    let spec = self.reference_read_spec(
                        content_process,
                        storage_key,
                        snapshot_state,
                        *offset,
                        *length,
                    )?;
                    segments.push(BlobReadSegment::File(spec));
                }
            }
        }
        Ok(segments)
    }

    pub(super) fn prepare_blob_fetch(
        &mut self,
        storage_key: &str,
        request: BlobFetchRequest,
    ) -> FileSystemJobRun {
        let BlobFetchRequest {
            request_id,
            content_process,
            storage_key: _,
            blob,
            final_url,
            content_type,
            reply,
        } = request;
        let prepared = if !self.storage_key_is_authorized(content_process, storage_key) {
            Err(FileSystemError::new(
                "SecurityError",
                "the storage key is not authorized",
            ))
        } else {
            self.require_storage_key(storage_key)
                .and_then(|()| self.prepare_blob_segments(content_process, storage_key, &blob))
        };
        Box::new(move || {
            let result = prepared
                .and_then(read_blob_segments)
                .map(|body| FetchResponse {
                    final_url,
                    status: 200,
                    content_type,
                    body,
                })
                .map_err(|error| format_file_system_error(&error));
            Box::new(move |_manager| {
                if let Err(error) = reply.send((request_id, result)) {
                    log::error!("failed to send blob fetch response to net: {error}");
                }
            })
        })
    }

    pub(super) fn prepare_copy_record(
        &mut self,
        storage_key: &str,
        request: CopyRecordRequest,
    ) -> FileSystemJobRun {
        let CopyRecordRequest {
            content_process,
            copy_id,
            record,
            reply,
        } = request;
        let key = storage_key.to_owned();
        let prepared = (|| -> Result<HashMap<u64, PathBuf>, FileSystemError> {
            if !self.storage_key_is_authorized(content_process, storage_key) {
                return Err(FileSystemError::new(
                    "SecurityError",
                    "the storage key is not authorized",
                ));
            }
            self.require_storage_key(storage_key)?;
            let mut entry_ids = HashSet::new();
            self.collect_file_entries(content_process, storage_key, &record, &mut entry_ids)?;
            if entry_ids.is_empty() {
                return Err(FileSystemError::new(
                    "UnknownError",
                    "the copy request holds no file reference",
                ));
            }
            let mut sorted_entries: Vec<u64> = entry_ids.into_iter().collect();
            sorted_entries.sort_unstable();
            let mut paths = HashMap::new();
            for entry_id in &sorted_entries {
                let entry = self.entries.get(entry_id).ok_or_else(|| {
                    FileSystemError::new("NotReadableError", "the file was removed")
                })?;
                if !matches!(entry.lock, LOCK_OPEN | LOCK_SHARED) {
                    return Err(FileSystemError::new(
                        "NotReadableError",
                        "the file is locked",
                    ));
                }
                paths.insert(*entry_id, self.entry_data_path(entry));
            }
            Ok(paths)
        })();
        Box::new(move || {
            let result = prepared.and_then(|paths| {
                let mut handles = HashMap::new();
                for (entry_id, path) in paths {
                    let file = fs::File::open(&path).map_err(|error| {
                        FileSystemError::new("NotReadableError", &error.to_string())
                    })?;
                    handles.insert(entry_id, file);
                }
                replace_file_references(record, &mut handles)
            });
            Box::new(move |manager| {
                if let Err(error) = reply.send((copy_id, result)) {
                    log::error!(
                        "failed to send file system copy reply for process {} storage key {}: {error:?}",
                        content_process,
                        key
                    );
                }
                let _ = manager;
            })
        })
    }
}
