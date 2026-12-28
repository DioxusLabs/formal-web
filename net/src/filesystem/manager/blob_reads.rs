use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::PathBuf;

use ipc::SharedBytes;
use ipc_messages::filesystem::{
    FileReference, FileSystemError, FileSystemHandleKind, SerializedBlob, SerializedBlobPart,
};
use ipc_messages::safe_passing_of_structured_data::SerializedRecord;
use uuid::Uuid;

use super::io::FileSystemIoOperation;
use super::{
    ActiveOperation, FileSystemManager, LOCK_OPEN, LOCK_SHARED, MAX_FILE_SIZE,
    ReferencedReadRequest,
};

#[derive(Clone)]
pub(super) struct FileReadSpec {
    pub(super) path: PathBuf,
    pub(super) offset: u64,
    pub(super) length: u64,
}

pub(super) enum BlobReadPart {
    Bytes(Vec<u8>),
    File,
}

pub(super) struct BlobReadPlan {
    pub(super) parts: Vec<BlobReadPart>,
    pub(super) file_specs: Vec<FileReadSpec>,
    pub(super) inline_length: u64,
}

pub(super) fn bound_referenced_read(
    inline_length: u64,
    clamped: &[(PathBuf, u64, u64)],
) -> Result<(), FileSystemError> {
    let total = clamped.iter().fold(inline_length, |total, (_, _, length)| {
        total.saturating_add(*length)
    });
    if total > MAX_FILE_SIZE {
        return Err(FileSystemError::new(
            "QuotaExceededError",
            "the read exceeds the file size limit",
        ));
    }
    Ok(())
}

pub(super) fn exact_read_specs(clamped: Vec<(PathBuf, u64, u64)>) -> Vec<FileReadSpec> {
    clamped
        .into_iter()
        .map(|(path, offset, length)| FileReadSpec {
            path,
            offset,
            length,
        })
        .collect()
}

pub(super) fn assemble_blob_read(
    plan: BlobReadPlan,
    file_ranges: Vec<Vec<u8>>,
) -> Result<Vec<u8>, FileSystemError> {
    let mut bytes = Vec::new();
    let mut file_ranges = file_ranges.into_iter();
    for part in plan.parts {
        let data = match part {
            BlobReadPart::Bytes(data) => data,
            BlobReadPart::File => file_ranges
                .next()
                .expect("blob file range result is present"),
        };
        if bytes.len().saturating_add(data.len()) as u64 > MAX_FILE_SIZE {
            return Err(FileSystemError::new(
                "QuotaExceededError",
                "the blob exceeds the file size limit",
            ));
        }
        bytes.extend_from_slice(&data);
    }
    assert!(
        file_ranges.next().is_none(),
        "blob file range result count matches the plan"
    );
    Ok(bytes)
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

pub(super) fn format_file_system_error(error: &FileSystemError) -> String {
    format!("{}: {}", error.name, error.message)
}

pub(super) struct CopyRecordPlan {
    pub(super) record: SerializedRecord,
    pub(super) file_specs: Vec<FileReadSpec>,
    pub(super) inline_length: u64,
}

fn blob_inline_length(blob: &SerializedBlob) -> u64 {
    blob.byte_sequence
        .iter()
        .fold(0u64, |total, part| match part {
            SerializedBlobPart::Bytes(data) => total.saturating_add(data.len() as u64),
            SerializedBlobPart::File { .. } => total,
        })
}

fn record_inline_byte_length(record: &SerializedRecord) -> u64 {
    match record {
        SerializedRecord::Blob(blob) => blob_inline_length(blob),
        SerializedRecord::File { blob, .. } => blob_inline_length(blob),
        SerializedRecord::ArrayBuffer { data, .. }
        | SerializedRecord::SharedArrayBuffer { data, .. } => data.len() as u64,
        SerializedRecord::ArrayBufferView {
            buffer_serialized, ..
        } => record_inline_byte_length(buffer_serialized),
        SerializedRecord::Map(entries) => entries.iter().fold(0u64, |total, (key, value)| {
            total
                .saturating_add(record_inline_byte_length(key))
                .saturating_add(record_inline_byte_length(value))
        }),
        SerializedRecord::Set(entries) => entries.iter().fold(0u64, |total, entry| {
            total.saturating_add(record_inline_byte_length(entry))
        }),
        SerializedRecord::Array { properties, .. } | SerializedRecord::Object(properties) => {
            properties.iter().fold(0u64, |total, (_, value)| {
                total.saturating_add(record_inline_byte_length(value))
            })
        }
        SerializedRecord::Error {
            cause: Some(cause), ..
        } => record_inline_byte_length(cause),
        SerializedRecord::PlatformObject { fields, .. } => {
            fields.values().fold(0u64, |total, value| {
                total.saturating_add(record_inline_byte_length(value))
            })
        }
        _ => 0,
    }
}

fn collect_blob_file_specs(
    blob: &SerializedBlob,
    paths: &HashMap<u64, PathBuf>,
    specs: &mut Vec<FileReadSpec>,
) -> Result<(), FileSystemError> {
    for part in &blob.byte_sequence {
        if let SerializedBlobPart::File {
            snapshot_state,
            offset,
            length,
        } = part
        {
            let path = paths
                .get(&snapshot_state.entry)
                .cloned()
                .ok_or_else(|| FileSystemError::new("NotReadableError", "the file was removed"))?;
            specs.push(FileReadSpec {
                path,
                offset: *offset,
                length: *length,
            });
        }
    }
    Ok(())
}

fn collect_record_file_specs(
    record: &SerializedRecord,
    paths: &HashMap<u64, PathBuf>,
    specs: &mut Vec<FileReadSpec>,
) -> Result<(), FileSystemError> {
    match record {
        SerializedRecord::Blob(blob) => collect_blob_file_specs(blob, paths, specs)?,
        SerializedRecord::File { blob, .. } => collect_blob_file_specs(blob, paths, specs)?,
        SerializedRecord::Map(entries) => {
            for (key, value) in entries {
                collect_record_file_specs(key, paths, specs)?;
                collect_record_file_specs(value, paths, specs)?;
            }
        }
        SerializedRecord::Set(entries) => {
            for entry in entries {
                collect_record_file_specs(entry, paths, specs)?;
            }
        }
        SerializedRecord::Array { properties, .. } | SerializedRecord::Object(properties) => {
            for (_, value) in properties {
                collect_record_file_specs(value, paths, specs)?;
            }
        }
        SerializedRecord::Error {
            cause: Some(cause), ..
        } => collect_record_file_specs(cause, paths, specs)?,
        SerializedRecord::PlatformObject { fields, .. } => {
            for value in fields.values() {
                collect_record_file_specs(value, paths, specs)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn copy_blob_for_storage(
    blob: SerializedBlob,
    file_ranges: &mut std::vec::IntoIter<Vec<u8>>,
) -> SerializedBlob {
    let byte_sequence = blob
        .byte_sequence
        .into_iter()
        .map(|part| match part {
            SerializedBlobPart::Bytes(data) => SerializedBlobPart::Bytes(data),
            SerializedBlobPart::File { .. } => {
                SerializedBlobPart::Bytes(file_ranges.next().expect("record file range is present"))
            }
        })
        .collect();
    SerializedBlob {
        type_: blob.type_,
        byte_sequence,
    }
}

fn replace_file_references(
    record: SerializedRecord,
    file_ranges: &mut std::vec::IntoIter<Vec<u8>>,
) -> SerializedRecord {
    match record {
        SerializedRecord::Blob(blob) => {
            SerializedRecord::Blob(copy_blob_for_storage(blob, file_ranges))
        }
        SerializedRecord::File {
            blob,
            name,
            last_modified,
        } => SerializedRecord::File {
            blob: copy_blob_for_storage(blob, file_ranges),
            name,
            last_modified,
        },
        SerializedRecord::Map(entries) => SerializedRecord::Map(
            entries
                .into_iter()
                .map(|(key, value)| {
                    (
                        replace_file_references(key, file_ranges),
                        replace_file_references(value, file_ranges),
                    )
                })
                .collect(),
        ),
        SerializedRecord::Set(entries) => SerializedRecord::Set(
            entries
                .into_iter()
                .map(|entry| replace_file_references(entry, file_ranges))
                .collect(),
        ),
        SerializedRecord::Array { length, properties } => SerializedRecord::Array {
            length,
            properties: properties
                .into_iter()
                .map(|(key, value)| (key, replace_file_references(value, file_ranges)))
                .collect(),
        },
        SerializedRecord::Object(properties) => SerializedRecord::Object(
            properties
                .into_iter()
                .map(|(key, value)| (key, replace_file_references(value, file_ranges)))
                .collect(),
        ),
        SerializedRecord::Error {
            name,
            message,
            stack,
            cause,
        } => SerializedRecord::Error {
            name,
            message,
            stack,
            cause: cause.map(|cause| Box::new(replace_file_references(*cause, file_ranges))),
        },
        SerializedRecord::PlatformObject {
            interface_name,
            fields,
        } => SerializedRecord::PlatformObject {
            interface_name,
            fields: fields
                .into_iter()
                .map(|(key, value)| (key, replace_file_references(value, file_ranges)))
                .collect(),
        },
        other => other,
    }
}

pub(super) fn assemble_copy_record(
    plan: CopyRecordPlan,
    file_ranges: Vec<Vec<u8>>,
) -> Result<SerializedRecord, FileSystemError> {
    let copied_length = file_ranges.iter().fold(plan.inline_length, |total, bytes| {
        total.saturating_add(bytes.len() as u64)
    });
    if copied_length > MAX_FILE_SIZE {
        return Err(FileSystemError::new(
            "QuotaExceededError",
            "the record exceeds the file size limit",
        ));
    }
    let mut file_ranges = file_ranges.into_iter();
    let record = replace_file_references(plan.record, &mut file_ranges);
    assert!(
        file_ranges.next().is_none(),
        "record file range result count matches the plan"
    );
    Ok(record)
}

impl FileSystemManager {
    /// Reads the referenced bytes for the FileReaderSync read methods synchronously
    /// over their reply channel.
    pub(super) fn read_blob_sync(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        content_process: Uuid,
        request_storage_key: String,
        blob: SerializedBlob,
        reply: ipc::IpcSender<Result<SharedBytes, FileSystemError>>,
    ) -> Option<ActiveOperation> {
        let prepared = if !self.storage_key_is_authorized(content_process, &request_storage_key) {
            Err(FileSystemError::new(
                "SecurityError",
                "the storage key is not authorized",
            ))
        } else {
            self.require_storage_key(&request_storage_key)
                .and_then(|()| {
                    self.prepare_blob_segments(content_process, &request_storage_key, &blob)
                })
        };
        match prepared {
            Ok(plan) => {
                if plan.file_specs.is_empty() {
                    let bytes = assemble_blob_read(plan, Vec::new()).map(SharedBytes::from_vec);
                    if let Err(send_error) = reply.send(bytes) {
                        log::error!("failed to send file system blob sync reply: {send_error}");
                    }
                    return None;
                }
                let file_specs = plan.file_specs.clone();
                self.submit_operation_io(
                    storage_key,
                    operation_id,
                    FileSystemIoOperation::InspectFileRanges { specs: file_specs },
                );
                Some(ActiveOperation::InspectReferencedFiles {
                    request: ReferencedReadRequest::ReadBlobSync { reply, plan },
                })
            }
            Err(error) => {
                if let Err(send_error) = reply.send(Err(error)) {
                    log::error!("failed to send file system blob sync reply: {send_error}");
                }
                None
            }
        }
    }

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
    ) -> Result<BlobReadPlan, FileSystemError> {
        let mut parts = Vec::with_capacity(blob.byte_sequence.len());
        let mut file_specs = Vec::new();
        let mut inline_length = 0u64;
        for part in &blob.byte_sequence {
            match part {
                SerializedBlobPart::Bytes(data) => {
                    inline_length = inline_length.saturating_add(data.len() as u64);
                    parts.push(BlobReadPart::Bytes(data.clone()));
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
                    parts.push(BlobReadPart::File);
                    file_specs.push(spec);
                }
            }
        }
        Ok(BlobReadPlan {
            parts,
            file_specs,
            inline_length,
        })
    }

    pub(super) fn prepare_blob_fetch_segments(
        &self,
        content_process: Uuid,
        storage_key: &str,
        blob: &SerializedBlob,
    ) -> Result<BlobReadPlan, FileSystemError> {
        if !self.storage_key_is_authorized(content_process, storage_key) {
            return Err(FileSystemError::new(
                "SecurityError",
                "the storage key is not authorized",
            ));
        }
        self.require_storage_key(storage_key)?;
        self.prepare_blob_segments(content_process, storage_key, blob)
    }

    pub(super) fn prepare_copy_record(
        &self,
        content_process: Uuid,
        storage_key: &str,
        record: SerializedRecord,
    ) -> Result<CopyRecordPlan, FileSystemError> {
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
            paths.insert(*entry_id, self.entry_data_path(entry));
        }
        let inline_length = record_inline_byte_length(&record);
        let mut file_specs = Vec::new();
        collect_record_file_specs(&record, &paths, &mut file_specs)?;
        Ok(CopyRecordPlan {
            record,
            file_specs,
            inline_length,
        })
    }
}
