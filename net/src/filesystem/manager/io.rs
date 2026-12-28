//! File system worker jobs. Each variant runs only the filesystem call on a
//! pool thread; all state-machine logic, branching and replies stay with
//! `FileSystemManager` on the manager thread.

use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};

use ipc_messages::filesystem::{FileSystemError, FileSystemId};

use super::blob_reads::{FileReadSpec, open_reference_file, read_reference_file};
use super::persistence::{LoadedStorageKey, load_storage_key_on_disk, write_storage_table};
use super::sync_access::read_access_file;
use super::writables::{
    WriteBlobCopyPreparation, remove_swap_file, truncate_swap, write_blob_copy_to_swap,
    write_inline_to_swap,
};
use super::{FileSystemManager, WriteChunkDisk, create_child_on_disk, remove_entry_files};
use crate::thread_pool::ThreadPoolJob;

#[derive(Clone)]
pub(super) enum FileSystemJobTarget {
    Operation {
        storage_key: String,
        operation_id: u64,
    },
    StreamChunk {
        stream_id: FileSystemId,
    },
}

pub(super) enum FileSystemIoOperation {
    /// Reads and initializes a storage key's persisted entry table.
    LoadStorageKey {
        root: PathBuf,
        storage_key: String,
        next_entry_id: Arc<AtomicU64>,
        next_entry_id_lock: Arc<Mutex<()>>,
    },
    /// Writes a new child file directory entry and its persisted table (getFileHandle step 5.5.11, getDirectoryHandle step 5.5.10).
    CreateChild {
        root: PathBuf,
        storage_key: String,
        next_entry_id: u64,
        next_entry_id_lock: Arc<Mutex<()>>,
        files_directory: PathBuf,
        disk_path: Option<PathBuf>,
        table_bytes: Vec<u8>,
    },
    /// Writes the updated entry table and removes entry files (removeEntry step 4.4.4.1.3).
    RemoveEntry {
        root: PathBuf,
        storage_key: String,
        table_bytes: Vec<u8>,
        paths: Vec<PathBuf>,
    },
    /// Reads a file entry's size (getFile step 4.3.2-4.3.10).
    FileSize { path: PathBuf },
    /// Reads a sync access handle file's size (getSize step 2).
    SyncAccessGetSize { path: PathBuf },
    /// Creates or copies the writable stream swap file (createWritable step 5.7.3).
    CreateWritableSwap {
        swap_directory: PathBuf,
        entry_path: PathBuf,
        swap_path: PathBuf,
        keep_existing_data: bool,
    },
    /// Writes a Blob's referenced bytes into the swap file (write a chunk step 3.2.3.7.1).
    WriteBlobCopy {
        swap_path: PathBuf,
        prepared: WriteBlobCopyPreparation,
    },
    /// Writes inline bytes into the swap file (write a chunk step 3.2.3.13).
    WriteInline {
        swap_path: PathBuf,
        data: Vec<u8>,
        write_position: u64,
    },
    /// Resizes the writable stream swap file (write a chunk step 3.2.5).
    TruncateSwap { swap_path: PathBuf, size: u64 },
    /// Syncs and renames the swap file and persists the entry table (closeAlgorithm steps 4.2.2.3-4.2.2.4.1).
    CloseWritable {
        swap_path: PathBuf,
        disk_path: PathBuf,
        root: PathBuf,
        storage_key: String,
        table_bytes: Vec<u8>,
    },
    /// Removes the swap files of a released environment, process or aborted stream.
    RemoveSwapFiles { paths: Vec<PathBuf> },
    /// Reads a sync access handle's byte range (read steps 3-12 and 15).
    SyncAccessRead {
        path: PathBuf,
        cursor: u64,
        size: u64,
        at: Option<u64>,
    },
    /// Writes a sync access handle's buffer at its offset (write steps 4-13 and 15).
    SyncAccessWrite {
        path: PathBuf,
        write_position: u64,
        data: Vec<u8>,
        data_len: usize,
        cursor: u64,
        new_version: u64,
        new_last_modified: i64,
    },
    /// Resizes a sync access handle's file (truncate steps 5-6).
    SyncAccessTruncate {
        path: PathBuf,
        new_size: u64,
        new_version: u64,
        new_last_modified: i64,
    },
    /// Syncs a sync access handle's file and entry table (flush step 2).
    SyncAccessFlush {
        path: PathBuf,
        root: PathBuf,
        storage_key: String,
        table_bytes: Vec<u8>,
    },
    /// Syncs a sync access handle's file, persists the table and releases its lock (close steps 5.1-5.2).
    SyncAccessClose {
        path: PathBuf,
        root: PathBuf,
        storage_key: String,
        table_bytes: Vec<u8>,
    },
    /// Reads the file-referenced byte ranges for Blob reads and IndexedDB record copies.
    ReadReferencedFiles { specs: Vec<FileReadSpec> },
    /// Reads metadata to clamp each file reference range to the file length.
    InspectFileRanges { specs: Vec<FileReadSpec> },
    /// Reads exact file byte ranges for the next chunk of a blob read (get stream step 3.1.1).
    ReadExactFileRanges { specs: Vec<FileReadSpec> },
}

pub(super) enum FileSystemIoOutput {
    LoadedStorageKey(LoadedStorageKey),
    CreatedChild,
    RemovedEntry,
    FileSize(u64),
    WritableSwapCreated,
    WriteChunk(WriteChunkDisk),
    WritableClosed,
    SwapFilesRemoved,
    SyncRead {
        bytes: Vec<u8>,
        next_cursor: u64,
    },
    SyncWrite {
        cursor: u64,
        new_version: u64,
        new_last_modified: i64,
    },
    SyncTruncate {
        new_version: u64,
        new_last_modified: i64,
    },
    SyncFlushed,
    SyncClosed,
    FileRanges(Vec<Vec<u8>>),
    ClampedFileRanges(Vec<(PathBuf, u64, u64)>),
}

pub(super) struct FileSystemJob {
    pub(super) target: FileSystemJobTarget,
    pub(super) operation: FileSystemIoOperation,
}

pub(super) struct FileSystemCompletion {
    pub(super) target: FileSystemJobTarget,
    pub(super) result: Result<FileSystemIoOutput, FileSystemError>,
}

impl ThreadPoolJob for FileSystemJob {
    type Completion = FileSystemCompletion;

    fn execute(self) -> FileSystemCompletion {
        let FileSystemJob { target, operation } = self;
        let fallback_target = target.clone();
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| execute_io(operation))) {
            Ok(result) => FileSystemCompletion { target, result },
            Err(payload) => {
                let message = payload
                    .downcast_ref::<&str>()
                    .map(|message| (*message).to_owned())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| String::from("unknown panic"));
                log::error!("file system worker job panicked: {message}");
                FileSystemCompletion {
                    target: fallback_target,
                    result: Err(FileSystemError::new(
                        "UnknownError",
                        "the file system worker panicked",
                    )),
                }
            }
        }
    }
}

fn execute_io(operation: FileSystemIoOperation) -> Result<FileSystemIoOutput, FileSystemError> {
    match operation {
        FileSystemIoOperation::LoadStorageKey {
            root,
            storage_key,
            next_entry_id,
            next_entry_id_lock,
        } => load_storage_key_on_disk(&root, &storage_key, &next_entry_id, &next_entry_id_lock)
            .map(FileSystemIoOutput::LoadedStorageKey),
        FileSystemIoOperation::CreateChild {
            root,
            storage_key,
            next_entry_id,
            next_entry_id_lock,
            files_directory,
            disk_path,
            table_bytes,
        } => create_child_on_disk(
            &root,
            &storage_key,
            next_entry_id,
            &next_entry_id_lock,
            &files_directory,
            disk_path.as_deref(),
            &table_bytes,
        )
        .map(|()| FileSystemIoOutput::CreatedChild),
        FileSystemIoOperation::RemoveEntry {
            root,
            storage_key,
            table_bytes,
            paths,
        } => {
            write_storage_table(&root, &storage_key, &table_bytes)?;
            if let Err(error) = remove_entry_files(&paths) {
                log::error!(
                    "failed to remove file system entry files: {}",
                    error.message
                );
            }
            Ok(FileSystemIoOutput::RemovedEntry)
        }
        FileSystemIoOperation::FileSize { path } => fs::metadata(&path)
            .map(|metadata| FileSystemIoOutput::FileSize(metadata.len()))
            .map_err(|error| FileSystemError::new("NotFoundError", &error.to_string())),
        FileSystemIoOperation::SyncAccessGetSize { path } => fs::metadata(&path)
            .map(|metadata| FileSystemIoOutput::FileSize(metadata.len()))
            .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string())),
        FileSystemIoOperation::CreateWritableSwap {
            swap_directory,
            entry_path,
            swap_path,
            keep_existing_data,
        } => {
            let result = (|| -> Result<(), FileSystemError> {
                fs::create_dir_all(&swap_directory)
                    .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
                if keep_existing_data {
                    fs::copy(&entry_path, &swap_path)
                        .map(|_| ())
                        .map_err(|error| {
                            FileSystemError::new("UnknownError", &error.to_string())
                        })?;
                } else {
                    fs::write(&swap_path, b"").map_err(|error| {
                        FileSystemError::new("UnknownError", &error.to_string())
                    })?;
                }
                Ok(())
            })();
            if result.is_err() {
                remove_swap_file(&swap_path);
            }
            result.map(|()| FileSystemIoOutput::WritableSwapCreated)
        }
        FileSystemIoOperation::WriteBlobCopy {
            swap_path,
            prepared,
        } => {
            let result = write_blob_copy_to_swap(&swap_path, prepared);
            if result.is_err() {
                remove_swap_file(&swap_path);
            }
            result.map(|(seek_end, chunks)| {
                FileSystemIoOutput::WriteChunk(WriteChunkDisk {
                    seek_end: Some(seek_end),
                    chunks,
                })
            })
        }
        FileSystemIoOperation::WriteInline {
            swap_path,
            data,
            write_position,
        } => {
            let result = write_inline_to_swap(&swap_path, &data, write_position);
            if result.is_err() {
                remove_swap_file(&swap_path);
            }
            result.map(|seek_end| {
                FileSystemIoOutput::WriteChunk(WriteChunkDisk {
                    seek_end: Some(seek_end),
                    chunks: Vec::new(),
                })
            })
        }
        FileSystemIoOperation::TruncateSwap { swap_path, size } => {
            let result = truncate_swap(&swap_path, size);
            if result.is_err() {
                remove_swap_file(&swap_path);
            }
            result.map(|()| {
                FileSystemIoOutput::WriteChunk(WriteChunkDisk {
                    seek_end: None,
                    chunks: Vec::new(),
                })
            })
        }
        FileSystemIoOperation::CloseWritable {
            swap_path,
            disk_path,
            root,
            storage_key,
            table_bytes,
        } => {
            let result = (|| -> Result<(), FileSystemError> {
                let swap = fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&swap_path)
                    .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
                swap.sync_all()
                    .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
                fs::rename(&swap_path, &disk_path)
                    .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
                write_storage_table(&root, &storage_key, &table_bytes)
            })();
            if result.is_err() {
                remove_swap_file(&swap_path);
            }
            result.map(|()| FileSystemIoOutput::WritableClosed)
        }
        FileSystemIoOperation::RemoveSwapFiles { paths } => {
            for path in &paths {
                remove_swap_file(path);
            }
            Ok(FileSystemIoOutput::SwapFilesRemoved)
        }
        FileSystemIoOperation::SyncAccessRead {
            path,
            cursor,
            size,
            at,
        } => read_access_file(&path, cursor, size, at)
            .map(|(bytes, next_cursor)| FileSystemIoOutput::SyncRead { bytes, next_cursor }),
        FileSystemIoOperation::SyncAccessWrite {
            path,
            write_position,
            data,
            data_len,
            cursor,
            new_version,
            new_last_modified,
        } => {
            let mut file = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)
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
            file.write_all(&data)
                .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
            file.set_len(old_size.max(write_position + data_len as u64))
                .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
            Ok(FileSystemIoOutput::SyncWrite {
                cursor,
                new_version,
                new_last_modified,
            })
        }
        FileSystemIoOperation::SyncAccessTruncate {
            path,
            new_size,
            new_version,
            new_last_modified,
        } => {
            let file = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)
                .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
            file.set_len(new_size)
                .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
            Ok(FileSystemIoOutput::SyncTruncate {
                new_version,
                new_last_modified,
            })
        }
        FileSystemIoOperation::SyncAccessFlush {
            path,
            root,
            storage_key,
            table_bytes,
        } => {
            let file = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
            file.sync_all()
                .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
            write_storage_table(&root, &storage_key, &table_bytes)?;
            Ok(FileSystemIoOutput::SyncFlushed)
        }
        FileSystemIoOperation::SyncAccessClose {
            path,
            root,
            storage_key,
            table_bytes,
        } => {
            let file = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
            file.sync_all()
                .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
            write_storage_table(&root, &storage_key, &table_bytes)?;
            Ok(FileSystemIoOutput::SyncClosed)
        }
        FileSystemIoOperation::ReadReferencedFiles { specs } => {
            let mut results = Vec::with_capacity(specs.len());
            for spec in &specs {
                results.push(read_reference_file(spec)?);
            }
            Ok(FileSystemIoOutput::FileRanges(results))
        }
        FileSystemIoOperation::InspectFileRanges { specs } => {
            let mut opened = Vec::with_capacity(specs.len());
            for spec in &specs {
                let (file, start, length) = open_reference_file(spec)?;
                drop(file);
                opened.push((spec.path.clone(), start, length));
            }
            Ok(FileSystemIoOutput::ClampedFileRanges(opened))
        }
        FileSystemIoOperation::ReadExactFileRanges { specs } => {
            let mut results = Vec::with_capacity(specs.len());
            for spec in &specs {
                results.push(read_exact_file_range(spec)?);
            }
            Ok(FileSystemIoOutput::FileRanges(results))
        }
    }
}

fn read_exact_file_range(spec: &FileReadSpec) -> Result<Vec<u8>, FileSystemError> {
    let mut file = fs::File::open(&spec.path)
        .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?;
    file.seek(SeekFrom::Start(spec.offset))
        .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?;
    let length = usize::try_from(spec.length)
        .map_err(|_| FileSystemError::new("NotReadableError", "the read range is too large"))?;
    let mut bytes = vec![0u8; length];
    let mut read = 0usize;
    while read < length {
        let count = file
            .read(&mut bytes[read..])
            .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?;
        if count == 0 {
            return Err(FileSystemError::new(
                "NotReadableError",
                "the file ended before its streamed range",
            ));
        }
        read += count;
    }
    Ok(bytes)
}

impl FileSystemManager {
    pub(super) fn submit_operation_io(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        operation: FileSystemIoOperation,
    ) {
        self.submit_io(
            FileSystemJobTarget::Operation {
                storage_key: storage_key.to_owned(),
                operation_id,
            },
            operation,
        );
    }

    pub(super) fn submit_stream_io(
        &mut self,
        stream_id: FileSystemId,
        operation: FileSystemIoOperation,
    ) {
        self.submit_io(FileSystemJobTarget::StreamChunk { stream_id }, operation);
    }

    fn submit_io(&self, target: FileSystemJobTarget, operation: FileSystemIoOperation) {
        self.pool.submit(FileSystemJob { target, operation });
    }
}
