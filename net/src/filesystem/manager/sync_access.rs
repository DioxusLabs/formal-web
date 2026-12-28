use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use ipc_messages::content::EventLoopId;
use ipc_messages::filesystem::{
    FileSystemError, FileSystemHandleKind, FileSystemId, SignedLocator,
};
use uuid::Uuid;

use super::persistence::now_ms;
use super::{FileSystemManager, LOCK_OPEN, MAX_FILE_SIZE};

#[derive(Debug, Clone)]
pub(super) struct AccessState {
    pub(super) entry: u64,
    pub(super) env: EventLoopId,
    pub(super) content_process: Uuid,
    pub(super) storage_key: String,
    pub(super) cursor: u64,
    pub(super) open: bool,
}

type SyncWritePreparation = (PathBuf, u64, u64, u64, i64);
type SyncTruncatePreparation = (PathBuf, u64, i64);
type SyncFlushPreparation = (PathBuf, PathBuf, String, Vec<u8>);
type SyncClosePreparation = (AccessState, PathBuf, PathBuf, Vec<u8>);
/// Reads a sync access handle's byte range for
/// <https://fs.spec.whatwg.org/#dom-filesystemsyncaccesshandle-read-buffer-filesystemreadwriteoptions-options>
/// steps 3-12 and 15.
pub(super) fn read_access_file(
    path: &Path,
    cursor: u64,
    size: u64,
    at: Option<u64>,
) -> Result<(Vec<u8>, u64), FileSystemError> {
    // Step 3: Let fileContents be this’s [[file]]’s binary data.
    let mut file = fs::File::open(path)
        .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?;
    // Step 4: Let fileSize be fileContents’s length.
    let file_size = file
        .metadata()
        .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?
        .len();
    // Step 5: Let readStart be options["at"] if options["at"] exists; otherwise this’s file position cursor.
    let read_start = at.unwrap_or(cursor);
    // Step 6: If the underlying file system does not support reading from a file offset of readStart, throw a TypeError.
    // Note: The host file system supports reading from any offset.
    // Step 7: If readStart is larger than fileSize:
    if read_start > file_size {
        // Step 7.1: Set this’s file position cursor to fileSize.
        // Step 7.2: Return 0.
        return Ok((Vec::new(), file_size));
    }
    // Step 8: Let readEnd be readStart + (bufferSize − 1).
    // Step 9: If readEnd is larger than fileSize, set readEnd to fileSize.
    let read_end = read_start.saturating_add(size).min(file_size);
    if read_end <= read_start {
        return Ok((Vec::new(), read_start));
    }
    // Step 10: Let bytes be a byte sequence containing the bytes from readStart to readEnd of fileContents.
    if read_end - read_start > MAX_FILE_SIZE {
        return Err(FileSystemError::new(
            "NotReadableError",
            "the read range is too large",
        ));
    }
    let read_length = usize::try_from(read_end - read_start)
        .map_err(|_| FileSystemError::new("NotReadableError", "the read range is too large"))?;
    file.seek(SeekFrom::Start(read_start))
        .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?;
    let mut bytes = vec![0u8; read_length];
    file.read_exact(&mut bytes)
        .map_err(|error| FileSystemError::new("NotReadableError", &error.to_string()))?;
    // Step 11: Let result be bytes’s length.
    // Step 12: If the operations reading from fileContents in the previous steps failed:
    // Step 12.1: If there were partial reads and the number of bytes that were read into bytes is known, set result to the number of read bytes.
    // Step 12.2: Otherwise set result to 0.
    // Note: A host read error rejects the synchronous read with NotReadableError instead of returning a partial result.
    // Step 15: Set this’s file position cursor to readStart + result.
    let next_cursor = read_start + bytes.len() as u64;
    Ok((bytes, next_cursor))
}

impl FileSystemManager {
    pub(super) fn prepare_sync_read(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        access_id: FileSystemId,
        size: u64,
        at: Option<u64>,
    ) -> Result<(PathBuf, u64, u64, Option<u64>), FileSystemError> {
        let state = self.access_owned(content_process, env, access_id)?;
        let entry = self
            .entries
            .get(&state.entry)
            .ok_or_else(|| FileSystemError::new("NotReadableError", "the file is gone"))?;
        Ok((self.entry_data_path(entry), state.cursor, size, at))
    }

    pub(super) fn prepare_sync_write(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        access_id: FileSystemId,
        data: &[u8],
        at: Option<u64>,
        _storage_key: &str,
    ) -> Result<SyncWritePreparation, FileSystemError> {
        let state = self.access_owned(content_process, env, access_id)?;
        let entry = self
            .entries
            .get(&state.entry)
            .ok_or_else(|| FileSystemError::new("NotReadableError", "the file is gone"))?;
        assert!(
            entry.lock != LOCK_OPEN,
            "ContentsChangeUnderALock: sync write changes entry {} without a lock",
            state.entry
        );
        let write_position = at.unwrap_or(state.cursor);
        let end = write_position.saturating_add(data.len() as u64);
        if write_position > MAX_FILE_SIZE || end > MAX_FILE_SIZE {
            return Err(FileSystemError::new(
                "QuotaExceededError",
                "the write exceeds the file size limit",
            ));
        }
        let path = self.entry_data_path(entry);
        let new_version = entry.version + 1;
        let new_last_modified = now_ms();
        Ok((
            path,
            write_position,
            state.cursor,
            new_version,
            new_last_modified,
        ))
    }

    pub(super) fn prepare_sync_truncate(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        access_id: FileSystemId,
        new_size: u64,
        _storage_key: &str,
    ) -> Result<SyncTruncatePreparation, FileSystemError> {
        let state = self.access_owned(content_process, env, access_id)?;
        let entry = self
            .entries
            .get(&state.entry)
            .ok_or_else(|| FileSystemError::new("NotReadableError", "the file is gone"))?;
        assert!(
            entry.lock != LOCK_OPEN,
            "ContentsChangeUnderALock: sync truncate changes entry {} without a lock",
            state.entry
        );
        if new_size > MAX_FILE_SIZE {
            return Err(FileSystemError::new(
                "QuotaExceededError",
                "the truncate exceeds the file size limit",
            ));
        }
        let path = self.entry_data_path(entry);
        let new_version = entry.version + 1;
        let new_last_modified = now_ms();
        Ok((path, new_version, new_last_modified))
    }

    pub(super) fn prepare_sync_flush(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        access_id: FileSystemId,
    ) -> Result<SyncFlushPreparation, FileSystemError> {
        let state = self.access_owned(content_process, env, access_id)?;
        let entry = self
            .entries
            .get(&state.entry)
            .ok_or_else(|| FileSystemError::new("NotReadableError", "the file is gone"))?;
        let path = self.entry_data_path(entry);
        let persisted = self.persisted_entries_for(&state.storage_key);
        let table_bytes = self.serialize_persisted_table(&state.storage_key, persisted)?;
        Ok((path, self.root.clone(), state.storage_key, table_bytes))
    }

    pub(super) fn prepare_sync_close(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        access_id: FileSystemId,
    ) -> Result<SyncClosePreparation, FileSystemError> {
        let state = self.access_owned(content_process, env, access_id)?;
        let entry = self
            .entries
            .get(&state.entry)
            .ok_or_else(|| FileSystemError::new("NotReadableError", "the file is gone"))?;
        let path = self.entry_data_path(entry);
        let persisted = self.persisted_entries_for(&state.storage_key);
        let table_bytes = self.serialize_persisted_table(&state.storage_key, persisted)?;
        Ok((state, path, self.root.clone(), table_bytes))
    }

    pub(super) fn finish_sync_close(&mut self, access_id: FileSystemId, state: AccessState) {
        self.accesses.remove(&access_id);
        self.file_entry_lock_release(state.entry);
    }

    pub(super) fn prepare_access_entry_path(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        access_id: FileSystemId,
    ) -> Result<PathBuf, FileSystemError> {
        let state = self.access_owned(content_process, env, access_id)?;
        let entry = self
            .entries
            .get(&state.entry)
            .ok_or_else(|| FileSystemError::new("NotReadableError", "the file is gone"))?;
        Ok(self.entry_data_path(entry))
    }

    /// <https://fs.spec.whatwg.org/#dom-filesystemfilehandle-createsyncaccesshandle>
    // Note: Steps 1-5 run in the content process, and steps 6.8.2-6.8.3 run
    // in the content process's RunTask handler. This runs steps 6.1, 6.5-6.7
    // on the file system queue; the bucket file system check (step 5) is
    // always true, and the permission check (step 6.2/6.3) always grants.
    pub(super) fn create_sync_access_handle(
        &mut self,
        content_process: Uuid,
        env: EventLoopId,
        storage_key: &str,
        locator: &SignedLocator,
    ) -> Result<FileSystemId, FileSystemError> {
        // Step 6.1: Let entry be the result of locating an entry given locator.
        let entry_id = self.read_locator_checked(content_process, storage_key, locator)?;
        // Step 6.2: Let accessResult be the result of running entry’s request access given "readwrite".
        // Note: A bucket file system grants request access.
        // Step 6.3: If accessResult’s permission state is not "granted", queue a storage task with global to reject result with a DOMException of accessResult’s error name and abort these steps.
        // Step 6.4: If isInABucketFileSystem is false, queue a storage task with global to reject result with an "InvalidStateError" DOMException and abort these steps.
        // Note: Every file system here is a bucket file system, so
        // isInABucketFileSystem is true (step 5).
        // Step 6.5: If entry is null, queue a storage task with global to reject result with a "NotFoundError" DOMException and abort these steps.
        let entry = self
            .entries
            .get(&entry_id)
            .cloned()
            .ok_or_else(|| FileSystemError::new("NotFoundError", "the file does not exist"))?;
        // Step 6.6: Assert: entry is a file entry.
        if entry.kind != FileSystemHandleKind::File {
            return Err(FileSystemError::new("TypeMismatchError", "not a file"));
        }
        // Step 6.7: Let lockResult be the result of taking a lock
        // with "exclusive" on entry.
        if !self.file_entry_lock_take(entry_id, true) {
            // Step 6.8: Queue a storage task with global to run these steps:
            // Step 6.8.1: If lockResult is "failure", reject result with a
            // "NoModificationAllowedError" DOMException and abort these steps.
            return Err(FileSystemError::new(
                "NoModificationAllowedError",
                "the file is locked",
            ));
        }
        let access_id = FileSystemId::new(content_process, self.next_access_id);
        self.next_access_id += 1;
        self.accesses.insert(
            access_id,
            AccessState {
                entry: entry_id,
                env,
                content_process,
                storage_key: storage_key.to_owned(),
                cursor: 0,
                open: true,
            },
        );
        // Step 6.8.2: Let handle be the result of creating a new FileSystemSyncAccessHandle for entry in realm.
        // Step 6.8.3: Resolve result with handle.
        // Note: The handle object and promise resolution happen in
        // content/src/filesystem/tasks.rs::handle_settle.
        Ok(access_id)
    }

    /// Finds an open sync access handle and checks the caller owns it
    /// (<https://fs.spec.whatwg.org/#filesystemsyncaccesshandle>).
    pub(super) fn access_owned(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        access_id: FileSystemId,
    ) -> Result<AccessState, FileSystemError> {
        let Some(state) = self.accesses.get(&access_id).cloned() else {
            return Err(FileSystemError::new(
                "InvalidStateError",
                "the access handle is closed",
            ));
        };
        if !state.open || state.content_process != content_process || state.env != env {
            return Err(FileSystemError::new(
                "InvalidStateError",
                "the access handle is closed",
            ));
        }
        Ok(state)
    }
}
