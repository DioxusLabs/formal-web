use std::path::PathBuf;

use ipc_messages::content::EventLoopId;
use ipc_messages::filesystem::{
    FileSystemError, FileSystemHandleKind, FileSystemId, FileSystemReplyTarget,
    FileSystemTaskValue, Locator, SignedLocator,
};
use uuid::Uuid;

use super::io::FileSystemIoOperation;
use super::{ActiveOperation, ChildPreparation, Entry, FileSystemManager};

impl FileSystemManager {
    /// <https://fs.spec.whatwg.org/#dom-storagemanager-getdirectory>
    pub(super) fn get_directory(
        &mut self,
        storage_key: &str,
        content_process: Uuid,
        env: EventLoopId,
        request_storage_key: String,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
    ) -> Option<ActiveOperation> {
        self.trace_start(storage_key, env);
        // Step 2: Let map be the result of running obtain a local storage bottle map with environment and "fileSystem". If this returns failure, return a promise rejected with a "SecurityError" DOMException.
        let result = if !self.storage_key_is_authorized(content_process, &request_storage_key) {
            Err(FileSystemError::new(
                "SecurityError",
                "the storage key is not authorized",
            ))
        } else {
            self.require_storage_key(&request_storage_key)
                .and_then(|()| {
                    // Step 4: Let root be an implementation-defined opaque string.
                    // Step 5: Let path be « the empty string ».
                    let root = self.root_string(&request_storage_key);
                    self.sign_locator(Locator {
                        kind: FileSystemHandleKind::Directory,
                        root,
                        path: vec![String::new()],
                    })
                    .map(FileSystemTaskValue::Handle)
                })
        };
        self.trace_event(storage_key, "GetDirectorySteps", vec![env.to_string()]);
        self.settle(&reply, call, result);
        None
    }

    /// <https://fs.spec.whatwg.org/#dom-filesystemdirectoryhandle-getfilehandle>
    #[allow(clippy::too_many_arguments)]
    pub(super) fn get_file_handle(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        content_process: Uuid,
        env: EventLoopId,
        request_storage_key: String,
        locator: SignedLocator,
        name: String,
        create: bool,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
    ) -> Option<ActiveOperation> {
        self.trace_start(storage_key, env);
        // Step 5.1: If name is not a valid file name, queue a storage task with global to reject result with a TypeError and abort these steps.
        // Step 5.2: Let entry be the result of locating an entry given locator.
        // Step 5.3: If options["create"] is true:
        // Step 5.3.1: Let accessResult be the result of running entry’s request access given "readwrite".
        // Step 5.4: Otherwise:
        // Step 5.4.1: Let accessResult be the result of running entry’s query access given "read".
        let prepared = self.prepare_child_entry(
            content_process,
            &request_storage_key,
            &locator,
            &name,
            create,
            FileSystemHandleKind::File,
        );
        match prepared {
            Ok(ChildPreparation::Existing { locator }) => {
                self.trace_event(
                    storage_key,
                    "GetFileHandleSteps",
                    vec![env.to_string(), String::from("0")],
                );
                self.settle(&reply, call, Ok(FileSystemTaskValue::Handle(locator)));
                None
            }
            Ok(ChildPreparation::Create {
                locator,
                entry,
                root,
                files_directory,
                disk_path,
                table_bytes,
                next_entry_id,
                next_entry_id_lock,
            }) => {
                let entry_storage_key = entry.storage_key.clone();
                self.submit_operation_io(
                    storage_key,
                    operation_id,
                    FileSystemIoOperation::CreateChild {
                        root,
                        storage_key: entry_storage_key,
                        next_entry_id,
                        next_entry_id_lock,
                        files_directory,
                        disk_path,
                        table_bytes,
                    },
                );
                Some(ActiveOperation::CreateChild {
                    env,
                    trace_event: Some("GetFileHandleSteps"),
                    reply,
                    call,
                    locator,
                    entry,
                })
            }
            Err(error) => {
                self.trace_event(
                    storage_key,
                    "GetFileHandleSteps",
                    vec![env.to_string(), String::from("0")],
                );
                self.settle(&reply, call, Err(error));
                None
            }
        }
    }

    /// <https://fs.spec.whatwg.org/#dom-filesystemdirectoryhandle-getdirectoryhandle>
    #[allow(clippy::too_many_arguments)]
    pub(super) fn get_directory_handle(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        content_process: Uuid,
        env: EventLoopId,
        request_storage_key: String,
        locator: SignedLocator,
        name: String,
        create: bool,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
    ) -> Option<ActiveOperation> {
        // Step 5.1: If name is not a valid file name, queue a storage task with global to reject result with a TypeError and abort these steps.
        // Step 5.2: Let entry be the result of locating an entry given locator.
        // Step 5.3: If options["create"] is true:
        // Step 5.3.1: Let accessResult be the result of running entry’s request access given "readwrite".
        // Step 5.4: Otherwise:
        // Step 5.4.1: Let accessResult be the result of running entry’s query access given "read".
        let prepared = self.prepare_child_entry(
            content_process,
            &request_storage_key,
            &locator,
            &name,
            create,
            FileSystemHandleKind::Directory,
        );
        match prepared {
            Ok(ChildPreparation::Existing { locator }) => {
                self.settle(&reply, call, Ok(FileSystemTaskValue::Handle(locator)));
                None
            }
            Ok(ChildPreparation::Create {
                locator,
                entry,
                root,
                files_directory,
                disk_path,
                table_bytes,
                next_entry_id,
                next_entry_id_lock,
            }) => {
                let entry_storage_key = entry.storage_key.clone();
                self.submit_operation_io(
                    storage_key,
                    operation_id,
                    FileSystemIoOperation::CreateChild {
                        root,
                        storage_key: entry_storage_key,
                        next_entry_id,
                        next_entry_id_lock,
                        files_directory,
                        disk_path,
                        table_bytes,
                    },
                );
                Some(ActiveOperation::CreateChild {
                    env,
                    trace_event: None,
                    reply,
                    call,
                    locator,
                    entry,
                })
            }
            Err(error) => {
                self.settle(&reply, call, Err(error));
                None
            }
        }
    }

    /// <https://fs.spec.whatwg.org/#dom-filesystemdirectoryhandle-removeentry>
    #[allow(clippy::too_many_arguments)]
    pub(super) fn remove_entry(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        content_process: Uuid,
        env: EventLoopId,
        request_storage_key: String,
        locator: SignedLocator,
        name: String,
        recursive: bool,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
    ) -> Option<ActiveOperation> {
        self.trace_start(storage_key, env);
        // Step 4.1: If name is not a valid file name, queue a storage task with global to reject result with a TypeError and abort these steps.
        // Step 4.2: Let entry be the result of locating an entry given locator.
        // Step 4.3: Let accessResult be the result of running entry’s request access given "readwrite".
        // Step 4.4.4.1.1: If child is a directory entry:
        // Step 4.4.4.1.1.1: If child’s children is not empty and options["recursive"] is false:
        let prepared = self.prepare_remove_entry(
            content_process,
            &request_storage_key,
            &locator,
            &name,
            recursive,
        );
        match prepared {
            Ok((entries, paths, root, storage_key_inner, table_bytes)) => {
                // Step 4.4.4.1.3: If removing child in the underlying file system throws an exception, reject result with that exception and abort these steps.
                self.submit_operation_io(
                    storage_key,
                    operation_id,
                    FileSystemIoOperation::RemoveEntry {
                        root,
                        storage_key: storage_key_inner,
                        table_bytes,
                        paths,
                    },
                );
                Some(ActiveOperation::RemoveEntry {
                    env,
                    reply,
                    call,
                    entries,
                })
            }
            Err(error) => {
                self.trace_event(storage_key, "RemoveEntrySteps", vec![env.to_string()]);
                self.settle(&reply, call, Err(error));
                None
            }
        }
    }

    /// <https://fs.spec.whatwg.org/#dom-filesystemfilehandle-getfile>
    #[allow(clippy::too_many_arguments)]
    pub(super) fn get_file(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        content_process: Uuid,
        env: EventLoopId,
        request_storage_key: String,
        locator: SignedLocator,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
    ) -> Option<ActiveOperation> {
        self.trace_start(storage_key, env);
        // Step 4.1: Let entry be the result of locating an entry given locator.
        // Step 4.2: Let accessResult be the result of running entry’s query access given "read".
        let prepared = (|| -> Result<(Entry, PathBuf), FileSystemError> {
            let entry_id =
                self.read_locator_checked(content_process, &request_storage_key, &locator)?;
            let entry =
                self.entries.get(&entry_id).cloned().ok_or_else(|| {
                    FileSystemError::new("NotFoundError", "the file does not exist")
                })?;
            // Step 4.3.3: Assert: entry is a file entry.
            if entry.kind != FileSystemHandleKind::File {
                return Err(FileSystemError::new("TypeMismatchError", "not a file"));
            }
            let disk = self.entry_data_path(&entry);
            Ok((entry, disk))
        })();
        match prepared {
            Ok((entry, disk)) => {
                self.submit_operation_io(
                    storage_key,
                    operation_id,
                    FileSystemIoOperation::FileSize { path: disk },
                );
                Some(ActiveOperation::GetFile {
                    env,
                    reply,
                    call,
                    entry: Box::new(entry),
                })
            }
            Err(error) => {
                self.trace_event(storage_key, "GetFileSteps", vec![env.to_string()]);
                self.settle(&reply, call, Err(error));
                None
            }
        }
    }
}
