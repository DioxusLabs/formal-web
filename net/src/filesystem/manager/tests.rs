use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use crossbeam_channel::{Receiver, TryRecvError, unbounded};
use ipc::SharedBytes;
use ipc_messages::content::{Command, DocumentId, EventLoopId};
use ipc_messages::filesystem::{
    FileSystemError, FileSystemHandleKind, FileSystemId, FileSystemReplyTarget, FileSystemRequest,
    FileSystemTask, FileSystemWriteChunk, FileSystemWriteData, SerializedBlob, SerializedBlobPart,
};
use ipc_messages::indexeddb::IdbStateId;
use ipc_messages::safe_passing_of_structured_data::SerializedRecord;
use uuid::Uuid;

use super::persistence::{load_storage_key_on_disk, storage_key_directory, write_storage_table};
use super::{
    CopyRecordRequest, Entry, FileSystemCompletion, FileSystemManager, FileSystemOperation,
    LOCK_OPEN, LOCK_SHARED, STREAM_CHUNK_SIZE, WritableState,
};

struct TempRoot(PathBuf);

impl TempRoot {
    fn new(label: &str) -> Self {
        let root =
            std::env::temp_dir().join(format!("formal-web-fs-test-{label}-{}", Uuid::new_v4()));
        fs::create_dir_all(&root).expect("create temp root");
        Self(root)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            log::error!("failed to remove test temp root: {error}");
        }
    }
}

fn new_manager_with_completion(root: &Path) -> (FileSystemManager, Receiver<FileSystemCompletion>) {
    let (completion_sender, completion_receiver) = unbounded();
    let manager =
        FileSystemManager::new(root.to_path_buf(), [7u8; 32], [9u8; 32], completion_sender);
    (manager, completion_receiver)
}

fn new_manager(root: &Path) -> FileSystemManager {
    new_manager_with_completion(root).0
}

fn insert_file_with_bytes(
    manager: &mut FileSystemManager,
    root: &Path,
    storage_key: &str,
    entry_id: u64,
    bytes: &[u8],
) -> Entry {
    let entry = Entry {
        id: entry_id,
        storage_key: storage_key.to_owned(),
        kind: FileSystemHandleKind::File,
        name: String::from("file"),
        path: vec![String::new(), String::from("file")],
        parent: Some(1),
        present: true,
        version: 1,
        last_modified_ms: 0,
        lock: LOCK_OPEN,
        shared_count: 0,
    };
    let files_directory = storage_key_directory(root, storage_key).join("files");
    fs::create_dir_all(&files_directory).expect("create files directory");
    fs::write(files_directory.join(entry_id.to_string()), bytes).expect("write entry bytes");
    manager.insert_entry_indexes(&entry);
    manager.entries.insert(entry_id, entry.clone());
    entry
}

fn insert_locked_file(manager: &mut FileSystemManager, storage_key: &str, entry_id: u64) {
    let entry = Entry {
        id: entry_id,
        storage_key: storage_key.to_owned(),
        kind: FileSystemHandleKind::File,
        name: String::from("file"),
        path: vec![String::new(), String::from("file")],
        parent: Some(1),
        present: true,
        version: 1,
        last_modified_ms: 0,
        lock: LOCK_SHARED,
        shared_count: 1,
    };
    manager.insert_entry_indexes(&entry);
    manager.entries.insert(entry_id, entry);
}

#[test]
fn foreign_write_chunk_leaves_stream_untouched() {
    let temp = TempRoot::new("foreign-write");
    let root = temp.path();
    let mut manager = new_manager(root);
    let storage_key = String::from("https://example.com");
    manager.storage_keys.insert(storage_key.clone(), 1);
    insert_locked_file(&mut manager, &storage_key, 2);

    let swap_directory = root.join("filesystem").join("swap");
    fs::create_dir_all(&swap_directory).expect("create swap directory");
    let swap_path = swap_directory.join("owner-swap.bin");
    fs::write(&swap_path, b"owner bytes").expect("write swap file");

    let owner = Uuid::new_v4();
    let owner_env = EventLoopId::new();
    let owner_stream_id = FileSystemId::new(owner, 1);
    manager.writables.insert(
        owner_stream_id,
        WritableState {
            entry: 2,
            env: owner_env,
            content_process: owner,
            storage_key: storage_key.clone(),
            swap_path: swap_path.clone(),
            seek_offset: 0,
            open: true,
        },
    );

    let attacker = Uuid::new_v4();
    let attacker_env = EventLoopId::new();
    let (reply_sender, reply_receiver) = ipc::channel::<Command>().expect("create reply channel");
    let reply = FileSystemReplyTarget {
        content_command_sender: reply_sender,
        document_id: DocumentId::new(),
    };
    let attacker_call = FileSystemId::new(attacker, 1);
    manager.enqueue_request(
        FileSystemRequest::WriteChunk {
            reply,
            call: attacker_call,
            content_process: attacker,
            env: attacker_env,
            storage_key: storage_key.clone(),
            stream_id: owner_stream_id,
            chunk: FileSystemWriteChunk::Write {
                data: FileSystemWriteData::Bytes(SharedBytes::from_vec(b"attacker bytes".to_vec())),
                position: None,
            },
        },
        0,
    );

    assert_eq!(
        fs::read(&swap_path).expect("swap file remains readable"),
        b"owner bytes"
    );
    assert!(manager.writables.contains_key(&owner_stream_id));
    let entry = manager.entries.get(&2).expect("entry remains");
    assert_eq!(entry.lock, LOCK_SHARED);
    assert_eq!(entry.shared_count, 1);

    let incoming = reply_receiver.recv().expect("settled task arrives");
    assert!(matches!(
        incoming.payload,
        Command::FileSystemTask {
            task: FileSystemTask::Settle {
                call,
                result: Err(_),
            },
            ..
        } if call == attacker_call
    ));
}

#[test]
fn corrupt_table_is_not_overwritten() {
    let temp = TempRoot::new("corrupt-table");
    let root = temp.path();
    let storage_key = String::from("https://example.com");
    let directory = storage_key_directory(root, &storage_key);
    fs::create_dir_all(&directory).expect("create storage directory");
    let table_path = directory.join("table.json");
    let corrupt = b"{not a file system table";
    fs::write(&table_path, corrupt).expect("write corrupt table");

    let next_entry_id = AtomicU64::new(1);
    let result = load_storage_key_on_disk(root, &storage_key, &next_entry_id, &Mutex::new(()));
    let error = result.err().expect("corrupt table fails to load");
    assert_eq!(error.name, "UnknownError");
    assert_eq!(
        fs::read(&table_path).expect("table still readable"),
        corrupt
    );
}

#[test]
fn fresh_table_creates_root() {
    let temp = TempRoot::new("fresh-table");
    let root = temp.path();
    let storage_key = String::from("https://example.com");
    let next_entry_id = AtomicU64::new(1);
    let loaded = load_storage_key_on_disk(root, &storage_key, &next_entry_id, &Mutex::new(()))
        .expect("fresh origin loads");
    assert_eq!(loaded.entries.len(), 1);
    assert!(loaded.entries[0].parent.is_none());
    assert_eq!(loaded.root_id, loaded.entries[0].id);
    assert!(
        storage_key_directory(root, &storage_key)
            .join("table.json")
            .exists()
    );
}

#[test]
fn table_write_failure_is_reported() {
    let temp = TempRoot::new("table-write");
    let root = temp.path();
    let storage_key = String::from("https://example.com");
    let directory = storage_key_directory(root, &storage_key);
    fs::create_dir_all(directory.parent().expect("filesystem directory"))
        .expect("create filesystem directory");
    fs::write(&directory, b"not a directory").expect("block storage directory path");

    let result = write_storage_table(root, &storage_key, b"{}");
    assert!(result.is_err());
}

#[test]
fn write_chunk_owned_error_still_drops_owned_stream() {
    let temp = TempRoot::new("owned-write-error");
    let root = temp.path();
    let (mut manager, completion_receiver) = new_manager_with_completion(root);
    let storage_key = String::from("https://example.com");
    manager.storage_keys.insert(storage_key.clone(), 1);
    insert_locked_file(&mut manager, &storage_key, 2);

    let swap_directory = root.join("filesystem").join("swap");
    fs::create_dir_all(&swap_directory).expect("create swap directory");
    let swap_path = swap_directory.join("owner-swap.bin");
    fs::write(&swap_path, b"owner bytes").expect("write swap file");

    let owner = Uuid::new_v4();
    let owner_env = EventLoopId::new();
    let owner_stream_id = FileSystemId::new(owner, 1);
    manager.writables.insert(
        owner_stream_id,
        WritableState {
            entry: 2,
            env: owner_env,
            content_process: owner,
            storage_key: storage_key.clone(),
            swap_path: swap_path.clone(),
            seek_offset: 0,
            open: true,
        },
    );

    let (reply_sender, _reply_receiver) = ipc::channel::<Command>().expect("create reply channel");
    let reply = FileSystemReplyTarget {
        content_command_sender: reply_sender,
        document_id: DocumentId::new(),
    };
    let call = FileSystemId::new(owner, 2);
    manager.enqueue_request(
        FileSystemRequest::WriteChunk {
            reply,
            call,
            content_process: owner,
            env: owner_env,
            storage_key: storage_key.clone(),
            stream_id: owner_stream_id,
            chunk: FileSystemWriteChunk::Truncate {
                size: super::MAX_FILE_SIZE + 1,
            },
        },
        0,
    );
    let completion = completion_receiver
        .recv()
        .expect("worker completion arrives");
    manager.handle_completion(completion);

    assert!(!swap_path.exists());
    assert!(!manager.writables.contains_key(&owner_stream_id));
    let entry = manager.entries.get(&2).expect("entry remains");
    assert_eq!(entry.lock, LOCK_OPEN);
    assert_eq!(entry.shared_count, 0);
}

#[test]
fn repeated_file_blob_exceeding_limit_is_rejected_before_read() {
    let temp = TempRoot::new("repeated-file-blob");
    let root = temp.path();
    let (mut manager, completion_receiver) = new_manager_with_completion(root);
    let storage_key = String::from("https://example.com");
    let content_process = Uuid::new_v4();
    manager.storage_keys.insert(storage_key.clone(), 1);
    manager
        .authorized_storage_keys
        .entry(content_process)
        .or_default()
        .insert(storage_key.clone());
    let file_bytes = vec![7u8; 1024 * 1024];
    let entry = insert_file_with_bytes(&mut manager, root, &storage_key, 2, &file_bytes);
    let reference = manager.sign_reference(&entry, entry.version);
    let part = SerializedBlobPart::File {
        snapshot_state: reference,
        offset: 0,
        length: file_bytes.len() as u64,
    };
    let blob = SerializedBlob {
        type_: String::new(),
        byte_sequence: vec![part; 65],
    };
    let (reply_sender, reply_receiver) =
        ipc::channel::<Result<SharedBytes, FileSystemError>>().expect("create reply channel");
    manager.enqueue_request(
        FileSystemRequest::ReadBlobSync {
            reply: reply_sender,
            content_process,
            storage_key,
            blob,
        },
        0,
    );
    let mut handled = 0;
    let response = loop {
        match reply_receiver.try_recv() {
            Ok(incoming) => break incoming.payload,
            Err(_) => {
                let completion = completion_receiver
                    .recv_timeout(Duration::from_secs(5))
                    .expect("inspection completion arrives");
                manager.handle_completion(completion);
                handled += 1;
                assert!(handled < 10, "the repeated-file read submitted extra jobs");
            }
        }
    };
    let error = response.expect_err("the oversized blob is rejected");
    assert_eq!(error.name, "QuotaExceededError");
    assert_eq!(handled, 1, "only the metadata inspection job runs");
}

#[test]
fn copy_record_exceeding_limit_is_rejected_before_read() {
    let temp = TempRoot::new("copy-record-limit");
    let root = temp.path();
    let (mut manager, completion_receiver) = new_manager_with_completion(root);
    let storage_key = String::from("https://example.com");
    let content_process = Uuid::new_v4();
    manager.storage_keys.insert(storage_key.clone(), 1);
    manager
        .authorized_storage_keys
        .entry(content_process)
        .or_default()
        .insert(storage_key.clone());
    let file_bytes = vec![3u8; 1024 * 1024];
    let entry = insert_file_with_bytes(&mut manager, root, &storage_key, 2, &file_bytes);
    let reference = manager.sign_reference(&entry, entry.version);
    let part = SerializedBlobPart::File {
        snapshot_state: reference,
        offset: 0,
        length: file_bytes.len() as u64,
    };
    let record = SerializedRecord::Blob(SerializedBlob {
        type_: String::new(),
        byte_sequence: vec![part; 65],
    });
    let (reply_sender, reply_receiver) = unbounded();
    let key = IdbStateId::new(Uuid::new_v4(), 11);
    manager.enqueue_operation(
        storage_key.clone(),
        FileSystemOperation::CopyRecord(CopyRecordRequest {
            key,
            content_process,
            record,
            reply: reply_sender,
        }),
    );
    let mut handled = 0;
    let (completed_key, result) = loop {
        match reply_receiver.try_recv() {
            Ok(completion) => break completion,
            Err(TryRecvError::Empty) => {
                let completion = completion_receiver
                    .recv_timeout(Duration::from_secs(5))
                    .expect("inspection completion arrives");
                manager.handle_completion(completion);
                handled += 1;
                assert!(handled < 10, "the oversized copy submitted extra jobs");
            }
            Err(TryRecvError::Disconnected) => panic!("copy reply channel closed"),
        }
    };
    assert_eq!(completed_key, key);
    let error = result.expect_err("the oversized record is rejected");
    assert_eq!(error.name, "QuotaExceededError");
    assert_eq!(handled, 1, "only the metadata inspection job runs");
}

#[test]
fn mixed_blob_with_large_buffer_streams_every_chunk() {
    let temp = TempRoot::new("mixed-blob-stream");
    let root = temp.path();
    let (mut manager, completion_receiver) = new_manager_with_completion(root);
    let storage_key = String::from("https://example.com");
    let content_process = Uuid::new_v4();
    let env = EventLoopId::new();
    let stream_id = FileSystemId::new(content_process, 1);
    manager.storage_keys.insert(storage_key.clone(), 1);
    manager
        .authorized_storage_keys
        .entry(content_process)
        .or_default()
        .insert(storage_key.clone());
    let file_bytes: Vec<u8> = (0..1024).map(|index| (index % 251) as u8).collect();
    let buffer_bytes: Vec<u8> = (0..(STREAM_CHUNK_SIZE * 8 + 123))
        .map(|index| ((index * 7) % 256) as u8)
        .collect();
    let entry = insert_file_with_bytes(&mut manager, root, &storage_key, 2, &file_bytes);
    let reference = manager.sign_reference(&entry, entry.version);
    let blob = SerializedBlob {
        type_: String::new(),
        byte_sequence: vec![
            SerializedBlobPart::File {
                snapshot_state: reference,
                offset: 0,
                length: file_bytes.len() as u64,
            },
            SerializedBlobPart::Bytes(buffer_bytes.clone()),
        ],
    };
    let (reply_sender, reply_receiver) = ipc::channel::<Command>().expect("create reply channel");
    let reply = FileSystemReplyTarget {
        content_command_sender: reply_sender,
        document_id: DocumentId::new(),
    };
    manager.enqueue_request(
        FileSystemRequest::GetStream {
            reply,
            content_process,
            env,
            storage_key: storage_key.clone(),
            stream_id,
            blob,
        },
        0,
    );
    let total_length = file_bytes.len() + buffer_bytes.len();
    let chunk_count = total_length.div_ceil(STREAM_CHUNK_SIZE);
    for _ in 0..chunk_count {
        manager.enqueue_request(
            FileSystemRequest::ReadStreamChunk {
                content_process,
                env,
                stream_id,
            },
            0,
        );
    }
    let mut collected = Vec::new();
    let mut closed = false;
    let mut handled = 0;
    while !closed {
        while let Ok(incoming) = reply_receiver.try_recv() {
            match incoming.payload {
                Command::FileSystemTask {
                    task:
                        FileSystemTask::StreamChunk {
                            stream_id: task_stream_id,
                            result,
                        },
                    ..
                } => {
                    assert_eq!(task_stream_id, stream_id);
                    let bytes = result.expect("stream chunk succeeds");
                    assert!(bytes.as_slice().len() <= STREAM_CHUNK_SIZE);
                    collected.extend_from_slice(bytes.as_slice());
                }
                Command::FileSystemTask {
                    task:
                        FileSystemTask::StreamClose {
                            stream_id: closed_id,
                        },
                    ..
                } => {
                    assert_eq!(closed_id, stream_id);
                    closed = true;
                }
                _ => panic!("unexpected content command"),
            }
        }
        if closed {
            break;
        }
        let completion = completion_receiver
            .recv_timeout(Duration::from_secs(5))
            .expect("stream completion arrives");
        manager.handle_completion(completion);
        handled += 1;
        assert!(handled < 10, "mixed stream submitted extra jobs");
    }
    let mut expected = file_bytes;
    expected.extend_from_slice(&buffer_bytes);
    assert_eq!(collected, expected);
    assert!(!manager.reads.contains_key(&stream_id));
    let entry = manager.entries.get(&2).expect("entry remains");
    assert_eq!(entry.lock, LOCK_OPEN);
    assert_eq!(entry.shared_count, 0);
}

#[test]
fn cancel_immediately_after_stream_releases_pending_read() {
    let temp = TempRoot::new("cancel-early-stream");
    let root = temp.path();
    let (mut manager, completion_receiver) = new_manager_with_completion(root);
    let storage_key = String::from("https://example.com");
    let content_process = Uuid::new_v4();
    let env = EventLoopId::new();
    let stream_id = FileSystemId::new(content_process, 1);
    manager.storage_keys.insert(storage_key.clone(), 1);
    manager
        .authorized_storage_keys
        .entry(content_process)
        .or_default()
        .insert(storage_key.clone());
    let file_bytes = vec![5u8; STREAM_CHUNK_SIZE * 2];
    let entry = insert_file_with_bytes(&mut manager, root, &storage_key, 2, &file_bytes);
    let reference = manager.sign_reference(&entry, entry.version);
    let blob = SerializedBlob {
        type_: String::new(),
        byte_sequence: vec![SerializedBlobPart::File {
            snapshot_state: reference,
            offset: 0,
            length: file_bytes.len() as u64,
        }],
    };
    let (reply_sender, reply_receiver) = ipc::channel::<Command>().expect("create reply channel");
    let reply = FileSystemReplyTarget {
        content_command_sender: reply_sender,
        document_id: DocumentId::new(),
    };
    manager.enqueue_request(
        FileSystemRequest::GetStream {
            reply,
            content_process,
            env,
            storage_key,
            stream_id,
            blob,
        },
        0,
    );
    manager.enqueue_request(
        FileSystemRequest::CancelStream {
            content_process,
            env,
            stream_id,
        },
        0,
    );
    let completion = completion_receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("inspection completion arrives");
    manager.handle_completion(completion);
    assert!(!manager.reads.contains_key(&stream_id));
    let entry = manager.entries.get(&2).expect("entry remains");
    assert_eq!(entry.lock, LOCK_OPEN);
    assert_eq!(entry.shared_count, 0);
    assert!(
        reply_receiver.try_recv().is_err(),
        "a canceled stream sends no chunk or close task"
    );
}

#[test]
fn hmac_rejects_tampering_and_accepts_valid() {
    let temp = TempRoot::new("hmac");
    let manager = new_manager(temp.path());
    let entry = Entry {
        id: 3,
        storage_key: String::from("https://example.com"),
        kind: FileSystemHandleKind::File,
        name: String::from("file"),
        path: vec![String::new(), String::from("file")],
        parent: Some(1),
        present: true,
        version: 2,
        last_modified_ms: 0,
        lock: LOCK_OPEN,
        shared_count: 0,
    };
    let reference = manager.sign_reference(&entry, 2);
    assert!(manager.verify_reference(&entry, &reference));
    let mut tampered = reference.clone();
    tampered.version = 3;
    assert!(!manager.verify_reference(&entry, &tampered));
}
