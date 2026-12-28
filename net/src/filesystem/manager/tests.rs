use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;

use crossbeam_channel::{Receiver, unbounded};
use ipc::SharedBytes;
use ipc_messages::content::{Command, DocumentId, EventLoopId};
use ipc_messages::filesystem::{
    FileSystemHandleKind, FileSystemId, FileSystemReplyTarget, FileSystemRequest, FileSystemTask,
    FileSystemWriteChunk, FileSystemWriteData,
};
use uuid::Uuid;

use super::persistence::{load_storage_key_on_disk, storage_key_directory, write_storage_table};
use super::{
    Entry, FileSystemCompletion, FileSystemManager, LOCK_OPEN, LOCK_SHARED, WritableState,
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
    manager.enqueue_request(FileSystemRequest::WriteChunk {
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
    });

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
    manager.enqueue_request(FileSystemRequest::WriteChunk {
        reply,
        call,
        content_process: owner,
        env: owner_env,
        storage_key: storage_key.clone(),
        stream_id: owner_stream_id,
        chunk: FileSystemWriteChunk::Truncate {
            size: super::MAX_FILE_SIZE + 1,
        },
    });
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
