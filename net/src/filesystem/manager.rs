//! <https://fs.spec.whatwg.org/>

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::mem::take;
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::panic::{AssertUnwindSafe, Location, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{SystemTime, UNIX_EPOCH};

use crossbeam_channel::{Receiver, Sender, unbounded};
use ipc::SharedBytes;
use ipc_messages::content::{Command, EventLoopId, FetchResponse};
use ipc_messages::filesystem::{
    FileReference, FileSystemError, FileSystemHandleKind, FileSystemReplyTarget, FileSystemRequest,
    FileSystemSyncReply, FileSystemTask, FileSystemTaskValue, FileSystemWriteChunk,
    FileSystemWriteData, Locator, SerializedBlob, SerializedBlobPart, SignedLocator,
};
use ipc_messages::safe_passing_of_structured_data::SerializedRecord;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use verification::TLATracer;

use crate::backend::FetchReplySender;
use crate::thread_pool::{ThreadPool, ThreadPoolJob};

const LOCK_OPEN: u8 = 0;
const LOCK_SHARED: u8 = 1;
const LOCK_EXCLUSIVE: u8 = 2;

/// The largest file the bucket file system stores until storage quotas exist.
const MAX_FILE_SIZE: u64 = 64 * 1024 * 1024;
/// The largest chunk read from or streamed to content at once.
const STREAM_CHUNK_SIZE: usize = 64 * 1024;

#[derive(Debug, Clone)]
struct Entry {
    id: u64,
    storage_key: String,
    kind: FileSystemHandleKind,
    name: String,
    path: Vec<String>,
    parent: Option<u64>,
    present: bool,
    version: u64,
    last_modified_ms: i64,
    lock: u8,
    shared_count: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedEntry {
    id: u64,
    parent: Option<u64>,
    name: String,
    kind: FileSystemHandleKind,
    version: u64,
    last_modified_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedTable {
    next_entry_id: u64,
    entries: Vec<PersistedEntry>,
}

#[derive(Debug, Clone)]
struct WritableState {
    entry: u64,
    env: EventLoopId,
    content_process: Uuid,
    storage_key: String,
    swap_path: PathBuf,
    seek_offset: u64,
    open: bool,
}

#[derive(Debug, Clone)]
struct AccessState {
    entry: u64,
    env: EventLoopId,
    content_process: Uuid,
    storage_key: String,
    cursor: u64,
    open: bool,
}

#[derive(Debug, Clone)]
struct IteratorState {
    content_process: Uuid,
    env: EventLoopId,
    storage_key: String,
    directory: u64,
    remaining: Vec<u64>,
}

struct PendingFileRequest {
    request: FileSystemRequest,
    sequence: u64,
}

pub(crate) struct BlobFetchRequest {
    pub(crate) request_id: Uuid,
    pub(crate) content_process: Uuid,
    pub(crate) storage_key: String,
    pub(crate) blob: SerializedBlob,
    pub(crate) final_url: String,
    pub(crate) content_type: String,
    pub(crate) reply: FetchReplySender,
}

pub(crate) type CopyCompletion = (u64, Result<SerializedRecord, FileSystemError>);

struct CopyRecordRequest {
    content_process: Uuid,
    copy_id: u64,
    record: SerializedRecord,
    reply: Sender<CopyCompletion>,
}

type FileSystemEffect = Box<dyn FnOnce(&mut FileSystemManager) + Send>;
type FileSystemJobRun = Box<dyn FnOnce() -> FileSystemEffect + Send>;

enum FileSystemOperation {
    LoadStorageKey {
        storage_key: String,
    },
    Request(FileSystemRequest),
    BlobFetch(BlobFetchRequest),
    CopyRecord(CopyRecordRequest),
    ReleaseEnvironmentForStorageKey {
        content_process: Uuid,
        env: EventLoopId,
        storage_key: String,
    },
    ReleaseContentProcessForStorageKey {
        content_process: Uuid,
        storage_key: String,
    },
}

enum OperationFailure {
    None,
    Settle {
        reply: FileSystemReplyTarget,
        call: u64,
    },
    SyncRead {
        reply: ipc::IpcSender<FileSystemSyncReply>,
    },
    SyncWritten {
        reply: ipc::IpcSender<FileSystemSyncReply>,
    },
    SyncTruncated {
        reply: ipc::IpcSender<FileSystemSyncReply>,
    },
    SyncSize {
        reply: ipc::IpcSender<FileSystemSyncReply>,
    },
    SyncFlushed {
        reply: ipc::IpcSender<FileSystemSyncReply>,
    },
    SyncClosed {
        reply: ipc::IpcSender<FileSystemSyncReply>,
    },
    ReadBlobSync {
        reply: ipc::IpcSender<Result<SharedBytes, FileSystemError>>,
    },
    GetStream {
        reply: FileSystemReplyTarget,
        stream_id: u64,
    },
    BlobFetch {
        request_id: Uuid,
        reply: FetchReplySender,
    },
    CopyRecord {
        copy_id: u64,
        reply: Sender<CopyCompletion>,
    },
}

struct FileSystemJob {
    storage_key: String,
    operation_id: u64,
    run: FileSystemJobRun,
    panic_effect: FileSystemEffect,
}

struct FileSystemCompletion {
    storage_key: String,
    operation_id: u64,
    effect: FileSystemEffect,
}

impl FileSystemOperation {
    fn failure(&self) -> OperationFailure {
        match self {
            FileSystemOperation::LoadStorageKey { .. } => OperationFailure::None,
            FileSystemOperation::Request(request) => match request {
                FileSystemRequest::GetDirectory { reply, call, .. }
                | FileSystemRequest::GetFileHandle { reply, call, .. }
                | FileSystemRequest::GetDirectoryHandle { reply, call, .. }
                | FileSystemRequest::RemoveEntry { reply, call, .. }
                | FileSystemRequest::ResolveEntry { reply, call, .. }
                | FileSystemRequest::IsSameEntry { reply, call, .. }
                | FileSystemRequest::IterateEntry { reply, call, .. }
                | FileSystemRequest::GetFile { reply, call, .. }
                | FileSystemRequest::CreateWritable { reply, call, .. }
                | FileSystemRequest::WriteChunk { reply, call, .. }
                | FileSystemRequest::CloseWritable { reply, call, .. }
                | FileSystemRequest::CreateSyncAccessHandle { reply, call, .. } => {
                    OperationFailure::Settle {
                        reply: reply.clone(),
                        call: *call,
                    }
                }
                FileSystemRequest::AbortWritable { .. }
                | FileSystemRequest::ReleaseEnvironment { .. }
                | FileSystemRequest::ReleaseContentProcess { .. } => OperationFailure::None,
                FileSystemRequest::SyncAccessRead { reply, .. } => OperationFailure::SyncRead {
                    reply: reply.clone(),
                },
                FileSystemRequest::SyncAccessWrite { reply, .. } => OperationFailure::SyncWritten {
                    reply: reply.clone(),
                },
                FileSystemRequest::SyncAccessTruncate { reply, .. } => {
                    OperationFailure::SyncTruncated {
                        reply: reply.clone(),
                    }
                }
                FileSystemRequest::SyncAccessGetSize { reply, .. } => OperationFailure::SyncSize {
                    reply: reply.clone(),
                },
                FileSystemRequest::SyncAccessFlush { reply, .. } => OperationFailure::SyncFlushed {
                    reply: reply.clone(),
                },
                FileSystemRequest::SyncAccessClose { reply, .. } => OperationFailure::SyncClosed {
                    reply: reply.clone(),
                },
                FileSystemRequest::ReadBlobSync { reply, .. } => OperationFailure::ReadBlobSync {
                    reply: reply.clone(),
                },
                FileSystemRequest::GetStream {
                    reply, stream_id, ..
                } => OperationFailure::GetStream {
                    reply: reply.clone(),
                    stream_id: *stream_id,
                },
            },
            FileSystemOperation::BlobFetch(request) => OperationFailure::BlobFetch {
                request_id: request.request_id,
                reply: request.reply.clone(),
            },
            FileSystemOperation::CopyRecord(request) => OperationFailure::CopyRecord {
                copy_id: request.copy_id,
                reply: request.reply.clone(),
            },
            FileSystemOperation::ReleaseEnvironmentForStorageKey { .. }
            | FileSystemOperation::ReleaseContentProcessForStorageKey { .. } => {
                OperationFailure::None
            }
        }
    }
}

impl ThreadPoolJob for FileSystemJob {
    type Completion = FileSystemCompletion;

    fn execute(self) -> FileSystemCompletion {
        let FileSystemJob {
            storage_key,
            operation_id,
            run,
            panic_effect,
        } = self;
        let effect = match catch_unwind(AssertUnwindSafe(run)) {
            Ok(effect) => effect,
            Err(payload) => {
                let message = payload
                    .downcast_ref::<&str>()
                    .map(|message| (*message).to_owned())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| String::from("unknown panic"));
                log::error!("file system worker job panicked: {message}");
                panic_effect
            }
        };
        FileSystemCompletion {
            storage_key,
            operation_id,
            effect,
        }
    }
}

struct QueuedOperation {
    id: u64,
    operation: Option<FileSystemOperation>,
}

#[derive(Default)]
struct StorageKeyQueue {
    queue: std::collections::VecDeque<QueuedOperation>,
    active_id: Option<u64>,
}

#[derive(Clone)]
struct FileReadSpec {
    path: PathBuf,
    offset: u64,
    length: u64,
}

enum ChildPreparation {
    Existing {
        locator: SignedLocator,
    },
    Create {
        locator: SignedLocator,
        entry: Box<Entry>,
        root: PathBuf,
        files_directory: PathBuf,
        disk_path: Option<PathBuf>,
        table_bytes: Option<Vec<u8>>,
        next_entry_id: u64,
        next_entry_id_lock: Arc<Mutex<()>>,
    },
}

type CloseWritablePreparation = (WritableState, PathBuf, u64, i64, Option<Vec<u8>>, PathBuf);
type SyncWritePreparation = (
    PathBuf,
    (PathBuf, String),
    u64,
    u64,
    Option<Vec<u8>>,
    u64,
    i64,
);
type SyncTruncatePreparation = (PathBuf, (PathBuf, String), Option<Vec<u8>>, u64, i64);
type RemoveEntryPreparation = (Vec<Entry>, Vec<PathBuf>, PathBuf, String, Option<Vec<u8>>);
type WriteBlobCopyPreparation = (Vec<WriteSegment>, u64, bool);

enum WriteSegment {
    Bytes(Vec<u8>),
    File(FileReadSpec),
}

enum BlobReadSegment {
    Bytes(Vec<u8>),
    File(FileReadSpec),
}

pub(crate) enum ManagerCommand {
    Request {
        request: FileSystemRequest,
        sequence: u64,
    },
    Barrier(u64),
    ReleaseBarrier(u64),
    RegisterContentProcess(Uuid),
    AuthorizeStorageKey {
        content_process: Uuid,
        storage_key: String,
    },
    /// Copies a record's file-referenced byte-sequence parts for IndexedDB
    /// storage; the result is delivered on `reply`.
    CopyRecordForStorage {
        sequence: u64,
        content_process: Uuid,
        storage_key: String,
        copy_id: u64,
        record: SerializedRecord,
        reply: Sender<CopyCompletion>,
    },
    ReadBlobForFetch {
        request: BlobFetchRequest,
    },
    SetTracer(TLATracer),
    Shutdown,
}

pub(crate) struct FileSystemHandle {
    sender: Option<Sender<ManagerCommand>>,
    join: Option<JoinHandle<()>>,
}

#[derive(Clone)]
pub(crate) struct FileSystemCopyHandle {
    sender: Sender<ManagerCommand>,
    completions: Sender<CopyCompletion>,
}

impl FileSystemCopyHandle {
    pub(crate) fn copy_record_for_storage(
        &self,
        sequence: u64,
        content_process: Uuid,
        storage_key: String,
        copy_id: u64,
        record: SerializedRecord,
    ) -> Result<(), FileSystemError> {
        if let Err(error) = self.sender.send(ManagerCommand::CopyRecordForStorage {
            sequence,
            content_process,
            storage_key,
            copy_id,
            record,
            reply: self.completions.clone(),
        }) {
            log::error!("failed to send file system copy request: {error}");
            if let Err(send_error) = self.sender.send(ManagerCommand::ReleaseBarrier(sequence)) {
                log::error!("failed to release file system copy barrier: {send_error}");
            }
            return Err(FileSystemError::new(
                "UnknownError",
                "the file system is unavailable",
            ));
        }
        Ok(())
    }

    pub(crate) fn release_barrier(&self, sequence: u64) {
        if sequence == 0 {
            return;
        }
        if let Err(error) = self.sender.send(ManagerCommand::ReleaseBarrier(sequence)) {
            log::error!("failed to release file system copy barrier: {error}");
        }
    }
}

impl FileSystemHandle {
    pub(crate) fn spawn(root: PathBuf) -> Self {
        let (sender, receiver) = unbounded::<ManagerCommand>();
        let root_for_thread = root.clone();
        let join = thread::Builder::new()
            .name(String::from("filesystem-manager"))
            .spawn(move || run_manager(root_for_thread, receiver));
        match join {
            Ok(join) => Self {
                sender: Some(sender),
                join: Some(join),
            },
            Err(error) => {
                log::error!("failed to spawn file system manager thread: {error}");
                Self {
                    sender: None,
                    join: None,
                }
            }
        }
    }

    pub(crate) fn read_blob_for_fetch(&self, request: BlobFetchRequest) -> Result<(), String> {
        let Some(sender) = &self.sender else {
            return Err(String::from("the file system is unavailable"));
        };
        sender
            .send(ManagerCommand::ReadBlobForFetch { request })
            .map_err(|error| format!("failed to send blob fetch to file system manager: {error}"))
    }

    pub(crate) fn handle_request(&self, request: FileSystemRequest, sequence: u64) {
        let Some(sender) = &self.sender else {
            return;
        };
        if let Err(error) = sender.send(ManagerCommand::Request { request, sequence }) {
            log::error!("failed to send file system request to manager thread: {error}");
        }
    }

    pub(crate) fn begin_barrier(&self, sequence: u64) {
        let Some(sender) = &self.sender else {
            return;
        };
        if let Err(error) = sender.send(ManagerCommand::Barrier(sequence)) {
            log::error!("failed to send file system barrier: {error}");
        }
    }

    pub(crate) fn register_content_process(&self, content_process: Uuid) {
        let Some(sender) = &self.sender else {
            return;
        };
        if let Err(error) = sender.send(ManagerCommand::RegisterContentProcess(content_process)) {
            log::error!("failed to register file system content process: {error}");
        }
    }

    pub(crate) fn authorize_storage_key(&self, content_process: Uuid, storage_key: String) {
        let Some(sender) = &self.sender else {
            return;
        };
        if let Err(error) = sender.send(ManagerCommand::AuthorizeStorageKey {
            content_process,
            storage_key,
        }) {
            log::error!("failed to authorize file system storage key: {error}");
        }
    }

    pub(crate) fn copy_handle(
        &self,
        completions: Sender<CopyCompletion>,
    ) -> Option<FileSystemCopyHandle> {
        self.sender.as_ref().map(|sender| FileSystemCopyHandle {
            sender: sender.clone(),
            completions,
        })
    }

    pub(crate) fn set_tracer(&self, tracer: TLATracer) {
        let Some(sender) = &self.sender else {
            return;
        };
        if let Err(error) = sender.send(ManagerCommand::SetTracer(tracer)) {
            log::error!("failed to send file system tracer update to manager thread: {error}");
        }
    }

    pub(crate) fn shutdown(&mut self) {
        if let Some(sender) = self.sender.take()
            && let Err(error) = sender.send(ManagerCommand::Shutdown)
        {
            log::error!("failed to send file system manager shutdown: {error}");
        }
        if let Some(join) = self.join.take()
            && let Err(error) = join.join()
        {
            log::error!("file system manager thread panicked: {error:?}");
        }
    }
}

impl Drop for FileSystemHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn run_manager(root: PathBuf, receiver: Receiver<ManagerCommand>) {
    let signing_key = load_or_create_signing_key(&root);
    let run_nonce = random_bytes::<32>();
    let (completion_sender, completion_receiver) = unbounded::<FileSystemCompletion>();
    let mut manager = FileSystemManager::new(root, signing_key, run_nonce, completion_sender);
    loop {
        crossbeam_channel::select! {
            recv(receiver) -> command => {
                match command {
                    Ok(ManagerCommand::Request { request, sequence }) => {
                        if manager.is_blocked(sequence) {
                            manager
                                .blocked_requests
                                .push(PendingFileRequest { request, sequence });
                        } else {
                            manager.enqueue_request(request);
                        }
                    }
                    Ok(ManagerCommand::Barrier(sequence)) => {
                        manager.pending_barriers.insert(sequence);
                    }
                    Ok(ManagerCommand::ReleaseBarrier(sequence)) => {
                        manager.pending_barriers.remove(&sequence);
                        manager.process_unblocked_requests();
                    }
                    Ok(ManagerCommand::RegisterContentProcess(content_process)) => {
                        manager.register_content_process(content_process)
                    }
                    Ok(ManagerCommand::AuthorizeStorageKey {
                        content_process,
                        storage_key,
                    }) => manager.authorize_storage_key(content_process, storage_key),
                    Ok(ManagerCommand::CopyRecordForStorage {
                        sequence,
                        content_process,
                        storage_key,
                        copy_id,
                        record,
                        reply,
                    }) => {
                        let key = storage_key.clone();
                        manager.enqueue_operation(
                            key,
                            FileSystemOperation::CopyRecord(CopyRecordRequest {
                                content_process,
                                copy_id,
                                record,
                                reply,
                            }),
                        );
                        manager.pending_barriers.remove(&sequence);
                        manager.process_unblocked_requests();
                    }
                    Ok(ManagerCommand::ReadBlobForFetch { request }) => {
                        let storage_key = request.storage_key.clone();
                        manager.enqueue_operation(
                            storage_key,
                            FileSystemOperation::BlobFetch(request),
                        );
                    }
                    Ok(ManagerCommand::SetTracer(tracer)) => manager.set_tracer(tracer),
                    Ok(ManagerCommand::Shutdown) => break,
                    Err(_) => break,
                }
            }
            recv(completion_receiver) -> completion => {
                match completion {
                    Ok(completion) => manager.handle_completion(completion),
                    Err(_) => break,
                }
            }
        }
    }
}
fn random_bytes<const N: usize>() -> [u8; N] {
    let mut bytes = [0u8; N];
    if let Err(error) = getrandom::getrandom(&mut bytes) {
        panic!("failed to obtain OS randomness for the file system key: {error}");
    }
    bytes
}

fn load_or_create_signing_key(root: &Path) -> [u8; 32] {
    let directory = root.join("filesystem");
    if let Err(error) = fs::create_dir_all(&directory) {
        log::error!("failed to create file system directory: {error}");
    }
    let path = directory.join("signing-key");
    match fs::read(&path) {
        Ok(bytes) if bytes.len() == 32 => {
            #[cfg(unix)]
            {
                if let Err(error) = fs::set_permissions(&path, fs::Permissions::from_mode(0o600)) {
                    log::error!("failed to restrict file system signing key permissions: {error}");
                }
            }
            let mut key = [0u8; 32];
            key.copy_from_slice(&bytes);
            key
        }
        _ => {
            let key = random_bytes::<32>();
            write_private_atomic(&directory, &path, &key);
            key
        }
    }
}

fn write_private_atomic(directory: &Path, path: &Path, bytes: &[u8]) {
    let temporary = directory.join(format!(".signing-key.{}.tmp", Uuid::new_v4()));
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        options.mode(0o600);
    }
    let result = (|| -> io::Result<()> {
        let mut file = options.open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        Ok(())
    })();
    if let Err(error) = result {
        log::error!("failed to store file system signing key: {error}");
        if let Err(remove_error) = fs::remove_file(&temporary)
            && remove_error.kind() != ErrorKind::NotFound
        {
            log::error!("failed to remove temporary signing key: {remove_error}");
        }
    }
}

fn hmac_sha256(key: &[u8; 32], message: &[u8]) -> [u8; 32] {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    key_block[..key.len()].copy_from_slice(key);
    let mut inner_pad = [0x36u8; BLOCK_SIZE];
    let mut outer_pad = [0x5cu8; BLOCK_SIZE];
    for index in 0..BLOCK_SIZE {
        inner_pad[index] ^= key_block[index];
        outer_pad[index] ^= key_block[index];
    }
    let mut inner = Sha256::new();
    inner.update(inner_pad);
    inner.update(message);
    let inner_digest = inner.finalize();
    let mut outer = Sha256::new();
    outer.update(outer_pad);
    outer.update(inner_digest);
    let digest = outer.finalize();
    let mut output = [0u8; 32];
    output.copy_from_slice(&digest);
    output
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (left_byte, right_byte) in left.iter().zip(right.iter()) {
        difference |= left_byte ^ right_byte;
    }
    difference == 0
}

fn valid_file_name(name: &str) -> bool {
    // A valid file name is a string that is not an empty string, is not equal
    // to "." or "..", and does not contain '/' or any other character used as
    // path separator on the underlying platform.
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.contains('/')
        && !name.contains('\\')
        && !name.contains('\0')
}

fn storage_key_directory(root: &Path, storage_key: &str) -> PathBuf {
    let mut hasher = Sha256::new();
    hasher.update(storage_key.as_bytes());
    let digest = hasher.finalize();
    let name: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    root.join("filesystem").join(name)
}

/// Reads one file-referenced byte range in bounded chunks for
/// <https://w3c.github.io/FileAPI/#snapshot-state> copies.
fn read_file_range_in_chunks(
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
fn open_reference_file(spec: &FileReadSpec) -> Result<(fs::File, u64, u64), FileSystemError> {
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
fn read_open_file_range(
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

fn read_reference_file(spec: &FileReadSpec) -> Result<Vec<u8>, FileSystemError> {
    let (file, start, length) = open_reference_file(spec)?;
    read_open_file_range(file, start, length)
}

/// Reads the prepared byte-sequence parts of a blob URL fetch in one go.
fn read_blob_segments(segments: Vec<BlobReadSegment>) -> Result<Vec<u8>, FileSystemError> {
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

fn format_file_system_error(error: &FileSystemError) -> String {
    format!("{}: {}", error.name, error.message)
}

fn request_environment(request: &FileSystemRequest) -> Option<(Uuid, EventLoopId)> {
    match request {
        FileSystemRequest::GetDirectory {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::GetFileHandle {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::GetDirectoryHandle {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::RemoveEntry {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::ResolveEntry {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::IsSameEntry {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::IterateEntry {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::GetFile {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::CreateWritable {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::WriteChunk {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::CloseWritable {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::AbortWritable {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::CreateSyncAccessHandle {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::SyncAccessRead {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::SyncAccessWrite {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::SyncAccessTruncate {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::SyncAccessGetSize {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::SyncAccessFlush {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::SyncAccessClose {
            content_process,
            env,
            ..
        }
        | FileSystemRequest::GetStream {
            content_process,
            env,
            ..
        } => Some((*content_process, *env)),
        FileSystemRequest::ReadBlobSync { .. }
        | FileSystemRequest::ReleaseEnvironment { .. }
        | FileSystemRequest::ReleaseContentProcess { .. } => None,
    }
}

fn settle_effect(
    storage_key: String,
    trace: Option<(&'static str, Vec<String>)>,
    reply: FileSystemReplyTarget,
    call: u64,
    result: Result<FileSystemTaskValue, FileSystemError>,
) -> FileSystemEffect {
    Box::new(move |manager| {
        if let Some((event, args)) = trace {
            manager.trace_event(&storage_key, event, args);
        }
        manager.settle(&reply, call, result);
    })
}
fn remove_swap_file(path: &Path) {
    if let Err(error) = fs::remove_file(path)
        && error.kind() != ErrorKind::NotFound
    {
        log::error!("failed to remove file system swap file: {error}");
    }
}

fn create_child_on_disk(
    root: &Path,
    storage_key: &str,
    next_entry_id: u64,
    next_entry_id_lock: &Mutex<()>,
    files_directory: &Path,
    disk_path: Option<&Path>,
    table_bytes: Option<&[u8]>,
) -> Result<(), FileSystemError> {
    let _guard = next_entry_id_lock
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    write_next_entry_id_at_least(root, next_entry_id);
    fs::create_dir_all(files_directory)
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    if let Some(disk_path) = disk_path {
        fs::write(disk_path, b"")
            .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    }
    let Some(bytes) = table_bytes else {
        return Err(FileSystemError::new(
            "UnknownError",
            "the entry table could not be serialized",
        ));
    };
    write_storage_table(root, storage_key, bytes);
    Ok(())
}

fn remove_entry_files(paths: &[PathBuf]) -> Result<(), FileSystemError> {
    for path in paths {
        if let Err(error) = fs::remove_file(path)
            && error.kind() != ErrorKind::NotFound
        {
            return Err(FileSystemError::new("UnknownError", &error.to_string()));
        }
    }
    Ok(())
}

fn write_chunk_error_job(
    key: String,
    env: EventLoopId,
    stream_id: u64,
    reply: FileSystemReplyTarget,
    call: u64,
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

/// Reads a sync access handle's byte range for
/// <https://fs.spec.whatwg.org/#dom-filesystemsyncaccesshandle-read-buffer-filesystemreadwriteoptions-options>
/// steps 3-12 and 15.
fn read_access_file(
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

fn write_storage_table(root: &Path, storage_key: &str, bytes: &[u8]) {
    let directory = storage_key_directory(root, storage_key);
    if let Err(error) = fs::create_dir_all(&directory) {
        log::error!("failed to create file system storage directory: {error}");
        return;
    }
    let path = directory.join("table.json");
    let temporary = directory.join(format!(".table.{}.tmp", Uuid::new_v4()));
    let result = (|| -> io::Result<()> {
        fs::write(&temporary, bytes)?;
        fs::rename(&temporary, &path)?;
        Ok(())
    })();
    if let Err(error) = result {
        log::error!("failed to store file system entry table: {error}");
        if let Err(remove_error) = fs::remove_file(&temporary)
            && remove_error.kind() != ErrorKind::NotFound
        {
            log::error!("failed to remove temporary entry table: {remove_error}");
        }
    }
}

fn write_next_entry_id_at_least(root: &Path, next_entry_id: u64) {
    let path = root.join("filesystem").join("next-entry-id");
    let Some(directory) = path.parent() else {
        return;
    };
    if let Err(error) = fs::create_dir_all(directory) {
        log::error!("failed to create file system directory: {error}");
        return;
    }
    let existing = fs::read_to_string(&path)
        .ok()
        .and_then(|text| text.trim().parse::<u64>().ok())
        .unwrap_or(1);
    let value = existing.max(next_entry_id);
    let temporary = directory.join(format!(".next-entry-id.{}.tmp", Uuid::new_v4()));
    let result = (|| -> io::Result<()> {
        fs::write(&temporary, value.to_string())?;
        fs::rename(&temporary, &path)?;
        Ok(())
    })();
    if let Err(error) = result {
        log::error!("failed to store file system next entry id: {error}");
        if let Err(remove_error) = fs::remove_file(&temporary)
            && remove_error.kind() != ErrorKind::NotFound
        {
            log::error!("failed to remove temporary next entry id file: {remove_error}");
        }
    }
}

fn load_storage_key_on_disk(
    root: &Path,
    storage_key: &str,
    next_entry_id: &AtomicU64,
    next_entry_id_lock: &Mutex<()>,
) -> Result<LoadedStorageKey, FileSystemError> {
    let directory = storage_key_directory(root, storage_key);
    fs::create_dir_all(directory.join("files"))
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    let table_path = directory.join("table.json");
    let mut entries: HashMap<u64, Entry> = HashMap::new();
    let mut loaded_root = None;
    let mut max_id = 0u64;
    let mut table_next_entry_id = 1u64;
    if let Ok(bytes) = fs::read(&table_path) {
        match serde_json::from_slice::<PersistedTable>(&bytes) {
            Ok(table) => {
                table_next_entry_id = table.next_entry_id;
                let mut persisted = table.entries;
                persisted.sort_by_key(|entry| entry.id);
                for persisted_entry in persisted {
                    max_id = max_id.max(persisted_entry.id);
                    let path = match persisted_entry.parent {
                        None => vec![String::new()],
                        Some(parent_id) => match entries.get(&parent_id) {
                            Some(parent) => {
                                let mut path = parent.path.clone();
                                path.push(persisted_entry.name.clone());
                                path
                            }
                            None => continue,
                        },
                    };
                    let entry = Entry {
                        id: persisted_entry.id,
                        storage_key: storage_key.to_owned(),
                        kind: persisted_entry.kind,
                        name: persisted_entry.name,
                        path,
                        parent: persisted_entry.parent,
                        present: true,
                        version: persisted_entry.version,
                        last_modified_ms: persisted_entry.last_modified_ms,
                        lock: LOCK_OPEN,
                        shared_count: 0,
                    };
                    if entry.parent.is_none() {
                        loaded_root = Some(entry.id);
                    }
                    entries.insert(entry.id, entry);
                }
            }
            Err(error) => {
                log::error!("failed to parse file system entry table: {error}");
            }
        }
    }
    let candidate_next = table_next_entry_id.max(max_id + 1);
    let (mut next_value, root_id, created_root) = {
        let _guard = next_entry_id_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let previous = next_entry_id.fetch_max(candidate_next, Ordering::SeqCst);
        let mut next_value = previous.max(candidate_next);
        match loaded_root {
            Some(root_id) => {
                write_next_entry_id_at_least(root, next_value);
                (next_value, root_id, None)
            }
            None => {
                let root_id = next_entry_id.fetch_add(1, Ordering::SeqCst);
                next_value = next_value.max(root_id + 1);
                write_next_entry_id_at_least(root, next_value);
                let root_entry = Entry {
                    id: root_id,
                    storage_key: storage_key.to_owned(),
                    kind: FileSystemHandleKind::Directory,
                    name: String::new(),
                    path: vec![String::new()],
                    parent: None,
                    present: true,
                    version: 0,
                    last_modified_ms: now_ms(),
                    lock: LOCK_OPEN,
                    shared_count: 0,
                };
                (next_value, root_id, Some(root_entry))
            }
        }
    };
    if let Some(root_entry) = created_root {
        entries.insert(root_entry.id, root_entry);
        let mut persisted: Vec<PersistedEntry> = entries
            .values()
            .filter(|entry| entry.present)
            .map(|entry| PersistedEntry {
                id: entry.id,
                parent: entry.parent,
                name: entry.name.clone(),
                kind: entry.kind,
                version: entry.version,
                last_modified_ms: entry.last_modified_ms,
            })
            .collect();
        persisted.sort_by_key(|entry| entry.id);
        if let Ok(bytes) = serde_json::to_vec(&PersistedTable {
            next_entry_id: next_value,
            entries: persisted,
        }) {
            write_storage_table(root, storage_key, &bytes);
        } else {
            log::error!("failed to serialize file system entry table for {storage_key}");
        }
    }
    next_value = next_value.max(next_entry_id.load(Ordering::SeqCst));
    Ok(LoadedStorageKey {
        entries: entries.into_values().collect(),
        root_id,
        next_entry_id: next_value,
    })
}

struct LoadedStorageKey {
    entries: Vec<Entry>,
    root_id: u64,
    next_entry_id: u64,
}

struct FileSystemManager {
    root: PathBuf,
    signing_key: [u8; 32],
    run_nonce: [u8; 32],
    pool: ThreadPool<FileSystemJob>,
    authorized_storage_keys: HashMap<Uuid, HashSet<String>>,
    entries: HashMap<u64, Entry>,
    path_ids: HashMap<(String, Vec<String>), u64>,
    children: HashMap<u64, BTreeMap<String, u64>>,
    next_entry_id: Arc<AtomicU64>,
    next_entry_id_lock: Arc<Mutex<()>>,
    loading_storage_keys: HashSet<String>,
    writables: HashMap<u64, WritableState>,
    accesses: HashMap<u64, AccessState>,
    iterators: HashMap<(Uuid, EventLoopId, u64), IteratorState>,
    next_stream_id: u64,
    next_access_id: u64,
    storage_keys: HashMap<String, u64>,
    environment_storage_keys: HashMap<(Uuid, EventLoopId), String>,
    pending_process_releases: HashMap<Uuid, usize>,
    storage_key_queues: HashMap<String, StorageKeyQueue>,
    next_operation_id: u64,
    touched_entries: HashSet<u64>,
    pending_barriers: BTreeSet<u64>,
    blocked_requests: Vec<PendingFileRequest>,
    tracer: TLATracer,
}

impl FileSystemManager {
    fn new(
        root: PathBuf,
        signing_key: [u8; 32],
        run_nonce: [u8; 32],
        completion_sender: Sender<FileSystemCompletion>,
    ) -> Self {
        let next_entry_id = Arc::new(AtomicU64::new(
            fs::read_to_string(root.join("filesystem").join("next-entry-id"))
                .ok()
                .and_then(|text| text.trim().parse::<u64>().ok())
                .unwrap_or(1),
        ));
        let pool = ThreadPool::new("file system", "filesystem-worker", completion_sender);
        Self {
            root,
            signing_key,
            run_nonce,
            pool,
            authorized_storage_keys: HashMap::new(),
            entries: HashMap::new(),
            path_ids: HashMap::new(),
            children: HashMap::new(),
            next_entry_id,
            next_entry_id_lock: Arc::new(Mutex::new(())),
            loading_storage_keys: HashSet::new(),
            writables: HashMap::new(),
            accesses: HashMap::new(),
            iterators: HashMap::new(),
            next_stream_id: 1,
            next_access_id: 1,
            storage_keys: HashMap::new(),
            environment_storage_keys: HashMap::new(),
            pending_process_releases: HashMap::new(),
            storage_key_queues: HashMap::new(),
            next_operation_id: 1,
            touched_entries: HashSet::new(),
            pending_barriers: BTreeSet::new(),
            blocked_requests: Vec::new(),
            tracer: TLATracer::new("FileSystem", "formal-web:net", None),
        }
    }

    fn set_tracer(&mut self, tracer: TLATracer) {
        self.tracer = tracer;
    }

    fn begin_touched(&mut self) {
        self.touched_entries.clear();
    }

    fn touch(&mut self, entry_id: u64) {
        self.touched_entries.insert(entry_id);
    }

    fn is_blocked(&self, sequence: u64) -> bool {
        self.pending_barriers
            .first()
            .is_some_and(|barrier| *barrier < sequence)
    }

    fn process_unblocked_requests(&mut self) {
        loop {
            let Some(position) = self
                .blocked_requests
                .iter()
                .position(|pending| !self.is_blocked(pending.sequence))
            else {
                return;
            };
            let pending = self.blocked_requests.remove(position);
            self.enqueue_request(pending.request);
        }
    }

    fn enqueue_operation(&mut self, storage_key: String, operation: FileSystemOperation) {
        let id = self.next_operation_id;
        self.next_operation_id += 1;
        let queue = self
            .storage_key_queues
            .entry(storage_key.clone())
            .or_default();
        queue.queue.push_back(QueuedOperation {
            id,
            operation: Some(operation),
        });
        self.dispatch_next(&storage_key);
    }

    fn dispatch_next(&mut self, storage_key: &str) {
        let Some(queue) = self.storage_key_queues.get(storage_key) else {
            return;
        };
        if queue.active_id.is_some() {
            return;
        }
        let Some(front) = queue.queue.front() else {
            return;
        };
        if front.operation.is_none() {
            return;
        }
        let operation_id = front.id;
        let operation = {
            let queue = self
                .storage_key_queues
                .get_mut(storage_key)
                .expect("storage key queue exists");
            queue.active_id = Some(operation_id);
            queue
                .queue
                .front_mut()
                .expect("queued operation exists")
                .operation
                .take()
                .expect("operation is not dispatched")
        };
        let failure = operation.failure();
        let run = self.prepare_operation(storage_key, operation);
        let panic_effect: FileSystemEffect =
            Box::new(move |manager| manager.apply_operation_failure(failure));
        self.pool.submit(FileSystemJob {
            storage_key: storage_key.to_owned(),
            operation_id,
            run,
            panic_effect,
        });
    }

    fn handle_completion(&mut self, completion: FileSystemCompletion) {
        let FileSystemCompletion {
            storage_key,
            operation_id,
            effect,
        } = completion;
        self.begin_touched();
        effect(self);
        let queue = self
            .storage_key_queues
            .get_mut(&storage_key)
            .expect("completion has a storage key queue");
        assert_eq!(
            queue.active_id,
            Some(operation_id),
            "QueuesWellFormed: completion {operation_id} is not the active operation of {storage_key}"
        );
        let front = queue
            .queue
            .front()
            .expect("QueuesWellFormed: active operation is in its queue");
        assert_eq!(
            front.id, operation_id,
            "QueuesWellFormed: active operation {operation_id} is the queue head of {storage_key}"
        );
        queue.queue.pop_front();
        queue.active_id = None;
        self.assert_invariants();
        self.dispatch_next(&storage_key);
    }

    fn apply_operation_failure(&mut self, failure: OperationFailure) {
        let error = FileSystemError::new("UnknownError", "the file system worker panicked");
        match failure {
            OperationFailure::None => {}
            OperationFailure::Settle { reply, call } => {
                self.settle(&reply, call, Err(error));
            }
            OperationFailure::SyncRead { reply } => {
                if let Err(send_error) = reply.send(FileSystemSyncReply::Read(Err(error))) {
                    log::error!("failed to send file system sync reply: {send_error}");
                }
            }
            OperationFailure::SyncWritten { reply } => {
                if let Err(send_error) = reply.send(FileSystemSyncReply::Written(Err(error))) {
                    log::error!("failed to send file system sync reply: {send_error}");
                }
            }
            OperationFailure::SyncTruncated { reply } => {
                if let Err(send_error) = reply.send(FileSystemSyncReply::Truncated(Err(error))) {
                    log::error!("failed to send file system sync reply: {send_error}");
                }
            }
            OperationFailure::SyncSize { reply } => {
                if let Err(send_error) = reply.send(FileSystemSyncReply::Size(Err(error))) {
                    log::error!("failed to send file system sync reply: {send_error}");
                }
            }
            OperationFailure::SyncFlushed { reply } => {
                if let Err(send_error) = reply.send(FileSystemSyncReply::Flushed(Err(error))) {
                    log::error!("failed to send file system sync reply: {send_error}");
                }
            }
            OperationFailure::SyncClosed { reply } => {
                if let Err(send_error) = reply.send(FileSystemSyncReply::Closed(Err(error))) {
                    log::error!("failed to send file system sync reply: {send_error}");
                }
            }
            OperationFailure::ReadBlobSync { reply } => {
                if let Err(send_error) = reply.send(Err(error)) {
                    log::error!("failed to send file system blob sync reply: {send_error}");
                }
            }
            OperationFailure::GetStream { reply, stream_id } => {
                self.send_task(
                    &reply,
                    FileSystemTask::StreamChunk {
                        stream_id,
                        result: Err(error),
                    },
                );
            }
            OperationFailure::BlobFetch { request_id, reply } => {
                if let Err(send_error) =
                    reply.send((request_id, Err(format_file_system_error(&error))))
                {
                    log::error!("failed to send blob fetch error to net: {send_error}");
                }
            }
            OperationFailure::CopyRecord { copy_id, reply } => {
                if let Err(send_error) = reply.send((copy_id, Err(error))) {
                    log::error!("failed to send file system copy error: {send_error}");
                }
            }
        }
    }

    #[track_caller]
    fn trace_event(&mut self, storage_key: &str, event: &str, mut args: Vec<String>) {
        if !self.tracer.is_enabled() {
            return;
        }
        args.push(storage_key.to_owned());
        let location = Location::caller();
        self.tracer
            .log_with_location(None, event, args, location.file(), location.line());
    }

    fn trace_start(&mut self, storage_key: &str, env: EventLoopId) {
        self.trace_event(
            storage_key,
            "StartFileSystemOperation",
            vec![env.to_string()],
        );
    }

    fn register_content_process(&mut self, content_process: Uuid) {
        self.authorized_storage_keys
            .entry(content_process)
            .or_default();
    }

    fn authorize_storage_key(&mut self, content_process: Uuid, storage_key: String) {
        self.authorized_storage_keys
            .entry(content_process)
            .or_default()
            .insert(storage_key.clone());
        if self.storage_keys.contains_key(&storage_key)
            || !self.loading_storage_keys.insert(storage_key.clone())
        {
            return;
        }
        self.enqueue_operation(
            storage_key.clone(),
            FileSystemOperation::LoadStorageKey { storage_key },
        );
    }

    fn assert_storage_key(&self, storage_key: &str) {
        assert!(
            self.storage_keys.contains_key(storage_key),
            "file system storage key {storage_key} was used before it was authorized"
        );
    }

    fn storage_key_is_authorized(&self, content_process: Uuid, storage_key: &str) -> bool {
        self.authorized_storage_keys
            .get(&content_process)
            .is_some_and(|keys| keys.contains(storage_key))
    }

    fn root_string(&self, storage_key: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(storage_key.as_bytes());
        let digest = hasher.finalize();
        digest.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    fn signing_bytes(&self, locator: &Locator) -> Result<Vec<u8>, FileSystemError> {
        let payload = postcard::to_allocvec(locator).map_err(|error| {
            log::error!("failed to serialize file system locator for signing: {error}");
            FileSystemError::new(
                "UnknownError",
                "the file system locator could not be signed",
            )
        })?;
        let mut message = Vec::with_capacity(8 + payload.len());
        message.extend_from_slice(b"locator\0");
        message.extend_from_slice(&payload);
        Ok(hmac_sha256(&self.signing_key, &message).to_vec())
    }

    fn sign_locator(&self, locator: Locator) -> Result<SignedLocator, FileSystemError> {
        let signature = self.signing_bytes(&locator)?;
        Ok(SignedLocator { locator, signature })
    }

    fn verify_locator(&self, signed: &SignedLocator) -> bool {
        match self.signing_bytes(&signed.locator) {
            Ok(expected) => constant_time_eq(&expected, &signed.signature),
            Err(_) => false,
        }
    }

    fn reference_signature(&self, entry: &Entry, version: u64) -> [u8; 32] {
        let mut message = Vec::with_capacity(16 + 32 + entry.storage_key.len() + 16);
        message.extend_from_slice(b"file-reference\0");
        message.extend_from_slice(&self.run_nonce);
        message.extend_from_slice(&(entry.storage_key.len() as u64).to_le_bytes());
        message.extend_from_slice(entry.storage_key.as_bytes());
        message.extend_from_slice(&entry.id.to_le_bytes());
        message.extend_from_slice(&version.to_le_bytes());
        hmac_sha256(&self.signing_key, &message)
    }

    fn sign_reference(&self, entry: &Entry, version: u64) -> FileReference {
        FileReference {
            entry: entry.id,
            version,
            signature: self.reference_signature(entry, version).to_vec(),
        }
    }

    fn verify_reference(&self, entry: &Entry, reference: &FileReference) -> bool {
        let expected = self.reference_signature(entry, reference.version);
        constant_time_eq(&expected, &reference.signature)
    }

    fn storage_files_directory(&self, storage_key: &str) -> PathBuf {
        storage_key_directory(&self.root, storage_key).join("files")
    }

    fn entry_data_path(&self, entry: &Entry) -> PathBuf {
        self.storage_files_directory(&entry.storage_key)
            .join(entry.id.to_string())
    }

    fn insert_entry_indexes(&mut self, entry: &Entry) {
        if !entry.present {
            return;
        }
        self.path_ids
            .insert((entry.storage_key.clone(), entry.path.clone()), entry.id);
        if let Some(parent) = entry.parent {
            self.children
                .entry(parent)
                .or_default()
                .insert(entry.name.clone(), entry.id);
        }
    }

    fn remove_entry_indexes(&mut self, entry: &Entry) {
        self.path_ids
            .remove(&(entry.storage_key.clone(), entry.path.clone()));
        if let Some(parent) = entry.parent
            && let Some(children) = self.children.get_mut(&parent)
        {
            children.remove(&entry.name);
        }
        self.children.remove(&entry.id);
    }

    fn locate_path(&self, storage_key: &str, path: &[String]) -> Option<u64> {
        self.path_ids
            .get(&(storage_key.to_owned(), path.to_vec()))
            .copied()
            .filter(|id| self.entries.get(id).is_some_and(|entry| entry.present))
    }

    fn child_named(&self, parent: u64, name: &str) -> Option<u64> {
        self.children
            .get(&parent)
            .and_then(|children| children.get(name).copied())
            .filter(|id| self.entries.get(id).is_some_and(|entry| entry.present))
    }

    fn children_of(&self, parent: u64) -> Vec<u64> {
        self.children
            .get(&parent)
            .map(|children| children.values().copied().collect())
            .unwrap_or_default()
    }

    fn descendant_locked(&self, entry_id: u64) -> bool {
        let Some(entry) = self.entries.get(&entry_id) else {
            return false;
        };
        if entry.lock != LOCK_OPEN {
            return true;
        }
        if entry.kind == FileSystemHandleKind::Directory {
            return self
                .children_of(entry_id)
                .into_iter()
                .any(|child| self.descendant_locked(child));
        }
        false
    }

    /// <https://fs.spec.whatwg.org/#file-entry-lock-take>
    fn file_entry_lock_take(&mut self, entry_id: u64, exclusive: bool) -> bool {
        let success = {
            let Some(entry) = self.entries.get_mut(&entry_id) else {
                return false;
            };
            // Note: `exclusive` is true for the spec's "exclusive" value and false
            // for "shared".
            // Step 1: Let lock be the file’s lock.
            // Step 2: Let count be the file’s shared lock count.
            // Step 3: If value is "exclusive":
            if exclusive {
                // Step 3.1: If lock is "open":
                if entry.lock == LOCK_OPEN {
                    // Step 3.1.1: Set lock to "taken-exclusive".
                    entry.lock = LOCK_EXCLUSIVE;
                    // Step 3.1.2: Return "success".
                    true
                } else {
                    // Step 5: Return "failure".
                    false
                }
            // Step 4: If value is "shared":
            // Step 4.1: If lock is "open":
            } else if entry.lock == LOCK_OPEN {
                // Step 4.1.1: Set lock to "taken-shared".
                entry.lock = LOCK_SHARED;
                // Step 4.1.2: Set count to 1.
                entry.shared_count = 1;
                // Step 4.1.3: Return "success".
                true
            // Step 4.2: Otherwise, if lock is "taken-shared":
            } else if entry.lock == LOCK_SHARED {
                // Step 4.2.1: Increase count by 1.
                entry.shared_count += 1;
                // Step 4.2.2: Return "success".
                true
            } else {
                // Step 5: Return "failure".
                false
            }
        };
        if success {
            self.touch(entry_id);
        }
        success
    }

    /// <https://fs.spec.whatwg.org/#file-entry-lock-release>
    fn file_entry_lock_release(&mut self, entry_id: u64) {
        if let Some(entry) = self.entries.get_mut(&entry_id) {
            // Step 1: Let lock be the file’s associated lock.
            // Step 2: Let count be the file’s shared lock count.
            // Step 3: If lock is "taken-shared":
            if entry.lock == LOCK_SHARED {
                // Step 3.1: Decrease count by 1.
                entry.shared_count = entry.shared_count.saturating_sub(1);
                // Step 3.2: If count is 0, set lock to "open".
                if entry.shared_count == 0 {
                    entry.lock = LOCK_OPEN;
                }
            } else {
                // Step 4: Otherwise, set lock to "open".
                entry.lock = LOCK_OPEN;
            }
        }
        self.touch(entry_id);
    }

    fn send_task(&mut self, reply: &FileSystemReplyTarget, task: FileSystemTask) {
        if let Err(error) = reply.content_command_sender.send(Command::FileSystemTask {
            document_id: reply.document_id,
            task,
        }) {
            log::error!("failed to send file system task to content: {error}");
        }
    }

    fn settle(
        &mut self,
        reply: &FileSystemReplyTarget,
        call: u64,
        result: Result<FileSystemTaskValue, FileSystemError>,
    ) {
        self.send_task(reply, FileSystemTask::Settle { call, result });
    }

    fn drop_writable_state(&mut self, stream_id: u64) {
        if let Some(state) = self.writables.remove(&stream_id)
            && state.open
        {
            self.file_entry_lock_release(state.entry);
        }
    }

    /// Validates and collects every file reference in a record for
    /// IndexedDB's put(value, key) algorithm.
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

    fn assert_invariants(&mut self) {
        let touched = take(&mut self.touched_entries);
        for entry_id in touched {
            let Some(entry) = self.entries.get(&entry_id) else {
                continue;
            };
            if !entry.present {
                assert!(
                    entry.lock == LOCK_OPEN && entry.shared_count == 0,
                    "LockedEntriesArePresent: locked entry {entry_id} is not present"
                );
                let open_writables = self
                    .writables
                    .values()
                    .filter(|state| state.open && state.entry == entry_id)
                    .count();
                let open_accesses = self
                    .accesses
                    .values()
                    .filter(|state| state.open && state.entry == entry_id)
                    .count();
                assert!(
                    open_writables == 0 && open_accesses == 0,
                    "LocksMatchHolders: absent entry {entry_id} has holders"
                );
                continue;
            }
            let open_writables = self
                .writables
                .values()
                .filter(|state| state.open && state.entry == entry_id)
                .count() as u32;
            let open_accesses = self
                .accesses
                .values()
                .filter(|state| state.open && state.entry == entry_id)
                .count();
            match entry.lock {
                LOCK_OPEN => assert!(
                    open_writables == 0 && open_accesses == 0,
                    "LocksMatchHolders: open entry {entry_id} has holders"
                ),
                LOCK_SHARED => assert!(
                    open_accesses == 0
                        && open_writables == entry.shared_count
                        && entry.shared_count > 0,
                    "LocksMatchHolders: shared lock count does not match holders on entry {entry_id}"
                ),
                LOCK_EXCLUSIVE => assert!(
                    open_writables == 0 && open_accesses == 1,
                    "LocksMatchHolders: exclusive lock does not match its holder on entry {entry_id}"
                ),
                other => panic!("TypeOK: invalid lock state {other} on entry {entry_id}"),
            }
        }
    }

    fn enqueue_request(&mut self, request: FileSystemRequest) {
        let request = match request {
            FileSystemRequest::ReleaseEnvironment {
                content_process,
                env,
            } => {
                self.enqueue_release_environment(content_process, env);
                return;
            }
            FileSystemRequest::ReleaseContentProcess { content_process } => {
                self.enqueue_release_content_process(content_process);
                return;
            }
            other => other,
        };
        let storage_key = self.request_storage_key(&request);
        if let Some((content_process, env)) = request_environment(&request) {
            self.environment_storage_keys
                .insert((content_process, env), storage_key.clone());
        }
        self.enqueue_operation(storage_key, FileSystemOperation::Request(request));
    }

    fn request_storage_key(&self, request: &FileSystemRequest) -> String {
        match request {
            FileSystemRequest::GetDirectory { storage_key, .. }
            | FileSystemRequest::GetFileHandle { storage_key, .. }
            | FileSystemRequest::GetDirectoryHandle { storage_key, .. }
            | FileSystemRequest::RemoveEntry { storage_key, .. }
            | FileSystemRequest::ResolveEntry { storage_key, .. }
            | FileSystemRequest::IsSameEntry { storage_key, .. }
            | FileSystemRequest::IterateEntry { storage_key, .. }
            | FileSystemRequest::GetFile { storage_key, .. }
            | FileSystemRequest::CreateWritable { storage_key, .. }
            | FileSystemRequest::WriteChunk { storage_key, .. }
            | FileSystemRequest::CloseWritable { storage_key, .. }
            | FileSystemRequest::CreateSyncAccessHandle { storage_key, .. }
            | FileSystemRequest::ReadBlobSync { storage_key, .. }
            | FileSystemRequest::GetStream { storage_key, .. } => storage_key.clone(),
            FileSystemRequest::AbortWritable {
                content_process,
                env,
                stream_id,
            } => self
                .writables
                .get(stream_id)
                .map(|state| state.storage_key.clone())
                .or_else(|| {
                    self.environment_storage_keys
                        .get(&(*content_process, *env))
                        .cloned()
                })
                .unwrap_or_default(),
            FileSystemRequest::SyncAccessRead {
                content_process,
                env,
                access_id,
                ..
            }
            | FileSystemRequest::SyncAccessWrite {
                content_process,
                env,
                access_id,
                ..
            }
            | FileSystemRequest::SyncAccessTruncate {
                content_process,
                env,
                access_id,
                ..
            }
            | FileSystemRequest::SyncAccessGetSize {
                content_process,
                env,
                access_id,
                ..
            }
            | FileSystemRequest::SyncAccessFlush {
                content_process,
                env,
                access_id,
                ..
            }
            | FileSystemRequest::SyncAccessClose {
                content_process,
                env,
                access_id,
                ..
            } => self
                .accesses
                .get(access_id)
                .map(|state| state.storage_key.clone())
                .or_else(|| {
                    self.environment_storage_keys
                        .get(&(*content_process, *env))
                        .cloned()
                })
                .unwrap_or_default(),
            FileSystemRequest::ReleaseEnvironment { .. }
            | FileSystemRequest::ReleaseContentProcess { .. } => String::new(),
        }
    }

    fn enqueue_release_environment(&mut self, content_process: Uuid, env: EventLoopId) {
        let mut keys = HashSet::new();
        if let Some(storage_key) = self
            .environment_storage_keys
            .get(&(content_process, env))
            .cloned()
        {
            keys.insert(storage_key);
        }
        for state in self.writables.values() {
            if state.content_process == content_process && state.env == env {
                keys.insert(state.storage_key.clone());
            }
        }
        for state in self.accesses.values() {
            if state.content_process == content_process && state.env == env {
                keys.insert(state.storage_key.clone());
            }
        }
        for state in self.iterators.values() {
            if state.content_process == content_process && state.env == env {
                keys.insert(state.storage_key.clone());
            }
        }
        if keys.is_empty() {
            self.trace_event("", "ReleaseEnvironment", vec![env.to_string()]);
            return;
        }
        for storage_key in keys {
            self.enqueue_operation(
                storage_key.clone(),
                FileSystemOperation::ReleaseEnvironmentForStorageKey {
                    content_process,
                    env,
                    storage_key,
                },
            );
        }
    }

    fn enqueue_release_content_process(&mut self, content_process: Uuid) {
        let mut keys = HashSet::new();
        for (state_process, state_env) in self.environment_storage_keys.keys() {
            if *state_process == content_process
                && let Some(storage_key) = self
                    .environment_storage_keys
                    .get(&(*state_process, *state_env))
            {
                keys.insert(storage_key.clone());
            }
        }
        for state in self.writables.values() {
            if state.content_process == content_process {
                keys.insert(state.storage_key.clone());
            }
        }
        for state in self.accesses.values() {
            if state.content_process == content_process {
                keys.insert(state.storage_key.clone());
            }
        }
        for state in self.iterators.values() {
            if state.content_process == content_process {
                keys.insert(state.storage_key.clone());
            }
        }
        if keys.is_empty() {
            self.authorized_storage_keys.remove(&content_process);
            return;
        }
        self.pending_process_releases
            .insert(content_process, keys.len());
        for storage_key in keys {
            self.enqueue_operation(
                storage_key.clone(),
                FileSystemOperation::ReleaseContentProcessForStorageKey {
                    content_process,
                    storage_key,
                },
            );
        }
    }

    fn prepare_operation(
        &mut self,
        storage_key: &str,
        operation: FileSystemOperation,
    ) -> FileSystemJobRun {
        match operation {
            FileSystemOperation::LoadStorageKey { storage_key: key } => {
                self.prepare_load_storage_key(key)
            }
            FileSystemOperation::Request(request) => self.prepare_request(storage_key, request),
            FileSystemOperation::BlobFetch(request) => {
                self.prepare_blob_fetch(storage_key, request)
            }
            FileSystemOperation::CopyRecord(request) => {
                self.prepare_copy_record(storage_key, request)
            }
            FileSystemOperation::ReleaseEnvironmentForStorageKey {
                content_process,
                env,
                storage_key: key,
            } => self.prepare_release_environment_for_key(content_process, env, key),
            FileSystemOperation::ReleaseContentProcessForStorageKey {
                content_process,
                storage_key: key,
            } => self.prepare_release_content_process_for_key(content_process, key),
        }
    }

    fn persisted_entries_for(&self, storage_key: &str) -> Vec<PersistedEntry> {
        let mut entries: Vec<PersistedEntry> = self
            .entries
            .values()
            .filter(|entry| entry.storage_key == storage_key && entry.present)
            .map(|entry| PersistedEntry {
                id: entry.id,
                parent: entry.parent,
                name: entry.name.clone(),
                kind: entry.kind,
                version: entry.version,
                last_modified_ms: entry.last_modified_ms,
            })
            .collect();
        entries.sort_by_key(|entry| entry.id);
        entries
    }

    fn serialize_persisted_table(
        &self,
        storage_key: &str,
        mut entries: Vec<PersistedEntry>,
    ) -> Option<Vec<u8>> {
        entries.sort_by_key(|entry| entry.id);
        let table = PersistedTable {
            next_entry_id: self.next_entry_id.load(Ordering::SeqCst),
            entries,
        };
        match serde_json::to_vec(&table) {
            Ok(bytes) => Some(bytes),
            Err(error) => {
                log::error!(
                    "failed to serialize file system entry table for {storage_key}: {error}"
                );
                None
            }
        }
    }

    fn reference_read_spec(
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

    fn prepare_blob_segments(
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

    fn prepare_release_environment_for_key(
        &mut self,
        content_process: Uuid,
        env: EventLoopId,
        storage_key: String,
    ) -> FileSystemJobRun {
        let swap_paths: Vec<PathBuf> = self
            .writables
            .values()
            .filter(|state| {
                state.content_process == content_process
                    && state.env == env
                    && state.storage_key == storage_key
                    && state.open
            })
            .map(|state| state.swap_path.clone())
            .collect();
        Box::new(move || {
            for path in &swap_paths {
                remove_swap_file(path);
            }
            Box::new(move |manager| {
                manager.release_environment_for_storage_key(content_process, env, &storage_key);
                manager.trace_event(&storage_key, "ReleaseEnvironment", vec![env.to_string()]);
            })
        })
    }

    fn prepare_release_content_process_for_key(
        &mut self,
        content_process: Uuid,
        storage_key: String,
    ) -> FileSystemJobRun {
        let swap_paths: Vec<PathBuf> = self
            .writables
            .values()
            .filter(|state| {
                state.content_process == content_process
                    && state.storage_key == storage_key
                    && state.open
            })
            .map(|state| state.swap_path.clone())
            .collect();
        Box::new(move || {
            for path in &swap_paths {
                remove_swap_file(path);
            }
            Box::new(move |manager| {
                manager.release_content_process_for_storage_key(content_process, &storage_key);
            })
        })
    }

    fn release_environment_for_storage_key(
        &mut self,
        content_process: Uuid,
        env: EventLoopId,
        storage_key: &str,
    ) {
        let writable_ids: Vec<u64> = self
            .writables
            .iter()
            .filter(|(_, state)| {
                state.content_process == content_process
                    && state.env == env
                    && state.storage_key == storage_key
            })
            .map(|(id, _)| *id)
            .collect();
        for id in writable_ids {
            self.drop_writable_state(id);
        }
        let access_ids: Vec<u64> = self
            .accesses
            .iter()
            .filter(|(_, state)| {
                state.open
                    && state.content_process == content_process
                    && state.env == env
                    && state.storage_key == storage_key
            })
            .map(|(id, _)| *id)
            .collect();
        for id in access_ids {
            if let Some(state) = self.accesses.remove(&id) {
                self.file_entry_lock_release(state.entry);
            }
        }
        self.iterators.retain(|_, state| {
            !(state.content_process == content_process
                && state.env == env
                && state.storage_key == storage_key)
        });
        self.environment_storage_keys
            .remove(&(content_process, env));
    }

    fn release_content_process_for_storage_key(
        &mut self,
        content_process: Uuid,
        storage_key: &str,
    ) {
        let writable_ids: Vec<u64> = self
            .writables
            .iter()
            .filter(|(_, state)| {
                state.content_process == content_process && state.storage_key == storage_key
            })
            .map(|(id, _)| *id)
            .collect();
        for id in writable_ids {
            self.drop_writable_state(id);
        }
        let access_ids: Vec<u64> = self
            .accesses
            .iter()
            .filter(|(_, state)| {
                state.open
                    && state.content_process == content_process
                    && state.storage_key == storage_key
            })
            .map(|(id, _)| *id)
            .collect();
        for id in access_ids {
            if let Some(state) = self.accesses.remove(&id) {
                self.file_entry_lock_release(state.entry);
            }
        }
        self.iterators.retain(|_, state| {
            !(state.content_process == content_process && state.storage_key == storage_key)
        });
        self.environment_storage_keys
            .retain(|(process, _), key| !(*process == content_process && key == storage_key));
        let remaining = self
            .pending_process_releases
            .get_mut(&content_process)
            .map(|count| {
                *count = count.saturating_sub(1);
                *count
            })
            .unwrap_or(0);
        if remaining == 0 {
            self.pending_process_releases.remove(&content_process);
            self.authorized_storage_keys.remove(&content_process);
        }
    }

    fn prepare_load_storage_key(&mut self, storage_key: String) -> FileSystemJobRun {
        let root = self.root.clone();
        let next_entry_id = Arc::clone(&self.next_entry_id);
        let next_entry_id_lock = Arc::clone(&self.next_entry_id_lock);
        let key = storage_key.clone();
        Box::new(move || {
            let result = load_storage_key_on_disk(&root, &key, &next_entry_id, &next_entry_id_lock);
            Box::new(move |manager| {
                manager.loading_storage_keys.remove(&storage_key);
                match result {
                    Ok(loaded) => {
                        for entry in loaded.entries {
                            manager.insert_entry_indexes(&entry);
                            manager.entries.insert(entry.id, entry);
                        }
                        manager
                            .next_entry_id
                            .fetch_max(loaded.next_entry_id, Ordering::SeqCst);
                        manager.storage_keys.insert(storage_key, loaded.root_id);
                    }
                    Err(error) => {
                        panic!(
                            "failed to initialize file system storage key {storage_key}: {}",
                            error.message
                        );
                    }
                }
            })
        })
    }

    fn prepare_blob_fetch(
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
            self.assert_storage_key(storage_key);
            self.prepare_blob_segments(content_process, storage_key, &blob)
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

    fn prepare_copy_record(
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
            self.assert_storage_key(storage_key);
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

    fn prepare_request(
        &mut self,
        storage_key: &str,
        request: FileSystemRequest,
    ) -> FileSystemJobRun {
        let key = storage_key.to_owned();
        match request {
            FileSystemRequest::GetDirectory {
                reply,
                call,
                content_process,
                env,
                storage_key,
            } => {
                self.trace_start(&key, env);
                let result = if !self.storage_key_is_authorized(content_process, &storage_key) {
                    Err(FileSystemError::new(
                        "SecurityError",
                        "the storage key is not authorized",
                    ))
                } else {
                    self.assert_storage_key(&storage_key);
                    let root = self.root_string(&storage_key);
                    self.sign_locator(Locator {
                        kind: FileSystemHandleKind::Directory,
                        root,
                        path: vec![String::new()],
                    })
                    .map(FileSystemTaskValue::Handle)
                };
                Box::new(move || {
                    settle_effect(
                        key.clone(),
                        Some(("GetDirectorySteps", vec![env.to_string()])),
                        reply,
                        call,
                        result,
                    )
                })
            }
            FileSystemRequest::GetFileHandle {
                reply,
                call,
                content_process,
                env,
                storage_key,
                locator,
                name,
                create,
            } => {
                self.trace_start(&key, env);
                let prepared = self.prepare_child_entry(
                    content_process,
                    &storage_key,
                    &locator,
                    &name,
                    create,
                    FileSystemHandleKind::File,
                );
                Box::new(move || match prepared {
                    Ok(ChildPreparation::Existing { locator }) => Box::new(move |manager| {
                        manager.trace_event(
                            &key,
                            "GetFileHandleSteps",
                            vec![env.to_string(), String::from("0")],
                        );
                        manager.settle(&reply, call, Ok(FileSystemTaskValue::Handle(locator)));
                    }),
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
                        let entry_id = entry.id;
                        let create_result = create_child_on_disk(
                            &root,
                            &entry.storage_key,
                            next_entry_id,
                            &next_entry_id_lock,
                            &files_directory,
                            disk_path.as_deref(),
                            table_bytes.as_deref(),
                        );
                        Box::new(move |manager| {
                            let created_entry = if create_result.is_ok() {
                                manager.insert_entry_indexes(&entry);
                                manager.entries.insert(entry_id, *entry);
                                manager.touch(entry_id);
                                entry_id
                            } else {
                                0
                            };
                            manager.trace_event(
                                &key,
                                "GetFileHandleSteps",
                                vec![env.to_string(), created_entry.to_string()],
                            );
                            let result =
                                create_result.map(|()| FileSystemTaskValue::Handle(locator));
                            manager.settle(&reply, call, result);
                        })
                    }
                    Err(error) => Box::new(move |manager| {
                        manager.trace_event(
                            &key,
                            "GetFileHandleSteps",
                            vec![env.to_string(), String::from("0")],
                        );
                        manager.settle(&reply, call, Err(error));
                    }),
                })
            }
            FileSystemRequest::GetDirectoryHandle {
                reply,
                call,
                content_process,
                env: _,
                storage_key,
                locator,
                name,
                create,
            } => {
                let prepared = self.prepare_child_entry(
                    content_process,
                    &storage_key,
                    &locator,
                    &name,
                    create,
                    FileSystemHandleKind::Directory,
                );
                Box::new(move || match prepared {
                    Ok(ChildPreparation::Existing { locator }) => settle_effect(
                        key,
                        None,
                        reply,
                        call,
                        Ok(FileSystemTaskValue::Handle(locator)),
                    ),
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
                        let entry_id = entry.id;
                        let create_result = create_child_on_disk(
                            &root,
                            &entry.storage_key,
                            next_entry_id,
                            &next_entry_id_lock,
                            &files_directory,
                            disk_path.as_deref(),
                            table_bytes.as_deref(),
                        );
                        Box::new(move |manager| {
                            let result = if create_result.is_ok() {
                                manager.insert_entry_indexes(&entry);
                                manager.entries.insert(entry_id, *entry);
                                manager.touch(entry_id);
                                Ok(FileSystemTaskValue::Handle(locator))
                            } else {
                                Err(create_result.err().unwrap_or_else(|| {
                                    FileSystemError::new(
                                        "UnknownError",
                                        "the entry could not be created",
                                    )
                                }))
                            };
                            manager.settle(&reply, call, result);
                        })
                    }
                    Err(error) => settle_effect(key, None, reply, call, Err(error)),
                })
            }
            FileSystemRequest::RemoveEntry {
                reply,
                call,
                content_process,
                env,
                storage_key,
                locator,
                name,
                recursive,
            } => {
                self.trace_start(&key, env);
                let prepared = self.prepare_remove_entry(
                    content_process,
                    &storage_key,
                    &locator,
                    &name,
                    recursive,
                );
                Box::new(move || match prepared {
                    Ok((entries, paths, root, storage_key, table_bytes)) => {
                        let remove_result = remove_entry_files(&paths).and_then(|()| {
                            match table_bytes.as_deref() {
                                Some(bytes) => {
                                    write_storage_table(&root, &storage_key, bytes);
                                    Ok(())
                                }
                                None => Err(FileSystemError::new(
                                    "UnknownError",
                                    "the entry table could not be serialized",
                                )),
                            }
                        });
                        Box::new(move |manager| {
                            let result = if remove_result.is_ok() {
                                for entry in &entries {
                                    manager.remove_entry_indexes(entry);
                                    if let Some(entry_mut) = manager.entries.get_mut(&entry.id) {
                                        entry_mut.present = false;
                                    }
                                    manager.touch(entry.id);
                                }
                                Ok(FileSystemTaskValue::Undefined)
                            } else {
                                Err(remove_result.err().unwrap_or_else(|| {
                                    FileSystemError::new(
                                        "UnknownError",
                                        "the entry could not be removed",
                                    )
                                }))
                            };
                            manager.trace_event(&key, "RemoveEntrySteps", vec![env.to_string()]);
                            manager.settle(&reply, call, result);
                        })
                    }
                    Err(error) => settle_effect(
                        key,
                        Some(("RemoveEntrySteps", vec![env.to_string()])),
                        reply,
                        call,
                        Err(error),
                    ),
                })
            }
            FileSystemRequest::ResolveEntry {
                reply,
                call,
                content_process,
                env: _,
                storage_key,
                root,
                child,
            } => {
                let result = self
                    .resolve_entry(content_process, &storage_key, &root, &child)
                    .map(FileSystemTaskValue::Resolve);
                Box::new(move || settle_effect(key, None, reply, call, result))
            }
            FileSystemRequest::IsSameEntry {
                reply,
                call,
                content_process,
                env: _,
                storage_key,
                first,
                second,
            } => {
                let result = self
                    .same_entry(content_process, &storage_key, &first, &second)
                    .map(FileSystemTaskValue::Boolean);
                Box::new(move || settle_effect(key, None, reply, call, result))
            }
            FileSystemRequest::IterateEntry {
                reply,
                call,
                content_process,
                env,
                storage_key,
                locator,
                iterator_id,
            } => Box::new(move || {
                Box::new(move |manager| {
                    let result = manager.iterate_entry(
                        content_process,
                        env,
                        &storage_key,
                        &locator,
                        iterator_id,
                    );
                    manager.settle(&reply, call, result);
                })
            }),
            FileSystemRequest::GetFile {
                reply,
                call,
                content_process,
                env,
                storage_key,
                locator,
            } => {
                self.trace_start(&key, env);
                let prepared = (|| -> Result<(Entry, PathBuf), FileSystemError> {
                    let entry_id =
                        self.read_locator_checked(content_process, &storage_key, &locator)?;
                    let entry = self.entries.get(&entry_id).cloned().ok_or_else(|| {
                        FileSystemError::new("NotFoundError", "the file does not exist")
                    })?;
                    if entry.kind != FileSystemHandleKind::File {
                        return Err(FileSystemError::new("TypeMismatchError", "not a file"));
                    }
                    let disk = self.entry_data_path(&entry);
                    Ok((entry, disk))
                })();
                Box::new(move || {
                    let result = prepared.and_then(|(entry, disk)| {
                        let metadata = fs::metadata(&disk).map_err(|error| {
                            FileSystemError::new("NotFoundError", &error.to_string())
                        })?;
                        Ok((entry, metadata.len()))
                    });
                    Box::new(move |manager| {
                        let result = result.map(|(entry, size)| {
                            let reference = manager.sign_reference(&entry, entry.version);
                            let type_ = mime_guess::from_path(&entry.name)
                                .first_or_octet_stream()
                                .essence_str()
                                .to_owned();
                            FileSystemTaskValue::File {
                                reference,
                                name: entry.name,
                                last_modified: entry.last_modified_ms,
                                size,
                                type_,
                            }
                        });
                        manager.trace_event(&key, "GetFileSteps", vec![env.to_string()]);
                        manager.settle(&reply, call, result);
                    })
                })
            }
            FileSystemRequest::CreateWritable {
                reply,
                call,
                content_process,
                env,
                storage_key,
                locator,
                keep_existing_data,
            } => {
                self.trace_start(&key, env);
                let prepared = self.prepare_create_writable(
                    content_process,
                    &storage_key,
                    &locator,
                    keep_existing_data,
                );
                Box::new(move || match prepared {
                    Ok((entry_id, entry_path, swap_directory, swap_path, storage_key_inner)) => {
                        let create_result = (|| -> Result<(), FileSystemError> {
                            fs::create_dir_all(&swap_directory).map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?;
                            if keep_existing_data {
                                fs::copy(&entry_path, &swap_path)
                                    .map(|_| ())
                                    .map_err(|error| {
                                        FileSystemError::new("UnknownError", &error.to_string())
                                    })
                            } else {
                                fs::write(&swap_path, b"").map_err(|error| {
                                    FileSystemError::new("UnknownError", &error.to_string())
                                })
                            }
                        })();
                        if create_result.is_err() {
                            remove_swap_file(&swap_path);
                        }
                        Box::new(move |manager| {
                            let result = if create_result.is_ok() {
                                assert!(
                                    manager.file_entry_lock_take(entry_id, false),
                                    "LocksMatchHolders: createWritable could not take its shared lock"
                                );
                                let stream_id = manager.next_stream_id;
                                manager.next_stream_id += 1;
                                manager.writables.insert(
                                    stream_id,
                                    WritableState {
                                        entry: entry_id,
                                        env,
                                        content_process,
                                        storage_key: storage_key_inner,
                                        swap_path,
                                        seek_offset: 0,
                                        open: true,
                                    },
                                );
                                Ok(FileSystemTaskValue::WritableStream { stream_id })
                            } else {
                                Err(create_result.as_ref().err().cloned().unwrap_or_else(|| {
                                    FileSystemError::new(
                                        "UnknownError",
                                        "the writable stream could not be created",
                                    )
                                }))
                            };
                            let stream_id = match &result {
                                Ok(FileSystemTaskValue::WritableStream { stream_id }) => *stream_id,
                                _ => 0,
                            };
                            manager.trace_event(
                                &key,
                                "CreateWritableSteps",
                                vec![env.to_string(), stream_id.to_string()],
                            );
                            manager.settle(&reply, call, result);
                        })
                    }
                    Err(error) => {
                        let error = error.clone();
                        Box::new(move |manager| {
                            manager.trace_event(
                                &key,
                                "CreateWritableSteps",
                                vec![env.to_string(), String::from("0")],
                            );
                            manager.settle(&reply, call, Err(error));
                        })
                    }
                })
            }
            FileSystemRequest::WriteChunk {
                reply,
                call,
                content_process,
                env,
                storage_key,
                stream_id,
                chunk,
            } => {
                self.trace_start(&key, env);
                self.prepare_write_chunk(
                    key,
                    content_process,
                    env,
                    storage_key,
                    stream_id,
                    chunk,
                    reply,
                    call,
                )
            }
            FileSystemRequest::CloseWritable {
                reply,
                call,
                content_process,
                env,
                storage_key,
                stream_id,
            } => {
                self.trace_start(&key, env);
                let prepared = (|| -> Result<CloseWritablePreparation, FileSystemError> {
                    let state =
                        self.writable_owned(content_process, env, &storage_key, stream_id)?;
                    let entry = self.entries.get(&state.entry).cloned().ok_or_else(|| {
                        FileSystemError::new("NotReadableError", "the file is gone")
                    })?;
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
                    let mut persisted = self.persisted_entries_for(&storage_key);
                    if let Some(persisted_entry) =
                        persisted.iter_mut().find(|item| item.id == entry.id)
                    {
                        persisted_entry.version = new_version;
                        persisted_entry.last_modified_ms = new_last_modified;
                    }
                    let table_bytes = self.serialize_persisted_table(&storage_key, persisted);
                    Ok((
                        state,
                        disk_path,
                        new_version,
                        new_last_modified,
                        table_bytes,
                        self.root.clone(),
                    ))
                })();
                Box::new(move || match prepared {
                    Ok((state, disk_path, new_version, new_last_modified, table_bytes, root)) => {
                        let swap_path = state.swap_path.clone();
                        let storage_key_inner = state.storage_key.clone();
                        let close_result = (|| -> Result<(), FileSystemError> {
                            let swap = fs::OpenOptions::new()
                                .read(true)
                                .write(true)
                                .open(&swap_path)
                                .map_err(|error| {
                                    FileSystemError::new("UnknownError", &error.to_string())
                                })?;
                            swap.sync_all().map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?;
                            fs::rename(&swap_path, &disk_path).map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?;
                            if let Some(bytes) = table_bytes.as_deref() {
                                write_storage_table(&root, &storage_key_inner, bytes);
                            }
                            Ok(())
                        })();
                        if close_result.is_err() {
                            remove_swap_file(&swap_path);
                        }
                        Box::new(move |manager| {
                            if close_result.is_ok()
                                && let Some(entry) = manager.entries.get_mut(&state.entry)
                            {
                                entry.version = new_version;
                                entry.last_modified_ms = new_last_modified;
                                manager.touch(state.entry);
                            }
                            manager.drop_writable_state(stream_id);
                            manager.trace_event(
                                &key,
                                "CloseAlgorithmSteps",
                                vec![env.to_string(), close_result.is_err().to_string()],
                            );
                            manager.settle(
                                &reply,
                                call,
                                close_result.map(|()| FileSystemTaskValue::Undefined),
                            );
                        })
                    }
                    Err(error) => Box::new(move |manager| {
                        manager.trace_event(
                            &key,
                            "CloseAlgorithmSteps",
                            vec![env.to_string(), String::from("true")],
                        );
                        manager.settle(&reply, call, Err(error));
                    }),
                })
            }
            FileSystemRequest::AbortWritable {
                content_process,
                env,
                stream_id,
            } => {
                self.trace_start(&key, env);
                let swap_path = self
                    .writables
                    .get(&stream_id)
                    .filter(|state| {
                        state.open && state.content_process == content_process && state.env == env
                    })
                    .map(|state| state.swap_path.clone());
                Box::new(move || {
                    if let Some(path) = &swap_path {
                        remove_swap_file(path);
                    }
                    Box::new(move |manager| {
                        if swap_path.is_some() {
                            manager.drop_writable_state(stream_id);
                        }
                        manager.trace_event(&key, "AbortAlgorithmSteps", vec![env.to_string()]);
                    })
                })
            }
            FileSystemRequest::CreateSyncAccessHandle {
                reply,
                call,
                content_process,
                env,
                storage_key,
                locator,
            } => {
                self.trace_start(&key, env);
                Box::new(move || {
                    Box::new(move |manager| {
                        let result = manager.create_sync_access_handle(
                            content_process,
                            env,
                            &storage_key,
                            &locator,
                        );
                        let access_id = result.as_ref().copied().unwrap_or(0);
                        manager.trace_event(
                            &key,
                            "CreateSyncAccessHandleSteps",
                            vec![env.to_string(), access_id.to_string()],
                        );
                        manager.settle(
                            &reply,
                            call,
                            result.map(|access_id| FileSystemTaskValue::SyncAccessHandle {
                                access_id,
                            }),
                        );
                    })
                })
            }
            FileSystemRequest::SyncAccessRead {
                reply,
                content_process,
                env,
                access_id,
                size,
                at,
            } => {
                self.trace_start(&key, env);
                let prepared = self.prepare_sync_read(content_process, env, access_id, size, at);
                Box::new(move || {
                    let result = prepared.and_then(|(path, cursor, size, at)| {
                        read_access_file(&path, cursor, size, at)
                    });
                    Box::new(move |manager| {
                        manager.trace_event(&key, "ReadSteps", vec![env.to_string()]);
                        match result {
                            Ok((bytes, next_cursor)) => {
                                if let Some(state) = manager.accesses.get_mut(&access_id) {
                                    state.cursor = next_cursor;
                                }
                                let _ = reply.send(FileSystemSyncReply::Read(Ok(
                                    SharedBytes::from_vec(bytes),
                                )));
                            }
                            Err(error) => {
                                let _ = reply.send(FileSystemSyncReply::Read(Err(error)));
                            }
                        }
                    })
                })
            }
            FileSystemRequest::SyncAccessWrite {
                reply,
                content_process,
                env,
                access_id,
                data,
                at,
            } => {
                self.trace_start(&key, env);
                let data = data.into_vec();
                let prepared =
                    self.prepare_sync_write(content_process, env, access_id, &data, at, &key);
                let data_len = data.len();
                Box::new(move || {
                    let result = prepared.and_then(
                        |(
                            path,
                            disk,
                            write_position,
                            cursor,
                            table_bytes,
                            new_version,
                            new_last_modified,
                        )| {
                            let mut file = fs::OpenOptions::new()
                                .read(true)
                                .write(true)
                                .create(true)
                                .truncate(false)
                                .open(&path)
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
                            file.write_all(&data).map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?;
                            file.set_len(old_size.max(write_position + data_len as u64))
                                .map_err(|error| {
                                    FileSystemError::new("UnknownError", &error.to_string())
                                })?;
                            if let Some(bytes) = table_bytes.as_deref() {
                                write_storage_table(&disk.0, &disk.1, bytes);
                            }
                            Ok((cursor, new_version, new_last_modified))
                        },
                    );
                    Box::new(move |manager| {
                        manager.trace_event(&key, "WriteSteps", vec![env.to_string()]);
                        match result {
                            Ok((cursor, new_version, new_last_modified)) => {
                                let end = at.unwrap_or(cursor).saturating_add(data_len as u64);
                                if let Some(state) = manager.accesses.get_mut(&access_id) {
                                    state.cursor = end;
                                    let entry_id = state.entry;
                                    if let Some(entry) = manager.entries.get_mut(&entry_id) {
                                        entry.version = new_version;
                                        entry.last_modified_ms = new_last_modified;
                                        manager.touch(entry_id);
                                    }
                                }
                                let _ =
                                    reply.send(FileSystemSyncReply::Written(Ok(data_len as u64)));
                            }
                            Err(error) => {
                                let _ = reply.send(FileSystemSyncReply::Written(Err(error)));
                            }
                        }
                    })
                })
            }
            FileSystemRequest::SyncAccessTruncate {
                reply,
                content_process,
                env,
                access_id,
                new_size,
            } => {
                let prepared =
                    self.prepare_sync_truncate(content_process, env, access_id, new_size, &key);
                Box::new(move || {
                    let result = prepared.and_then(
                        |(path, disk, table_bytes, new_version, new_last_modified)| {
                            let file = fs::OpenOptions::new()
                                .read(true)
                                .write(true)
                                .create(true)
                                .truncate(false)
                                .open(&path)
                                .map_err(|error| {
                                    FileSystemError::new("UnknownError", &error.to_string())
                                })?;
                            file.set_len(new_size).map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?;
                            if let Some(bytes) = table_bytes.as_deref() {
                                write_storage_table(&disk.0, &disk.1, bytes);
                            }
                            Ok((new_version, new_last_modified))
                        },
                    );
                    Box::new(move |manager| match result {
                        Ok((new_version, new_last_modified)) => {
                            if let Some(state) = manager.accesses.get_mut(&access_id) {
                                if state.cursor > new_size {
                                    state.cursor = new_size;
                                }
                                let entry_id = state.entry;
                                if let Some(entry) = manager.entries.get_mut(&entry_id) {
                                    entry.version = new_version;
                                    entry.last_modified_ms = new_last_modified;
                                    manager.touch(entry_id);
                                }
                            }
                            let _ = reply.send(FileSystemSyncReply::Truncated(Ok(())));
                        }
                        Err(error) => {
                            let _ = reply.send(FileSystemSyncReply::Truncated(Err(error)));
                        }
                    })
                })
            }
            FileSystemRequest::SyncAccessGetSize {
                reply,
                content_process,
                env,
                access_id,
            } => {
                let prepared = self.prepare_access_entry_path(content_process, env, access_id);
                Box::new(move || {
                    let result = prepared.and_then(|path| {
                        fs::metadata(&path)
                            .map(|metadata| metadata.len())
                            .map_err(|error| {
                                FileSystemError::new("NotReadableError", &error.to_string())
                            })
                    });
                    Box::new(move |_manager| {
                        let _ = reply.send(FileSystemSyncReply::Size(result));
                    })
                })
            }
            FileSystemRequest::SyncAccessFlush {
                reply,
                content_process,
                env,
                access_id,
            } => {
                let prepared = self.prepare_access_entry_path(content_process, env, access_id);
                Box::new(move || {
                    let result = prepared.and_then(|path| {
                        let file = fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(&path)
                            .map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?;
                        file.sync_all().map_err(|error| {
                            FileSystemError::new("UnknownError", &error.to_string())
                        })
                    });
                    Box::new(move |_manager| {
                        let _ = reply.send(FileSystemSyncReply::Flushed(result));
                    })
                })
            }
            FileSystemRequest::SyncAccessClose {
                reply,
                content_process,
                env,
                access_id,
            } => {
                self.trace_start(&key, env);
                Box::new(move || {
                    Box::new(move |manager| {
                        let result = manager.sync_close(content_process, env, access_id);
                        manager.trace_event(&key, "CloseSteps", vec![env.to_string()]);
                        let _ = reply.send(FileSystemSyncReply::Closed(result));
                    })
                })
            }
            FileSystemRequest::ReadBlobSync {
                reply,
                content_process,
                storage_key,
                blob,
            } => {
                let prepared = if !self.storage_key_is_authorized(content_process, &storage_key) {
                    Err(FileSystemError::new(
                        "SecurityError",
                        "the storage key is not authorized",
                    ))
                } else {
                    self.assert_storage_key(&storage_key);
                    self.prepare_blob_segments(content_process, &storage_key, &blob)
                };
                Box::new(move || {
                    let result = prepared
                        .and_then(read_blob_segments)
                        .map(SharedBytes::from_vec);
                    Box::new(move |_manager| {
                        if let Err(error) = reply.send(result) {
                            log::error!("failed to send file system blob sync reply: {error}");
                        }
                    })
                })
            }
            FileSystemRequest::GetStream {
                reply,
                content_process,
                env,
                storage_key,
                stream_id,
                blob,
            } => {
                self.trace_start(&key, env);
                let prepared = (|| -> Result<Vec<BlobReadSegment>, FileSystemError> {
                    if !self.storage_key_is_authorized(content_process, &storage_key) {
                        return Err(FileSystemError::new(
                            "SecurityError",
                            "the storage key is not authorized",
                        ));
                    }
                    self.assert_storage_key(&storage_key);
                    let mut locked_entries = HashSet::new();
                    let mut segments = Vec::new();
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
                                let entry =
                                    self.entries.get(&snapshot_state.entry).ok_or_else(|| {
                                        FileSystemError::new(
                                            "NotReadableError",
                                            "the file was removed",
                                        )
                                    })?;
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
                                if entry.present
                                    && entry.kind == FileSystemHandleKind::File
                                    && locked_entries.insert(snapshot_state.entry)
                                    && !matches!(entry.lock, LOCK_OPEN | LOCK_SHARED)
                                {
                                    return Err(FileSystemError::new(
                                        "NotReadableError",
                                        "the file is locked",
                                    ));
                                }
                                let spec = self.reference_read_spec(
                                    content_process,
                                    &storage_key,
                                    snapshot_state,
                                    *offset,
                                    *length,
                                )?;
                                segments.push(BlobReadSegment::File(spec));
                            }
                        }
                    }
                    Ok(segments)
                })();
                Box::new(move || {
                    let result = prepared
                        .and_then(read_blob_segments)
                        .map(SharedBytes::from_vec);
                    Box::new(move |manager| {
                        manager.trace_event(&key, "GetStreamSteps", vec![env.to_string()]);
                        match result {
                            Ok(bytes) => {
                                manager.trace_event(
                                    &key,
                                    "ReadChunk",
                                    vec![env.to_string(), stream_id.to_string()],
                                );
                                manager.trace_event(
                                    &key,
                                    "ReadChunk",
                                    vec![env.to_string(), stream_id.to_string()],
                                );
                                manager.send_task(
                                    &reply,
                                    FileSystemTask::StreamChunk {
                                        stream_id,
                                        result: Ok(bytes),
                                    },
                                );
                            }
                            Err(error) => {
                                manager.trace_event(
                                    &key,
                                    "ReadChunk",
                                    vec![env.to_string(), stream_id.to_string()],
                                );
                                manager.send_task(
                                    &reply,
                                    FileSystemTask::StreamChunk {
                                        stream_id,
                                        result: Err(error),
                                    },
                                );
                            }
                        }
                    })
                })
            }
            FileSystemRequest::ReleaseEnvironment { .. }
            | FileSystemRequest::ReleaseContentProcess { .. } => {
                unreachable!("release requests are routed to release markers")
            }
        }
    }

    fn prepare_sync_read(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        access_id: u64,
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

    fn prepare_sync_write(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        access_id: u64,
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
        let mut persisted = self.persisted_entries_for(&state.storage_key);
        if let Some(persisted_entry) = persisted.iter_mut().find(|item| item.id == entry.id) {
            persisted_entry.version = new_version;
            persisted_entry.last_modified_ms = new_last_modified;
        }
        let table_bytes = self.serialize_persisted_table(&state.storage_key, persisted);
        Ok((
            path,
            (self.root.clone(), state.storage_key),
            write_position,
            state.cursor,
            table_bytes,
            new_version,
            new_last_modified,
        ))
    }

    fn prepare_sync_truncate(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        access_id: u64,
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
        let mut persisted = self.persisted_entries_for(&state.storage_key);
        if let Some(persisted_entry) = persisted.iter_mut().find(|item| item.id == entry.id) {
            persisted_entry.version = new_version;
            persisted_entry.last_modified_ms = new_last_modified;
        }
        let table_bytes = self.serialize_persisted_table(&state.storage_key, persisted);
        Ok((
            path,
            (self.root.clone(), state.storage_key),
            table_bytes,
            new_version,
            new_last_modified,
        ))
    }

    fn prepare_access_entry_path(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        access_id: u64,
    ) -> Result<PathBuf, FileSystemError> {
        let state = self.access_owned(content_process, env, access_id)?;
        let entry = self
            .entries
            .get(&state.entry)
            .ok_or_else(|| FileSystemError::new("NotReadableError", "the file is gone"))?;
        Ok(self.entry_data_path(entry))
    }

    fn prepare_child_entry(
        &mut self,
        content_process: Uuid,
        storage_key: &str,
        locator: &SignedLocator,
        name: &str,
        create: bool,
        kind: FileSystemHandleKind,
    ) -> Result<ChildPreparation, FileSystemError> {
        if !valid_file_name(name) {
            return Err(FileSystemError::new(
                "TypeError",
                "the name is not a valid file name",
            ));
        }
        let parent = self.read_locator_checked(content_process, storage_key, locator)?;
        let parent_entry =
            self.entries.get(&parent).cloned().ok_or_else(|| {
                FileSystemError::new("NotFoundError", "the directory does not exist")
            })?;
        if parent_entry.kind != FileSystemHandleKind::Directory {
            return Err(FileSystemError::new("TypeMismatchError", "not a directory"));
        }
        if let Some(child) = self.child_named(parent, name)
            && let Some(child_entry) = self.entries.get(&child).cloned()
        {
            if child_entry.kind != kind {
                return Err(FileSystemError::new(
                    "TypeMismatchError",
                    "the entry has a different type",
                ));
            }
            let mut path = parent_entry.path.clone();
            path.push(name.to_owned());
            let locator = self.sign_locator(Locator {
                kind,
                root: self.root_string(storage_key),
                path,
            })?;
            return Ok(ChildPreparation::Existing { locator });
        }
        if !create {
            return Err(FileSystemError::new(
                "NotFoundError",
                "the entry does not exist",
            ));
        }
        let mut path = parent_entry.path.clone();
        path.push(name.to_owned());
        let id = self.next_entry_id.fetch_add(1, Ordering::SeqCst);
        let entry = Entry {
            id,
            storage_key: storage_key.to_owned(),
            kind,
            name: name.to_owned(),
            path: path.clone(),
            parent: Some(parent),
            present: true,
            version: if kind == FileSystemHandleKind::File {
                1
            } else {
                0
            },
            last_modified_ms: now_ms(),
            lock: LOCK_OPEN,
            shared_count: 0,
        };
        let files_directory = self.storage_files_directory(storage_key);
        let disk_path = if kind == FileSystemHandleKind::File {
            Some(files_directory.join(id.to_string()))
        } else {
            None
        };
        let mut persisted = self.persisted_entries_for(storage_key);
        persisted.push(PersistedEntry {
            id: entry.id,
            parent: entry.parent,
            name: entry.name.clone(),
            kind: entry.kind,
            version: entry.version,
            last_modified_ms: entry.last_modified_ms,
        });
        let table_bytes = self.serialize_persisted_table(storage_key, persisted);
        let locator = self.sign_locator(Locator {
            kind,
            root: self.root_string(storage_key),
            path,
        })?;
        Ok(ChildPreparation::Create {
            locator,
            entry: Box::new(entry),
            root: self.root.clone(),
            files_directory,
            disk_path,
            table_bytes,
            next_entry_id: self.next_entry_id.load(Ordering::SeqCst),
            next_entry_id_lock: Arc::clone(&self.next_entry_id_lock),
        })
    }

    fn prepare_remove_entry(
        &mut self,
        content_process: Uuid,
        storage_key: &str,
        locator: &SignedLocator,
        name: &str,
        recursive: bool,
    ) -> Result<RemoveEntryPreparation, FileSystemError> {
        if !valid_file_name(name) {
            return Err(FileSystemError::new(
                "TypeError",
                "the name is not a valid file name",
            ));
        }
        let parent = self.read_locator_checked(content_process, storage_key, locator)?;
        let parent_entry =
            self.entries.get(&parent).cloned().ok_or_else(|| {
                FileSystemError::new("NotFoundError", "the directory does not exist")
            })?;
        if parent_entry.kind != FileSystemHandleKind::Directory {
            return Err(FileSystemError::new("TypeMismatchError", "not a directory"));
        }
        let Some(child) = self.child_named(parent, name) else {
            return Err(FileSystemError::new(
                "NotFoundError",
                "the entry does not exist",
            ));
        };
        let child_entry = self
            .entries
            .get(&child)
            .cloned()
            .ok_or_else(|| FileSystemError::new("NotFoundError", "the entry does not exist"))?;
        if self.descendant_locked(child) {
            return Err(FileSystemError::new(
                "NoModificationAllowedError",
                "the entry is locked",
            ));
        }
        if child_entry.kind == FileSystemHandleKind::Directory
            && !self.children_of(child).is_empty()
            && !recursive
        {
            return Err(FileSystemError::new(
                "InvalidModificationError",
                "the directory is not empty",
            ));
        }
        let mut entries = Vec::new();
        let mut paths = Vec::new();
        let mut ids = HashSet::new();
        fn collect(
            manager: &FileSystemManager,
            entry_id: u64,
            entries: &mut Vec<Entry>,
            paths: &mut Vec<PathBuf>,
            ids: &mut HashSet<u64>,
        ) {
            let Some(entry) = manager.entries.get(&entry_id).cloned() else {
                return;
            };
            if !entry.present {
                return;
            }
            if entry.kind == FileSystemHandleKind::Directory {
                for child in manager.children_of(entry_id) {
                    collect(manager, child, entries, paths, ids);
                }
            } else {
                paths.push(manager.entry_data_path(&entry));
            }
            ids.insert(entry.id);
            entries.push(entry);
        }
        collect(self, child, &mut entries, &mut paths, &mut ids);
        let persisted: Vec<PersistedEntry> = self
            .persisted_entries_for(storage_key)
            .into_iter()
            .filter(|entry| !ids.contains(&entry.id))
            .collect();
        let table_bytes = self.serialize_persisted_table(storage_key, persisted);
        Ok((
            entries,
            paths,
            self.root.clone(),
            storage_key.to_owned(),
            table_bytes,
        ))
    }

    fn prepare_create_writable(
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
    fn prepare_write_chunk(
        &mut self,
        key: String,
        content_process: Uuid,
        env: EventLoopId,
        storage_key: String,
        stream_id: u64,
        chunk: FileSystemWriteChunk,
        reply: FileSystemReplyTarget,
        call: u64,
    ) -> FileSystemJobRun {
        let state = match self.writable_owned(content_process, env, &storage_key, stream_id) {
            Ok(state) => state,
            Err(error) => {
                let swap_cleanup = self
                    .writables
                    .get(&stream_id)
                    .filter(|state| state.open)
                    .map(|state| state.swap_path.clone());
                return write_chunk_error_job(
                    key,
                    env,
                    stream_id,
                    reply,
                    call,
                    error,
                    swap_cleanup,
                );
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

    /// <https://fs.spec.whatwg.org/#locating-an-entry>
    fn read_locator_checked(
        &mut self,
        content_process: Uuid,
        storage_key: &str,
        signed: &SignedLocator,
    ) -> Result<u64, FileSystemError> {
        if !self.storage_key_is_authorized(content_process, storage_key) {
            return Err(FileSystemError::new(
                "SecurityError",
                "the storage key is not authorized",
            ));
        }
        if !self.verify_locator(signed) {
            return Err(FileSystemError::new(
                "SecurityError",
                "the locator signature is not valid",
            ));
        }
        self.assert_storage_key(storage_key);
        if signed.locator.root != self.root_string(storage_key) {
            return Err(FileSystemError::new(
                "SecurityError",
                "the locator belongs to another storage key",
            ));
        }
        self.locate_path(storage_key, &signed.locator.path)
            .ok_or_else(|| FileSystemError::new("NotFoundError", "the entry does not exist"))
    }

    /// Checks a locator's signature and storage key before the algorithm that
    /// uses it runs (<https://fs.spec.whatwg.org/#file-system-locator>).
    fn verify_locator_checked(
        &mut self,
        content_process: Uuid,
        storage_key: &str,
        signed: &SignedLocator,
    ) -> Result<(), FileSystemError> {
        if !self.storage_key_is_authorized(content_process, storage_key) {
            return Err(FileSystemError::new(
                "SecurityError",
                "the storage key is not authorized",
            ));
        }
        if !self.verify_locator(signed) {
            return Err(FileSystemError::new(
                "SecurityError",
                "the locator signature is not valid",
            ));
        }
        if signed.locator.root != self.root_string(storage_key) {
            return Err(FileSystemError::new(
                "SecurityError",
                "the locator belongs to another storage key",
            ));
        }
        Ok(())
    }

    /// <https://fs.spec.whatwg.org/#locator-resolve>
    fn resolve_entry(
        &mut self,
        content_process: Uuid,
        storage_key: &str,
        root: &SignedLocator,
        child: &SignedLocator,
    ) -> Result<Option<Vec<String>>, FileSystemError> {
        // Step 2: Enqueue the following steps to the file system queue:
        // Note: Step 1 creates the promise and step 3 returns it in content
        // (content/src/filesystem/handle.rs::resolve); the queued steps run here.
        // Note: Locator signature checks return SecurityError before step 2.1;
        // the standard assumes handles carry valid locators.
        self.verify_locator_checked(content_process, storage_key, root)?;
        if !self.verify_locator(child) {
            return Err(FileSystemError::new(
                "SecurityError",
                "the locator signature is not valid",
            ));
        }
        // Step 2.1: If child’s locator’s root is not root’s locator’s root, resolve result with null, and abort these steps.
        if child.locator.root != root.locator.root {
            return Ok(None);
        }
        // Step 2.2: Let childPath be child’s locator’s path.
        let child_path = &child.locator.path;
        // Step 2.3: Let rootPath be root’s locator’s path.
        let root_path = &root.locator.path;
        // Step 2.4: If childPath is the same path as rootPath, resolve result with « », and abort these steps.
        if child_path == root_path {
            return Ok(Some(Vec::new()));
        }
        // Step 2.5: If rootPath’s size is greater than childPath’s size, resolve result with null, and abort these steps.
        if root_path.len() > child_path.len() {
            return Ok(None);
        }
        // Step 2.6: For each index of rootPath’s indices:
        // Step 2.6.1: If rootPath.[[index]] is not childPath.[[index]], then resolve result with null, and abort these steps.
        if root_path
            .iter()
            .zip(child_path.iter())
            .any(|(left, right)| left != right)
        {
            return Ok(None);
        }
        // Step 2.7: Let relativePath be « ».
        // Step 2.8: For each index of the range from rootPath’s size to rootPath’s size, exclusive, append childPath.[[index]] to relativePath.
        // Note: The upper bound of the spec's range is childPath's size, which
        // the remaining child path segments are.
        let relative_path = child_path[root_path.len()..].to_vec();
        // Step 2.9: Resolve result with relativePath.
        Ok(Some(relative_path))
    }

    /// <https://fs.spec.whatwg.org/#dom-filesystemhandle-issameentry>
    fn same_entry(
        &mut self,
        content_process: Uuid,
        storage_key: &str,
        first: &SignedLocator,
        second: &SignedLocator,
    ) -> Result<bool, FileSystemError> {
        // Note: Steps 1-2 run in the content process; this runs the queued
        // steps 3.1 and 3.2.
        self.verify_locator_checked(content_process, storage_key, first)?;
        if !self.verify_locator(second) {
            return Err(FileSystemError::new(
                "SecurityError",
                "the locator signature is not valid",
            ));
        }
        // Step 3.1: If this’s locator is
        // the same locator as other’s locator,
        // resolve p with true.
        if first.locator == second.locator {
            return Ok(true);
        }
        // Step 3.2: Otherwise resolve p with false.
        Ok(false)
    }

    /// <https://fs.spec.whatwg.org/#ref-for-dfn-get-the-next-iteration-result>
    fn iterate_entry(
        &mut self,
        content_process: Uuid,
        env: EventLoopId,
        storage_key: &str,
        locator: &SignedLocator,
        iterator_id: u64,
    ) -> Result<FileSystemTaskValue, FileSystemError> {
        // Note: Steps 1-2 run in the content process; this runs the queued
        // steps 2.1, 2.2, and the storage-task steps 2.3.2-2.3.8.
        // Step 2.1: Let directory be the result of locating an entry
        // given handle’s locator.
        // Step 2.2: Let accessResult be the result of running directory’s query access given "read".
        // Note: A bucket file system grants query access.
        // Step 2.3: Queue a storage task with handle’s relevant global object to run these steps:
        // Step 2.3.1: If accessResult’s permission state is not "granted", reject promise with a DOMException of accessResult’s error name and abort these steps.:
        // Step 2.3.2: If directory is null, reject result with a "NotFoundError" DOMException and abort these steps.
        let key = (content_process, env, iterator_id);
        if !self.iterators.contains_key(&key) {
            let directory = self.read_locator_checked(content_process, storage_key, locator)?;
            let directory_entry = self.entries.get(&directory).cloned().ok_or_else(|| {
                FileSystemError::new("NotFoundError", "the directory does not exist")
            })?;
            // Step 2.3.2.1: Assert: directory is a directory entry.
            if directory_entry.kind != FileSystemHandleKind::Directory {
                return Err(FileSystemError::new("TypeMismatchError", "not a directory"));
            }
            let mut remaining = self.children_of(directory);
            remaining.reverse();
            self.iterators.insert(
                key,
                IteratorState {
                    content_process,
                    env,
                    storage_key: storage_key.to_owned(),
                    directory,
                    remaining,
                },
            );
        }
        let state = match self.iterators.get(&key) {
            Some(state)
                if state.content_process == content_process
                    && state.env == env
                    && state.storage_key == storage_key =>
            {
                state.clone()
            }
            _ => {
                return Err(FileSystemError::new(
                    "NotFoundError",
                    "the directory does not exist",
                ));
            }
        };
        let directory_entry =
            self.entries.get(&state.directory).cloned().ok_or_else(|| {
                FileSystemError::new("NotFoundError", "the directory does not exist")
            })?;
        if !directory_entry.present || directory_entry.kind != FileSystemHandleKind::Directory {
            self.iterators.remove(&key);
            return Err(FileSystemError::new(
                "NotFoundError",
                "the directory does not exist",
            ));
        }
        // Step 2.3.3: Let child be a file system entry in
        // directory’s children, such that
        // child’s name is not contained in
        // iterator’s past results, or null if no such entry exists.
        let next_child = {
            let state = self.iterators.get_mut(&key).expect("iterator present");
            loop {
                let Some(child_id) = state.remaining.pop() else {
                    break None;
                };
                if let Some(child_entry) = self.entries.get(&child_id)
                    && child_entry.present
                    && child_entry.parent == Some(state.directory)
                {
                    break Some(child_id);
                }
            }
        };
        let Some(child) = next_child else {
            // Step 2.3.4: If child is null, resolve promise with undefined and
            // abort these steps.
            return Ok(FileSystemTaskValue::Undefined);
        };
        let Some(child_entry) = self.entries.get(&child).cloned() else {
            return Ok(FileSystemTaskValue::Undefined);
        };
        let mut path = directory_entry.path.clone();
        path.push(child_entry.name.clone());
        // Step 2.3.5: Append child’s name to
        // iterator’s past results.
        let child_locator = self.sign_locator(Locator {
            kind: child_entry.kind,
            root: self.root_string(storage_key),
            path,
        })?;
        // Step 2.3.6: If child is a file entry:
        // Step 2.3.6.1: Let result be the result of
        // creating a child FileSystemFileHandle with
        // handle’s locator and
        // child’s name in handle’s relevant Realm.
        // Step 2.3.7: Otherwise:
        // Step 2.3.7.1: Let result be the result of
        // creating a child FileSystemDirectoryHandle with
        // handle’s locator and
        // child’s name in handle’s relevant Realm.
        // Step 2.3.8: Resolve promise with
        // (child’s name, result).
        Ok(FileSystemTaskValue::IterationEntry {
            name: child_entry.name,
            locator: child_locator,
        })
    }

    /// Finds an open writable stream and checks the caller owns it
    /// (<https://fs.spec.whatwg.org/#write-a-chunk> step 3.2).
    fn writable_owned(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        storage_key: &str,
        stream_id: u64,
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

    /// <https://fs.spec.whatwg.org/#dom-filesystemfilehandle-createsyncaccesshandle>
    // Note: Steps 1-5 run in the content process, and steps 6.8.2-6.8.3 run
    // in the content process's RunTask handler. This runs steps 6.1, 6.5-6.7
    // on the file system queue; the bucket file system check (step 5) is
    // always true, and the permission check (step 6.2/6.3) always grants.
    fn create_sync_access_handle(
        &mut self,
        content_process: Uuid,
        env: EventLoopId,
        storage_key: &str,
        locator: &SignedLocator,
    ) -> Result<u64, FileSystemError> {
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
        let access_id = self.next_access_id;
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
    fn access_owned(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        access_id: u64,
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

    /// <https://fs.spec.whatwg.org/#dom-filesystemsyncaccesshandle-close>
    // Note: Steps 1-4 and 6 run in the content process; this runs step 5.1 and
    // returns the reply for step 5.2.
    fn sync_close(
        &mut self,
        content_process: Uuid,
        env: EventLoopId,
        access_id: u64,
    ) -> Result<(), FileSystemError> {
        let state = self.access_owned(content_process, env, access_id)?;
        self.accesses.remove(&access_id);
        // Step 5: Enqueue the following steps to the file system queue:
        // Step 5.1: Release the lock on file.
        self.file_entry_lock_release(state.entry);
        // Step 5.2: Set lockReleased to true.
        Ok(())
    }
}
