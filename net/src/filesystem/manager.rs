//! <https://fs.spec.whatwg.org/>

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::{ErrorKind, Seek, SeekFrom, Write};
use std::panic::{AssertUnwindSafe, Location, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use crossbeam_channel::{Receiver, Sender, unbounded};
use hmac::{Hmac, KeyInit, Mac};
use ipc::SharedBytes;
use ipc_messages::content::{Command, EventLoopId, FetchResponse};
use ipc_messages::filesystem::{
    FileReference, FileSystemError, FileSystemHandleKind, FileSystemId, FileSystemReplyTarget,
    FileSystemRequest, FileSystemSyncReply, FileSystemTask, FileSystemTaskValue, Locator,
    SerializedBlob, SerializedBlobPart, SignedLocator,
};
use ipc_messages::safe_passing_of_structured_data::SerializedRecord;
use sha2::{Digest, Sha256};
use uuid::Uuid;
use verification::TLATracer;

use crate::backend::FetchReplySender;
use crate::thread_pool::{ThreadPool, ThreadPoolJob};

mod blob_reads;
mod locks;
mod persistence;
mod streams;
mod sync_access;
mod writables;

use blob_reads::{copy_record_files, format_file_system_error, read_blob_segments};
use locks::lock_state_name;
use persistence::{
    LoadedStorageKey, PersistedEntry, clear_swap_directory, load_or_create_signing_key,
    load_storage_key_on_disk, now_ms, random_bytes, storage_key_directory,
    write_next_entry_id_at_least, write_storage_table,
};
use streams::{OpenedStream, StreamReadState, open_prepared_stream};
use sync_access::{AccessState, read_access_file};
use writables::{WritableState, remove_swap_file};

const LOCK_OPEN: u8 = 0;
const LOCK_SHARED: u8 = 1;
const LOCK_EXCLUSIVE: u8 = 2;

/// The largest file the bucket file system stores until storage quotas exist.
const MAX_FILE_SIZE: u64 = 64 * 1024 * 1024;
/// The largest chunk read from or streamed to content at once.
const STREAM_CHUNK_SIZE: usize = 64 * 1024;

type HmacSha256 = Hmac<Sha256>;

fn hmac_message(key: &[u8; 32], message: &[u8]) -> HmacSha256 {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts a 32-byte key");
    mac.update(message);
    mac
}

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

type FileSystemIoResult = Result<Box<dyn Any + Send>, FileSystemError>;
type FileSystemIo = Box<dyn FnOnce() -> FileSystemIoResult + Send>;

fn boxed_io<T: Send + 'static>(result: Result<T, FileSystemError>) -> FileSystemIoResult {
    result.map(|value| Box::new(value) as Box<dyn Any + Send>)
}

fn take_io_value<T: Send + 'static>(
    result: FileSystemIoResult,
    label: &str,
) -> Result<T, FileSystemError> {
    result.map(|value| {
        *value
            .downcast::<T>()
            .unwrap_or_else(|_| panic!("{label} file system worker returned the wrong type"))
    })
}

enum FileSystemJobTarget {
    Operation {
        storage_key: String,
        operation_id: u64,
    },
    StreamChunk {
        stream_id: FileSystemId,
    },
}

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

struct WriteChunkDisk {
    seek_end: Option<u64>,
    chunks: Vec<String>,
}

enum WriteChunkKind {
    BlobCopy,
    Inline,
    Truncate { size: u64 },
}

enum ActiveOperation {
    LoadStorageKey,
    CreateChild {
        env: EventLoopId,
        trace_event: Option<&'static str>,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
        locator: SignedLocator,
        entry: Box<Entry>,
    },
    RemoveEntry {
        env: EventLoopId,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
        entries: Vec<Entry>,
    },
    GetFile {
        env: EventLoopId,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
        entry: Box<Entry>,
    },
    CreateWritable {
        env: EventLoopId,
        content_process: Uuid,
        request_storage_key: String,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
        entry_id: u64,
        swap_path: PathBuf,
    },
    WriteChunk {
        env: EventLoopId,
        stream_id: FileSystemId,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
        kind: WriteChunkKind,
    },
    CloseWritable {
        env: EventLoopId,
        stream_id: FileSystemId,
        reply: FileSystemReplyTarget,
        call: FileSystemId,
        entry_id: u64,
        new_version: u64,
        new_last_modified: i64,
    },
    AbortWritable {
        env: EventLoopId,
        stream_id: FileSystemId,
    },
    SyncAccessRead {
        env: EventLoopId,
        reply: ipc::IpcSender<FileSystemSyncReply>,
        access_id: FileSystemId,
    },
    SyncAccessWrite {
        env: EventLoopId,
        reply: ipc::IpcSender<FileSystemSyncReply>,
        access_id: FileSystemId,
        data_len: usize,
        at: Option<u64>,
    },
    SyncAccessTruncate {
        reply: ipc::IpcSender<FileSystemSyncReply>,
        access_id: FileSystemId,
        new_size: u64,
    },
    SyncAccessGetSize {
        reply: ipc::IpcSender<FileSystemSyncReply>,
    },
    SyncAccessFlush {
        reply: ipc::IpcSender<FileSystemSyncReply>,
    },
    SyncAccessClose {
        env: EventLoopId,
        content_process: Uuid,
        reply: ipc::IpcSender<FileSystemSyncReply>,
        access_id: FileSystemId,
        state: AccessState,
    },
    ReadBlobSync {
        reply: ipc::IpcSender<Result<SharedBytes, FileSystemError>>,
    },
    GetStream {
        env: EventLoopId,
        content_process: Uuid,
        request_storage_key: String,
        stream_id: FileSystemId,
        reply: FileSystemReplyTarget,
        reference_entry: Option<u64>,
    },
    BlobFetch {
        request_id: Uuid,
        reply: FetchReplySender,
        final_url: String,
        content_type: String,
    },
    CopyRecord {
        copy_id: u64,
        reply: Sender<CopyCompletion>,
        content_process: Uuid,
    },
    ReleaseEnvironment {
        content_process: Uuid,
        env: EventLoopId,
    },
    ReleaseContentProcess {
        content_process: Uuid,
    },
}

struct FileSystemJob {
    target: FileSystemJobTarget,
    run: FileSystemIo,
}

struct FileSystemCompletion {
    target: FileSystemJobTarget,
    result: FileSystemIoResult,
}

impl ThreadPoolJob for FileSystemJob {
    type Completion = FileSystemCompletion;

    fn execute(self) -> FileSystemCompletion {
        let FileSystemJob { target, run } = self;
        let result = match catch_unwind(AssertUnwindSafe(run)) {
            Ok(result) => result,
            Err(payload) => {
                let message = payload
                    .downcast_ref::<&str>()
                    .map(|message| (*message).to_owned())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| String::from("unknown panic"));
                log::error!("file system worker job panicked: {message}");
                Err(FileSystemError::new(
                    "UnknownError",
                    "the file system worker panicked",
                ))
            }
        };
        FileSystemCompletion { target, result }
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
    active_operation: Option<ActiveOperation>,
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
        table_bytes: Vec<u8>,
        next_entry_id: u64,
        next_entry_id_lock: Arc<Mutex<()>>,
    },
}

type CloseWritablePreparation = (WritableState, PathBuf, u64, i64, Vec<u8>, PathBuf);
type RemoveEntryPreparation = (Vec<Entry>, Vec<PathBuf>, PathBuf, String, Vec<u8>);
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
    clear_swap_directory(&root);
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
        }
        | FileSystemRequest::CancelStream {
            content_process,
            env,
            ..
        } => Some((*content_process, *env)),
        FileSystemRequest::ReadBlobSync { .. }
        | FileSystemRequest::ReleaseEnvironment { .. }
        | FileSystemRequest::ReleaseContentProcess { .. } => None,
    }
}

fn create_child_on_disk(
    root: &Path,
    storage_key: &str,
    next_entry_id: u64,
    next_entry_id_lock: &Mutex<()>,
    files_directory: &Path,
    disk_path: Option<&Path>,
    table_bytes: &[u8],
) -> Result<(), FileSystemError> {
    let _guard = next_entry_id_lock
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    write_next_entry_id_at_least(root, next_entry_id)?;
    fs::create_dir_all(files_directory)
        .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    if let Some(disk_path) = disk_path {
        fs::write(disk_path, b"")
            .map_err(|error| FileSystemError::new("UnknownError", &error.to_string()))?;
    }
    write_storage_table(root, storage_key, table_bytes)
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
    writables: HashMap<FileSystemId, WritableState>,
    accesses: HashMap<FileSystemId, AccessState>,
    iterators: HashMap<(Uuid, EventLoopId, FileSystemId), IteratorState>,
    reads: HashMap<FileSystemId, StreamReadState>,
    next_stream_id: u64,
    next_access_id: u64,
    storage_keys: HashMap<String, u64>,
    storage_key_errors: HashMap<String, FileSystemError>,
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
            reads: HashMap::new(),
            next_stream_id: 1,
            next_access_id: 1,
            storage_keys: HashMap::new(),
            storage_key_errors: HashMap::new(),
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

    fn submit_io<F, T>(&self, target: FileSystemJobTarget, run: F)
    where
        F: FnOnce() -> Result<T, FileSystemError> + Send + 'static,
        T: Send + 'static,
    {
        self.pool.submit(FileSystemJob {
            target,
            run: Box::new(move || boxed_io(run())),
        });
    }

    fn submit_operation_io<F, T>(&mut self, storage_key: &str, operation_id: u64, run: F)
    where
        F: FnOnce() -> Result<T, FileSystemError> + Send + 'static,
        T: Send + 'static,
    {
        self.submit_io(
            FileSystemJobTarget::Operation {
                storage_key: storage_key.to_owned(),
                operation_id,
            },
            run,
        );
    }

    fn dispatch_next(&mut self, storage_key: &str) {
        loop {
            let (operation_id, operation) = {
                let Some(queue) = self.storage_key_queues.get_mut(storage_key) else {
                    return;
                };
                if queue.active_id.is_some() {
                    return;
                }
                let Some(front) = queue.queue.front_mut() else {
                    return;
                };
                if front.operation.is_none() {
                    return;
                }
                let operation_id = front.id;
                let operation = front.operation.take().expect("operation is not dispatched");
                queue.active_id = Some(operation_id);
                (operation_id, operation)
            };
            self.begin_touched();
            match self.begin_operation(storage_key, operation_id, operation) {
                Some(active) => {
                    self.storage_key_queues
                        .get_mut(storage_key)
                        .expect("storage key queue exists")
                        .active_operation = Some(active);
                    return;
                }
                None => self.finish_queue_head(storage_key, operation_id),
            }
        }
    }

    fn finish_queue_head(&mut self, storage_key: &str, operation_id: u64) {
        let queue = self
            .storage_key_queues
            .get_mut(storage_key)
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
        assert!(
            queue.active_operation.is_none(),
            "QueuesWellFormed: completed operation {operation_id} left a continuation"
        );
        self.assert_invariants();
    }

    fn handle_completion(&mut self, completion: FileSystemCompletion) {
        let FileSystemCompletion { target, result } = completion;
        match target {
            FileSystemJobTarget::StreamChunk { stream_id } => {
                self.begin_touched();
                let result = take_io_value::<Vec<u8>>(result, "stream chunk");
                self.complete_stream_chunk(stream_id, result);
                self.assert_invariants();
            }
            FileSystemJobTarget::Operation {
                storage_key,
                operation_id,
            } => {
                let active = {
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
                    queue
                        .active_operation
                        .take()
                        .expect("QueuesWellFormed: active operation has a continuation")
                };
                self.begin_touched();
                self.complete_operation(&storage_key, active, result);
                self.finish_queue_head(&storage_key, operation_id);
                self.dispatch_next(&storage_key);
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
            || self.storage_key_errors.contains_key(&storage_key)
            || !self.loading_storage_keys.insert(storage_key.clone())
        {
            return;
        }
        self.enqueue_operation(
            storage_key.clone(),
            FileSystemOperation::LoadStorageKey { storage_key },
        );
    }

    fn require_storage_key(&self, storage_key: &str) -> Result<(), FileSystemError> {
        if let Some(error) = self.storage_key_errors.get(storage_key) {
            return Err(error.clone());
        }
        if self.storage_keys.contains_key(storage_key) {
            Ok(())
        } else {
            Err(FileSystemError::new(
                "UnknownError",
                "the storage key is not loaded",
            ))
        }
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

    fn locator_message(&self, locator: &Locator) -> Result<Vec<u8>, FileSystemError> {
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
        Ok(message)
    }

    fn sign_locator(&self, locator: Locator) -> Result<SignedLocator, FileSystemError> {
        let message = self.locator_message(&locator)?;
        let signature = hmac_message(&self.signing_key, &message)
            .finalize()
            .into_bytes()
            .to_vec();
        Ok(SignedLocator { locator, signature })
    }

    fn verify_locator(&self, signed: &SignedLocator) -> bool {
        let Ok(message) = self.locator_message(&signed.locator) else {
            return false;
        };
        hmac_message(&self.signing_key, &message)
            .verify_slice(&signed.signature)
            .is_ok()
    }

    fn reference_message(&self, entry: &Entry, version: u64) -> Vec<u8> {
        let mut message = Vec::with_capacity(16 + 32 + entry.storage_key.len() + 16);
        message.extend_from_slice(b"file-reference\0");
        message.extend_from_slice(&self.run_nonce);
        message.extend_from_slice(&(entry.storage_key.len() as u64).to_le_bytes());
        message.extend_from_slice(entry.storage_key.as_bytes());
        message.extend_from_slice(&entry.id.to_le_bytes());
        message.extend_from_slice(&version.to_le_bytes());
        message
    }

    fn sign_reference(&self, entry: &Entry, version: u64) -> FileReference {
        let message = self.reference_message(entry, version);
        let signature = hmac_message(&self.signing_key, &message)
            .finalize()
            .into_bytes()
            .to_vec();
        FileReference {
            entry: entry.id,
            version,
            signature,
        }
    }

    fn verify_reference(&self, entry: &Entry, reference: &FileReference) -> bool {
        let message = self.reference_message(entry, reference.version);
        hmac_message(&self.signing_key, &message)
            .verify_slice(&reference.signature)
            .is_ok()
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
        call: FileSystemId,
        result: Result<FileSystemTaskValue, FileSystemError>,
    ) {
        self.send_task(reply, FileSystemTask::Settle { call, result });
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
            FileSystemRequest::CancelStream {
                content_process,
                env,
                stream_id,
            } => {
                self.cancel_stream(content_process, env, stream_id);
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
            FileSystemRequest::CancelStream {
                content_process,
                env,
                ..
            } => self
                .environment_storage_keys
                .get(&(*content_process, *env))
                .cloned()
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

    fn begin_operation(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        operation: FileSystemOperation,
    ) -> Option<ActiveOperation> {
        match operation {
            FileSystemOperation::LoadStorageKey { storage_key: key } => {
                assert_eq!(
                    key, storage_key,
                    "QueuesWellFormed: storage key load is queued on its own key"
                );
                let root = self.root.clone();
                let next_entry_id = Arc::clone(&self.next_entry_id);
                let next_entry_id_lock = Arc::clone(&self.next_entry_id_lock);
                self.submit_operation_io(storage_key, operation_id, move || {
                    load_storage_key_on_disk(&root, &key, &next_entry_id, &next_entry_id_lock)
                });
                Some(ActiveOperation::LoadStorageKey)
            }
            FileSystemOperation::Request(request) => {
                self.begin_request(storage_key, operation_id, request)
            }
            FileSystemOperation::BlobFetch(request) => {
                self.begin_blob_fetch(storage_key, operation_id, request)
            }
            FileSystemOperation::CopyRecord(request) => {
                self.begin_copy_record(storage_key, operation_id, request)
            }
            FileSystemOperation::ReleaseEnvironmentForStorageKey {
                content_process,
                env,
                storage_key: key,
            } => {
                assert_eq!(
                    key, storage_key,
                    "QueuesWellFormed: environment release is queued on its own key"
                );
                let swap_paths: Vec<PathBuf> = self
                    .writables
                    .values()
                    .filter(|state| {
                        state.content_process == content_process
                            && state.env == env
                            && state.storage_key == key
                            && state.open
                    })
                    .map(|state| state.swap_path.clone())
                    .collect();
                if swap_paths.is_empty() {
                    self.release_environment_for_storage_key(content_process, env, &key);
                    self.trace_event(&key, "ReleaseEnvironment", vec![env.to_string()]);
                    return None;
                }
                self.submit_operation_io(storage_key, operation_id, move || {
                    for path in &swap_paths {
                        remove_swap_file(path);
                    }
                    Ok(())
                });
                Some(ActiveOperation::ReleaseEnvironment {
                    content_process,
                    env,
                })
            }
            FileSystemOperation::ReleaseContentProcessForStorageKey {
                content_process,
                storage_key: key,
            } => {
                assert_eq!(
                    key, storage_key,
                    "QueuesWellFormed: content process release is queued on its own key"
                );
                let swap_paths: Vec<PathBuf> = self
                    .writables
                    .values()
                    .filter(|state| {
                        state.content_process == content_process
                            && state.storage_key == key
                            && state.open
                    })
                    .map(|state| state.swap_path.clone())
                    .collect();
                if swap_paths.is_empty() {
                    self.release_content_process_for_storage_key(content_process, &key);
                    return None;
                }
                self.submit_operation_io(storage_key, operation_id, move || {
                    for path in &swap_paths {
                        remove_swap_file(path);
                    }
                    Ok(())
                });
                Some(ActiveOperation::ReleaseContentProcess { content_process })
            }
        }
    }

    fn begin_request(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        request: FileSystemRequest,
    ) -> Option<ActiveOperation> {
        let key = storage_key.to_owned();
        match request {
            FileSystemRequest::GetDirectory {
                reply,
                call,
                content_process,
                env,
                storage_key: request_storage_key,
            } => {
                self.trace_start(&key, env);
                let result =
                    if !self.storage_key_is_authorized(content_process, &request_storage_key) {
                        Err(FileSystemError::new(
                            "SecurityError",
                            "the storage key is not authorized",
                        ))
                    } else {
                        self.require_storage_key(&request_storage_key)
                            .and_then(|()| {
                                let root = self.root_string(&request_storage_key);
                                self.sign_locator(Locator {
                                    kind: FileSystemHandleKind::Directory,
                                    root,
                                    path: vec![String::new()],
                                })
                                .map(FileSystemTaskValue::Handle)
                            })
                    };
                self.trace_event(&key, "GetDirectorySteps", vec![env.to_string()]);
                self.settle(&reply, call, result);
                None
            }
            FileSystemRequest::GetFileHandle {
                reply,
                call,
                content_process,
                env,
                storage_key: request_storage_key,
                locator,
                name,
                create,
            } => {
                self.trace_start(&key, env);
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
                            &key,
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
                        self.submit_operation_io(storage_key, operation_id, move || {
                            create_child_on_disk(
                                &root,
                                &entry_storage_key,
                                next_entry_id,
                                &next_entry_id_lock,
                                &files_directory,
                                disk_path.as_deref(),
                                &table_bytes,
                            )
                        });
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
                            &key,
                            "GetFileHandleSteps",
                            vec![env.to_string(), String::from("0")],
                        );
                        self.settle(&reply, call, Err(error));
                        None
                    }
                }
            }
            FileSystemRequest::GetDirectoryHandle {
                reply,
                call,
                content_process,
                env,
                storage_key: request_storage_key,
                locator,
                name,
                create,
            } => {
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
                        self.submit_operation_io(storage_key, operation_id, move || {
                            create_child_on_disk(
                                &root,
                                &entry_storage_key,
                                next_entry_id,
                                &next_entry_id_lock,
                                &files_directory,
                                disk_path.as_deref(),
                                &table_bytes,
                            )
                        });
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
            FileSystemRequest::RemoveEntry {
                reply,
                call,
                content_process,
                env,
                storage_key: request_storage_key,
                locator,
                name,
                recursive,
            } => {
                self.trace_start(&key, env);
                let prepared = self.prepare_remove_entry(
                    content_process,
                    &request_storage_key,
                    &locator,
                    &name,
                    recursive,
                );
                match prepared {
                    Ok((entries, paths, root, storage_key_inner, table_bytes)) => {
                        self.submit_operation_io(storage_key, operation_id, move || {
                            write_storage_table(&root, &storage_key_inner, &table_bytes)?;
                            if let Err(error) = remove_entry_files(&paths) {
                                log::error!(
                                    "failed to remove file system entry files: {}",
                                    error.message
                                );
                            }
                            Ok(())
                        });
                        Some(ActiveOperation::RemoveEntry {
                            env,
                            reply,
                            call,
                            entries,
                        })
                    }
                    Err(error) => {
                        self.trace_event(&key, "RemoveEntrySteps", vec![env.to_string()]);
                        self.settle(&reply, call, Err(error));
                        None
                    }
                }
            }
            FileSystemRequest::ResolveEntry {
                reply,
                call,
                content_process,
                env: _,
                storage_key: request_storage_key,
                root,
                child,
            } => {
                let result = self
                    .resolve_entry(content_process, &request_storage_key, &root, &child)
                    .map(FileSystemTaskValue::Resolve);
                self.settle(&reply, call, result);
                None
            }
            FileSystemRequest::IsSameEntry {
                reply,
                call,
                content_process,
                env: _,
                storage_key: request_storage_key,
                first,
                second,
            } => {
                let result = self
                    .same_entry(content_process, &request_storage_key, &first, &second)
                    .map(FileSystemTaskValue::Boolean);
                self.settle(&reply, call, result);
                None
            }
            FileSystemRequest::IterateEntry {
                reply,
                call,
                content_process,
                env,
                storage_key: request_storage_key,
                locator,
                iterator_id,
            } => {
                let result = self.iterate_entry(
                    content_process,
                    env,
                    &request_storage_key,
                    &locator,
                    iterator_id,
                );
                self.settle(&reply, call, result);
                None
            }
            FileSystemRequest::GetFile {
                reply,
                call,
                content_process,
                env,
                storage_key: request_storage_key,
                locator,
            } => {
                self.trace_start(&key, env);
                let prepared = (|| -> Result<(Entry, PathBuf), FileSystemError> {
                    let entry_id =
                        self.read_locator_checked(content_process, &request_storage_key, &locator)?;
                    let entry = self.entries.get(&entry_id).cloned().ok_or_else(|| {
                        FileSystemError::new("NotFoundError", "the file does not exist")
                    })?;
                    if entry.kind != FileSystemHandleKind::File {
                        return Err(FileSystemError::new("TypeMismatchError", "not a file"));
                    }
                    let disk = self.entry_data_path(&entry);
                    Ok((entry, disk))
                })();
                match prepared {
                    Ok((entry, disk)) => {
                        self.submit_operation_io(storage_key, operation_id, move || {
                            let metadata = fs::metadata(&disk).map_err(|error| {
                                FileSystemError::new("NotFoundError", &error.to_string())
                            })?;
                            Ok(metadata.len())
                        });
                        Some(ActiveOperation::GetFile {
                            env,
                            reply,
                            call,
                            entry: Box::new(entry),
                        })
                    }
                    Err(error) => {
                        self.trace_event(&key, "GetFileSteps", vec![env.to_string()]);
                        self.settle(&reply, call, Err(error));
                        None
                    }
                }
            }
            FileSystemRequest::CreateWritable {
                reply,
                call,
                content_process,
                env,
                storage_key: request_storage_key,
                locator,
                keep_existing_data,
            } => {
                self.trace_start(&key, env);
                let prepared =
                    self.prepare_create_writable(content_process, &request_storage_key, &locator);
                match prepared {
                    Ok((entry_id, entry_path, swap_directory, swap_path)) => {
                        let swap_path_job = swap_path.clone();
                        self.submit_operation_io(storage_key, operation_id, move || {
                            let create_result = (|| -> Result<(), FileSystemError> {
                                fs::create_dir_all(&swap_directory).map_err(|error| {
                                    FileSystemError::new("UnknownError", &error.to_string())
                                })?;
                                if keep_existing_data {
                                    fs::copy(&entry_path, &swap_path_job).map(|_| ()).map_err(
                                        |error| {
                                            FileSystemError::new("UnknownError", &error.to_string())
                                        },
                                    )
                                } else {
                                    fs::write(&swap_path_job, b"").map_err(|error| {
                                        FileSystemError::new("UnknownError", &error.to_string())
                                    })
                                }
                            })();
                            if create_result.is_err() {
                                remove_swap_file(&swap_path_job);
                            }
                            create_result
                        });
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
                            &key,
                            "CreateWritableSteps",
                            vec![env.to_string(), String::from("0")],
                        );
                        self.settle(&reply, call, Err(error));
                        None
                    }
                }
            }
            FileSystemRequest::WriteChunk {
                reply,
                call,
                content_process,
                env,
                storage_key: request_storage_key,
                stream_id,
                chunk,
            } => {
                self.trace_start(&key, env);
                self.begin_write_chunk(
                    storage_key,
                    operation_id,
                    env,
                    content_process,
                    &request_storage_key,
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
                storage_key: request_storage_key,
                stream_id,
            } => {
                self.trace_start(&key, env);
                let prepared = (|| -> Result<CloseWritablePreparation, FileSystemError> {
                    let state =
                        self.writable_owned(content_process, env, &request_storage_key, stream_id)?;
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
                    let mut persisted = self.persisted_entries_for(&request_storage_key);
                    if let Some(persisted_entry) =
                        persisted.iter_mut().find(|item| item.id == entry.id)
                    {
                        persisted_entry.version = new_version;
                        persisted_entry.last_modified_ms = new_last_modified;
                    }
                    let table_bytes =
                        self.serialize_persisted_table(&request_storage_key, persisted)?;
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
                        let swap_path_job = swap_path.clone();
                        self.submit_operation_io(
                            storage_key,
                            operation_id,
                            move || -> Result<(), FileSystemError> {
                                let close_result = (|| -> Result<(), FileSystemError> {
                                    let swap = fs::OpenOptions::new()
                                        .read(true)
                                        .write(true)
                                        .open(&swap_path_job)
                                        .map_err(|error| {
                                            FileSystemError::new("UnknownError", &error.to_string())
                                        })?;
                                    swap.sync_all().map_err(|error| {
                                        FileSystemError::new("UnknownError", &error.to_string())
                                    })?;
                                    fs::rename(&swap_path_job, &disk_path).map_err(|error| {
                                        FileSystemError::new("UnknownError", &error.to_string())
                                    })?;
                                    write_storage_table(&root, &storage_key_inner, &table_bytes)?;
                                    Ok(())
                                })();
                                if close_result.is_err() {
                                    remove_swap_file(&swap_path_job);
                                }
                                close_result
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
                            &key,
                            "CloseAlgorithmSteps",
                            vec![env.to_string(), String::from("true")],
                        );
                        self.settle(&reply, call, Err(error));
                        None
                    }
                }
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
                match swap_path {
                    Some(path) => {
                        self.submit_operation_io(storage_key, operation_id, move || {
                            remove_swap_file(&path);
                            Ok(())
                        });
                        Some(ActiveOperation::AbortWritable { env, stream_id })
                    }
                    None => {
                        self.trace_event(&key, "AbortAlgorithmSteps", vec![env.to_string()]);
                        None
                    }
                }
            }
            FileSystemRequest::CreateSyncAccessHandle {
                reply,
                call,
                content_process,
                env,
                storage_key: request_storage_key,
                locator,
            } => {
                self.trace_start(&key, env);
                let result = self.create_sync_access_handle(
                    content_process,
                    env,
                    &request_storage_key,
                    &locator,
                );
                let access_id = result.as_ref().map(ToString::to_string).unwrap_or_default();
                self.trace_event(
                    &key,
                    "CreateSyncAccessHandleSteps",
                    vec![env.to_string(), access_id],
                );
                self.settle(
                    &reply,
                    call,
                    result.map(|access_id| FileSystemTaskValue::SyncAccessHandle { access_id }),
                );
                None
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
                match prepared {
                    Ok((path, cursor, size, at)) => {
                        self.submit_operation_io(storage_key, operation_id, move || {
                            read_access_file(&path, cursor, size, at)
                        });
                        Some(ActiveOperation::SyncAccessRead {
                            env,
                            reply,
                            access_id,
                        })
                    }
                    Err(error) => {
                        self.trace_event(&key, "ReadSteps", vec![env.to_string()]);
                        if let Err(send_error) = reply.send(FileSystemSyncReply::Read(Err(error))) {
                            log::error!("failed to send file system sync reply: {send_error}");
                        }
                        None
                    }
                }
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
                let data_len = data.len();
                let prepared = self.prepare_sync_write(content_process, env, access_id, &data, at);
                match prepared {
                    Ok((path, write_position, cursor, new_version, new_last_modified)) => {
                        self.submit_operation_io(
                            storage_key,
                            operation_id,
                            move || -> Result<(u64, u64, i64), FileSystemError> {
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
                                Ok((cursor, new_version, new_last_modified))
                            },
                        );
                        Some(ActiveOperation::SyncAccessWrite {
                            env,
                            reply,
                            access_id,
                            data_len,
                            at,
                        })
                    }
                    Err(error) => {
                        self.trace_event(&key, "WriteSteps", vec![env.to_string()]);
                        if let Err(send_error) =
                            reply.send(FileSystemSyncReply::Written(Err(error)))
                        {
                            log::error!("failed to send file system sync reply: {send_error}");
                        }
                        None
                    }
                }
            }
            FileSystemRequest::SyncAccessTruncate {
                reply,
                content_process,
                env,
                access_id,
                new_size,
            } => {
                let prepared =
                    self.prepare_sync_truncate(content_process, env, access_id, new_size);
                match prepared {
                    Ok((path, new_version, new_last_modified)) => {
                        self.submit_operation_io(
                            storage_key,
                            operation_id,
                            move || -> Result<(u64, i64), FileSystemError> {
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
                                Ok((new_version, new_last_modified))
                            },
                        );
                        Some(ActiveOperation::SyncAccessTruncate {
                            reply,
                            access_id,
                            new_size,
                        })
                    }
                    Err(error) => {
                        if let Err(send_error) =
                            reply.send(FileSystemSyncReply::Truncated(Err(error)))
                        {
                            log::error!("failed to send file system sync reply: {send_error}");
                        }
                        None
                    }
                }
            }
            FileSystemRequest::SyncAccessGetSize {
                reply,
                content_process,
                env,
                access_id,
            } => {
                let prepared = self.prepare_access_entry_path(content_process, env, access_id);
                match prepared {
                    Ok(path) => {
                        self.submit_operation_io(storage_key, operation_id, move || {
                            fs::metadata(&path)
                                .map(|metadata| metadata.len())
                                .map_err(|error| {
                                    FileSystemError::new("NotReadableError", &error.to_string())
                                })
                        });
                        Some(ActiveOperation::SyncAccessGetSize { reply })
                    }
                    Err(error) => {
                        if let Err(send_error) = reply.send(FileSystemSyncReply::Size(Err(error))) {
                            log::error!("failed to send file system sync reply: {send_error}");
                        }
                        None
                    }
                }
            }
            FileSystemRequest::SyncAccessFlush {
                reply,
                content_process,
                env,
                access_id,
            } => {
                let prepared = self.prepare_sync_flush(content_process, env, access_id);
                match prepared {
                    Ok((path, root, storage_key_inner, table_bytes)) => {
                        self.submit_operation_io(storage_key, operation_id, move || {
                            let file = fs::OpenOptions::new()
                                .read(true)
                                .write(true)
                                .open(&path)
                                .map_err(|error| {
                                    FileSystemError::new("UnknownError", &error.to_string())
                                })?;
                            file.sync_all().map_err(|error| {
                                FileSystemError::new("UnknownError", &error.to_string())
                            })?;
                            write_storage_table(&root, &storage_key_inner, &table_bytes)
                        });
                        Some(ActiveOperation::SyncAccessFlush { reply })
                    }
                    Err(error) => {
                        if let Err(send_error) =
                            reply.send(FileSystemSyncReply::Flushed(Err(error)))
                        {
                            log::error!("failed to send file system sync reply: {send_error}");
                        }
                        None
                    }
                }
            }
            FileSystemRequest::SyncAccessClose {
                reply,
                content_process,
                env,
                access_id,
            } => {
                self.trace_start(&key, env);
                let prepared = self.prepare_sync_close(content_process, env, access_id);
                match prepared {
                    Ok((state, path, root, table_bytes)) => {
                        let storage_key_inner = state.storage_key.clone();
                        self.submit_operation_io(
                            storage_key,
                            operation_id,
                            move || -> Result<(), FileSystemError> {
                                let file = fs::OpenOptions::new()
                                    .read(true)
                                    .write(true)
                                    .open(&path)
                                    .map_err(|error| {
                                        FileSystemError::new("UnknownError", &error.to_string())
                                    })?;
                                file.sync_all().map_err(|error| {
                                    FileSystemError::new("UnknownError", &error.to_string())
                                })?;
                                write_storage_table(&root, &storage_key_inner, &table_bytes)
                            },
                        );
                        Some(ActiveOperation::SyncAccessClose {
                            env,
                            content_process,
                            reply,
                            access_id,
                            state,
                        })
                    }
                    Err(error) => {
                        if let Ok(state) = self.access_owned(content_process, env, access_id) {
                            self.finish_sync_close(access_id, state);
                        }
                        self.trace_event(&key, "CloseSteps", vec![env.to_string()]);
                        if let Err(send_error) = reply.send(FileSystemSyncReply::Closed(Err(error)))
                        {
                            log::error!("failed to send file system sync reply: {send_error}");
                        }
                        None
                    }
                }
            }
            FileSystemRequest::ReadBlobSync {
                reply,
                content_process,
                storage_key: request_storage_key,
                blob,
            } => {
                let prepared = if !self
                    .storage_key_is_authorized(content_process, &request_storage_key)
                {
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
                    Ok(segments) => {
                        self.submit_operation_io(storage_key, operation_id, move || {
                            read_blob_segments(segments)
                        });
                        Some(ActiveOperation::ReadBlobSync { reply })
                    }
                    Err(error) => {
                        if let Err(send_error) = reply.send(Err(error)) {
                            log::error!("failed to send file system blob sync reply: {send_error}");
                        }
                        None
                    }
                }
            }
            FileSystemRequest::GetStream {
                reply,
                content_process,
                env,
                storage_key: request_storage_key,
                stream_id,
                blob,
            } => {
                self.trace_start(&key, env);
                let reference_entry = blob.byte_sequence.iter().find_map(|part| match part {
                    SerializedBlobPart::File { snapshot_state, .. } => Some(snapshot_state.entry),
                    SerializedBlobPart::Bytes(_) => None,
                });
                let prepared = self.prepare_stream(content_process, &request_storage_key, &blob);
                match prepared {
                    Ok(prepared_stream) => {
                        self.submit_operation_io(storage_key, operation_id, move || {
                            open_prepared_stream(prepared_stream)
                        });
                        Some(ActiveOperation::GetStream {
                            env,
                            content_process,
                            request_storage_key,
                            stream_id,
                            reply,
                            reference_entry,
                        })
                    }
                    Err(error) => {
                        self.trace_event(&key, "GetStreamSteps", vec![env.to_string()]);
                        let lock_state = reference_entry
                            .and_then(|entry_id| self.entries.get(&entry_id))
                            .map(|entry| lock_state_name(entry.lock))
                            .unwrap_or("open");
                        self.trace_event(
                            &key,
                            "ReadChunk",
                            vec![
                                env.to_string(),
                                stream_id.to_string(),
                                lock_state.to_owned(),
                            ],
                        );
                        self.send_task(
                            &reply,
                            FileSystemTask::StreamChunk {
                                stream_id,
                                result: Err(error),
                            },
                        );
                        None
                    }
                }
            }
            FileSystemRequest::ReleaseEnvironment { .. }
            | FileSystemRequest::ReleaseContentProcess { .. }
            | FileSystemRequest::CancelStream { .. } => {
                unreachable!("release and cancel requests are routed before the queue")
            }
        }
    }

    fn begin_blob_fetch(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        request: BlobFetchRequest,
    ) -> Option<ActiveOperation> {
        let BlobFetchRequest {
            request_id,
            content_process,
            storage_key: _,
            blob,
            final_url,
            content_type,
            reply,
        } = request;
        let prepared = self.prepare_blob_fetch_segments(content_process, storage_key, &blob);
        match prepared {
            Ok(segments) => {
                self.submit_operation_io(storage_key, operation_id, move || {
                    read_blob_segments(segments)
                });
                Some(ActiveOperation::BlobFetch {
                    request_id,
                    reply,
                    final_url,
                    content_type,
                })
            }
            Err(error) => {
                if let Err(send_error) =
                    reply.send((request_id, Err(format_file_system_error(&error))))
                {
                    log::error!("failed to send blob fetch error to net: {send_error}");
                }
                None
            }
        }
    }

    fn begin_copy_record(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        request: CopyRecordRequest,
    ) -> Option<ActiveOperation> {
        let CopyRecordRequest {
            content_process,
            copy_id,
            record,
            reply,
        } = request;
        let prepared = self.prepare_copy_record_paths(content_process, storage_key, &record);
        match prepared {
            Ok(paths) => {
                self.submit_operation_io(storage_key, operation_id, move || {
                    copy_record_files(record, paths)
                });
                Some(ActiveOperation::CopyRecord {
                    copy_id,
                    reply,
                    content_process,
                })
            }
            Err(error) => {
                if let Err(send_error) = reply.send((copy_id, Err(error))) {
                    log::error!(
                        "failed to send file system copy reply for process {} storage key {}: {send_error:?}",
                        content_process,
                        storage_key
                    );
                }
                None
            }
        }
    }

    fn complete_operation(
        &mut self,
        storage_key: &str,
        operation: ActiveOperation,
        result: FileSystemIoResult,
    ) {
        match operation {
            ActiveOperation::LoadStorageKey => {
                let result = take_io_value::<LoadedStorageKey>(result, "load storage key");
                self.finish_load_storage_key(storage_key.to_owned(), result);
            }
            ActiveOperation::CreateChild {
                env,
                trace_event,
                reply,
                call,
                locator,
                entry,
            } => {
                let created = take_io_value::<()>(result, "create child");
                let created_entry = if created.is_ok() {
                    let entry_id = entry.id;
                    self.insert_entry_indexes(&entry);
                    self.entries.insert(entry_id, *entry);
                    self.touch(entry_id);
                    entry_id
                } else {
                    0
                };
                if let Some(event) = trace_event {
                    self.trace_event(
                        storage_key,
                        event,
                        vec![env.to_string(), created_entry.to_string()],
                    );
                }
                let outcome = created.map(|()| FileSystemTaskValue::Handle(locator));
                self.settle(&reply, call, outcome);
            }
            ActiveOperation::RemoveEntry {
                env,
                reply,
                call,
                entries,
            } => {
                let result = take_io_value::<()>(result, "remove entry");
                let outcome = match result {
                    Ok(()) => {
                        for entry in &entries {
                            self.remove_entry_indexes(entry);
                            self.entries.remove(&entry.id);
                        }
                        Ok(FileSystemTaskValue::Undefined)
                    }
                    Err(error) => Err(error),
                };
                self.trace_event(storage_key, "RemoveEntrySteps", vec![env.to_string()]);
                self.settle(&reply, call, outcome);
            }
            ActiveOperation::GetFile {
                env,
                reply,
                call,
                entry,
            } => {
                let size_result = take_io_value::<u64>(result, "get file");
                let outcome = size_result.map(|size| {
                    let reference = self.sign_reference(&entry, entry.version);
                    let Entry {
                        name,
                        last_modified_ms,
                        ..
                    } = *entry;
                    let type_ = mime_guess::from_path(&name)
                        .first_or_octet_stream()
                        .essence_str()
                        .to_owned();
                    FileSystemTaskValue::File {
                        reference,
                        name,
                        last_modified: last_modified_ms,
                        size,
                        type_,
                    }
                });
                self.trace_event(storage_key, "GetFileSteps", vec![env.to_string()]);
                self.settle(&reply, call, outcome);
            }
            ActiveOperation::CreateWritable {
                env,
                content_process,
                request_storage_key,
                reply,
                call,
                entry_id,
                swap_path,
            } => {
                let create_result = take_io_value::<()>(result, "create writable");
                let outcome = if create_result.is_ok() {
                    assert!(
                        self.file_entry_lock_take(entry_id, false),
                        "LocksMatchHolders: createWritable could not take its shared lock"
                    );
                    let stream_id = FileSystemId::new(content_process, self.next_stream_id);
                    self.next_stream_id += 1;
                    self.writables.insert(
                        stream_id,
                        WritableState {
                            entry: entry_id,
                            env,
                            content_process,
                            storage_key: request_storage_key,
                            swap_path,
                            seek_offset: 0,
                            open: true,
                        },
                    );
                    Ok(FileSystemTaskValue::WritableStream { stream_id })
                } else {
                    Err(create_result.err().unwrap_or_else(|| {
                        FileSystemError::new(
                            "UnknownError",
                            "the writable stream could not be created",
                        )
                    }))
                };
                let stream_id = match &outcome {
                    Ok(FileSystemTaskValue::WritableStream { stream_id }) => stream_id.to_string(),
                    _ => String::new(),
                };
                self.trace_event(
                    storage_key,
                    "CreateWritableSteps",
                    vec![env.to_string(), stream_id],
                );
                self.settle(&reply, call, outcome);
            }
            ActiveOperation::WriteChunk {
                env,
                stream_id,
                reply,
                call,
                kind,
            } => {
                let disk_result = take_io_value::<WriteChunkDisk>(result, "write chunk");
                self.complete_write_chunk(
                    storage_key,
                    env,
                    stream_id,
                    &reply,
                    call,
                    kind,
                    disk_result,
                );
            }
            ActiveOperation::CloseWritable {
                env,
                stream_id,
                reply,
                call,
                entry_id,
                new_version,
                new_last_modified,
            } => {
                let close_result = take_io_value::<()>(result, "close writable");
                if close_result.is_ok()
                    && let Some(entry) = self.entries.get_mut(&entry_id)
                {
                    entry.version = new_version;
                    entry.last_modified_ms = new_last_modified;
                    self.touch(entry_id);
                }
                self.drop_writable_state(stream_id);
                self.trace_event(
                    storage_key,
                    "CloseAlgorithmSteps",
                    vec![env.to_string(), close_result.is_err().to_string()],
                );
                self.settle(
                    &reply,
                    call,
                    close_result.map(|()| FileSystemTaskValue::Undefined),
                );
            }
            ActiveOperation::AbortWritable { env, stream_id } => {
                self.drop_writable_state(stream_id);
                self.trace_event(storage_key, "AbortAlgorithmSteps", vec![env.to_string()]);
            }
            ActiveOperation::SyncAccessRead {
                env,
                reply,
                access_id,
            } => {
                let result = take_io_value::<(Vec<u8>, u64)>(result, "sync read");
                self.trace_event(storage_key, "ReadSteps", vec![env.to_string()]);
                let reply_value = match result {
                    Ok((bytes, next_cursor)) => {
                        if let Some(state) = self.accesses.get_mut(&access_id) {
                            state.cursor = next_cursor;
                        }
                        Ok(SharedBytes::from_vec(bytes))
                    }
                    Err(error) => Err(error),
                };
                if let Err(send_error) = reply.send(FileSystemSyncReply::Read(reply_value)) {
                    log::error!("failed to send file system sync reply: {send_error}");
                }
            }
            ActiveOperation::SyncAccessWrite {
                env,
                reply,
                access_id,
                data_len,
                at,
            } => {
                let result = take_io_value::<(u64, u64, i64)>(result, "sync write");
                self.trace_event(storage_key, "WriteSteps", vec![env.to_string()]);
                match result {
                    Ok((cursor, new_version, new_last_modified)) => {
                        let end = at.unwrap_or(cursor).saturating_add(data_len as u64);
                        if let Some(state) = self.accesses.get_mut(&access_id) {
                            state.cursor = end;
                            let entry_id = state.entry;
                            if let Some(entry) = self.entries.get_mut(&entry_id) {
                                entry.version = new_version;
                                entry.last_modified_ms = new_last_modified;
                                self.touch(entry_id);
                            }
                        }
                        if let Err(send_error) =
                            reply.send(FileSystemSyncReply::Written(Ok(data_len as u64)))
                        {
                            log::error!("failed to send file system sync reply: {send_error}");
                        }
                    }
                    Err(error) => {
                        if let Err(send_error) =
                            reply.send(FileSystemSyncReply::Written(Err(error)))
                        {
                            log::error!("failed to send file system sync reply: {send_error}");
                        }
                    }
                }
            }
            ActiveOperation::SyncAccessTruncate {
                reply,
                access_id,
                new_size,
            } => {
                let result = take_io_value::<(u64, i64)>(result, "sync truncate");
                let reply_value = match result {
                    Ok((new_version, new_last_modified)) => {
                        if let Some(state) = self.accesses.get_mut(&access_id) {
                            if state.cursor > new_size {
                                state.cursor = new_size;
                            }
                            let entry_id = state.entry;
                            if let Some(entry) = self.entries.get_mut(&entry_id) {
                                entry.version = new_version;
                                entry.last_modified_ms = new_last_modified;
                                self.touch(entry_id);
                            }
                        }
                        FileSystemSyncReply::Truncated(Ok(()))
                    }
                    Err(error) => FileSystemSyncReply::Truncated(Err(error)),
                };
                if let Err(send_error) = reply.send(reply_value) {
                    log::error!("failed to send file system sync reply: {send_error}");
                }
            }
            ActiveOperation::SyncAccessGetSize { reply } => {
                let result = take_io_value::<u64>(result, "sync get size");
                if let Err(send_error) = reply.send(FileSystemSyncReply::Size(result)) {
                    log::error!("failed to send file system sync reply: {send_error}");
                }
            }
            ActiveOperation::SyncAccessFlush { reply } => {
                let result = take_io_value::<()>(result, "sync flush");
                if let Err(send_error) = reply.send(FileSystemSyncReply::Flushed(result)) {
                    log::error!("failed to send file system sync reply: {send_error}");
                }
            }
            ActiveOperation::SyncAccessClose {
                env,
                content_process,
                reply,
                access_id,
                state,
            } => {
                let disk_result = take_io_value::<()>(result, "sync close");
                let result = match disk_result {
                    Ok(()) => {
                        self.finish_sync_close(access_id, state);
                        Ok(())
                    }
                    Err(error) => {
                        if let Ok(state) = self.access_owned(content_process, env, access_id) {
                            self.finish_sync_close(access_id, state);
                        }
                        Err(error)
                    }
                };
                self.trace_event(storage_key, "CloseSteps", vec![env.to_string()]);
                if let Err(send_error) = reply.send(FileSystemSyncReply::Closed(result)) {
                    log::error!("failed to send file system sync reply: {send_error}");
                }
            }
            ActiveOperation::ReadBlobSync { reply } => {
                let result =
                    take_io_value::<Vec<u8>>(result, "read blob sync").map(SharedBytes::from_vec);
                if let Err(send_error) = reply.send(result) {
                    log::error!("failed to send file system blob sync reply: {send_error}");
                }
            }
            ActiveOperation::GetStream {
                env,
                content_process,
                request_storage_key,
                stream_id,
                reply,
                reference_entry,
            } => {
                self.trace_event(storage_key, "GetStreamSteps", vec![env.to_string()]);
                let opened = take_io_value::<OpenedStream>(result, "open stream");
                match opened {
                    Ok(opened) => {
                        let first_entry = opened
                            .entries
                            .first()
                            .map(|(entry_id, _)| *entry_id)
                            .or(reference_entry);
                        if let Err(error) = self.begin_stream_read(
                            content_process,
                            env,
                            request_storage_key,
                            stream_id,
                            reply.clone(),
                            opened,
                        ) {
                            let lock_state = first_entry
                                .and_then(|entry_id| self.entries.get(&entry_id))
                                .map(|entry| lock_state_name(entry.lock))
                                .unwrap_or("open");
                            self.trace_event(
                                storage_key,
                                "ReadChunk",
                                vec![
                                    env.to_string(),
                                    stream_id.to_string(),
                                    lock_state.to_owned(),
                                ],
                            );
                            self.send_task(
                                &reply,
                                FileSystemTask::StreamChunk {
                                    stream_id,
                                    result: Err(error),
                                },
                            );
                        }
                    }
                    Err(error) => {
                        let lock_state = reference_entry
                            .and_then(|entry_id| self.entries.get(&entry_id))
                            .map(|entry| lock_state_name(entry.lock))
                            .unwrap_or("open");
                        self.trace_event(
                            storage_key,
                            "ReadChunk",
                            vec![
                                env.to_string(),
                                stream_id.to_string(),
                                lock_state.to_owned(),
                            ],
                        );
                        self.send_task(
                            &reply,
                            FileSystemTask::StreamChunk {
                                stream_id,
                                result: Err(error),
                            },
                        );
                    }
                }
            }
            ActiveOperation::BlobFetch {
                request_id,
                reply,
                final_url,
                content_type,
            } => {
                let result = take_io_value::<Vec<u8>>(result, "blob fetch")
                    .map(|body| FetchResponse {
                        final_url,
                        status: 200,
                        content_type,
                        body,
                    })
                    .map_err(|error| format_file_system_error(&error));
                if let Err(send_error) = reply.send((request_id, result)) {
                    log::error!("failed to send blob fetch response to net: {send_error}");
                }
            }
            ActiveOperation::CopyRecord {
                copy_id,
                reply,
                content_process,
            } => {
                let result = take_io_value::<SerializedRecord>(result, "copy record");
                if let Err(send_error) = reply.send((copy_id, result)) {
                    log::error!(
                        "failed to send file system copy reply for process {} storage key {}: {send_error:?}",
                        content_process,
                        storage_key
                    );
                }
            }
            ActiveOperation::ReleaseEnvironment {
                content_process,
                env,
            } => {
                self.release_environment_for_storage_key(content_process, env, storage_key);
                self.trace_event(storage_key, "ReleaseEnvironment", vec![env.to_string()]);
            }
            ActiveOperation::ReleaseContentProcess { content_process } => {
                self.release_content_process_for_storage_key(content_process, storage_key);
            }
        }
    }

    fn release_environment_for_storage_key(
        &mut self,
        content_process: Uuid,
        env: EventLoopId,
        storage_key: &str,
    ) {
        let read_ids: Vec<FileSystemId> = self
            .reads
            .iter()
            .filter(|(_, state)| {
                state.content_process == content_process
                    && state.env == env
                    && state.storage_key == storage_key
            })
            .map(|(id, _)| *id)
            .collect();
        for id in read_ids {
            if let Some(state) = self.reads.remove(&id) {
                self.release_stream_locks(&state);
            }
        }
        let writable_ids: Vec<FileSystemId> = self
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
        let access_ids: Vec<FileSystemId> = self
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
        let read_ids: Vec<FileSystemId> = self
            .reads
            .iter()
            .filter(|(_, state)| {
                state.content_process == content_process && state.storage_key == storage_key
            })
            .map(|(id, _)| *id)
            .collect();
        for id in read_ids {
            if let Some(state) = self.reads.remove(&id) {
                self.release_stream_locks(&state);
            }
        }
        let writable_ids: Vec<FileSystemId> = self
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
        let access_ids: Vec<FileSystemId> = self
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
        let table_bytes = self.serialize_persisted_table(storage_key, persisted)?;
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
        let table_bytes = self.serialize_persisted_table(storage_key, persisted)?;
        Ok((
            entries,
            paths,
            self.root.clone(),
            storage_key.to_owned(),
            table_bytes,
        ))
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
        self.require_storage_key(storage_key)?;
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
        self.require_storage_key(storage_key)?;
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
        iterator_id: FileSystemId,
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
            self.iterators.remove(&key);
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
}

#[cfg(test)]
mod tests;
