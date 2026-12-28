use std::collections::BTreeMap;
use std::path::PathBuf;

use ipc::SharedBytes;
use ipc_messages::content::EventLoopId;
use ipc_messages::filesystem::{
    FileSystemError, FileSystemHandleKind, FileSystemId, FileSystemReplyTarget, FileSystemRequest,
    FileSystemTask, SerializedBlob, SerializedBlobPart,
};
use uuid::Uuid;

use super::blob_reads::FileReadSpec;
use super::io::FileSystemIoOperation;
use super::locks::lock_state_name;
use super::{
    ActiveOperation, FileSystemManager, FileSystemOperation, LOCK_OPEN, LOCK_SHARED,
    STREAM_CHUNK_SIZE,
};

pub(super) struct PreparedStream {
    segments: Vec<PreparedStreamSegment>,
    entries: Vec<(u64, u64)>,
}

pub(super) enum PreparedStreamSegment {
    Bytes(Vec<u8>),
    File(FileReadSpec),
}

pub(super) struct OpenedStream {
    segments: Vec<OpenedStreamSegment>,
    pub(super) entries: Vec<(u64, u64)>,
}

pub(super) enum OpenedStreamSegment {
    Bytes(Vec<u8>),
    File {
        path: PathBuf,
        file_offset: u64,
        length: u64,
    },
}

pub(super) struct StreamReadSegment {
    start: u64,
    kind: StreamReadSegmentKind,
}

pub(super) enum StreamReadSegmentKind {
    Bytes(Vec<u8>),
    File {
        path: PathBuf,
        file_offset: u64,
        length: u64,
    },
}

impl StreamReadSegment {
    fn length(&self) -> u64 {
        match &self.kind {
            StreamReadSegmentKind::Bytes(data) => data.len() as u64,
            StreamReadSegmentKind::File { length, .. } => *length,
        }
    }
}

pub(super) struct PendingStream {
    pub(super) content_process: Uuid,
    pub(super) env: EventLoopId,
    pub(super) chunk_requests: u64,
    pub(super) canceled: bool,
}

pub(super) struct StreamReadState {
    pub(super) content_process: Uuid,
    pub(super) env: EventLoopId,
    pub(super) storage_key: String,
    pub(super) reply: FileSystemReplyTarget,
    pub(super) segments: Vec<StreamReadSegment>,
    pub(super) position: u64,
    pub(super) total_length: u64,
    pub(super) entry_locks: Vec<(u64, u64)>,
    pub(super) active: bool,
    pending_chunk: Option<StreamChunkPlan>,
    chunk_requests: u64,
}

enum StreamChunkPlanPart {
    Bytes(Vec<u8>),
    File,
}

struct StreamChunkPlan {
    parts: Vec<StreamChunkPlanPart>,
}

/// <https://w3c.github.io/FileAPI/#blob-get-stream>
pub(super) fn open_prepared_stream(
    prepared: PreparedStream,
    opened_files: Vec<(PathBuf, u64, u64)>,
) -> OpenedStream {
    // Step 3: Run the following steps in parallel:
    let mut opened_files = opened_files.into_iter();
    let segments = prepared
        .segments
        .into_iter()
        .map(|segment| match segment {
            PreparedStreamSegment::Bytes(data) => OpenedStreamSegment::Bytes(data),
            PreparedStreamSegment::File(_) => {
                let (path, file_offset, length) = opened_files
                    .next()
                    .expect("opened stream file count matches the plan");
                OpenedStreamSegment::File {
                    path,
                    file_offset,
                    length,
                }
            }
        })
        .collect();
    assert!(
        opened_files.next().is_none(),
        "opened stream file count matches the plan"
    );
    OpenedStream {
        segments,
        entries: prepared.entries,
    }
}

fn assemble_stream_chunk(
    plan: StreamChunkPlan,
    file_ranges: Vec<Vec<u8>>,
) -> Result<Vec<u8>, FileSystemError> {
    let mut bytes = Vec::new();
    let mut file_ranges = file_ranges.into_iter();
    for part in plan.parts {
        match part {
            StreamChunkPlanPart::Bytes(data) => bytes.extend_from_slice(&data),
            StreamChunkPlanPart::File => {
                let data = file_ranges
                    .next()
                    .expect("stream chunk file range is present");
                bytes.extend_from_slice(&data);
            }
        }
    }
    assert!(
        file_ranges.next().is_none(),
        "stream chunk file range count matches the plan"
    );
    Ok(bytes)
}

impl FileSystemManager {
    /// <https://w3c.github.io/FileAPI/#blob-get-stream>
    #[allow(clippy::too_many_arguments)]
    pub(super) fn get_stream(
        &mut self,
        storage_key: &str,
        operation_id: u64,
        content_process: Uuid,
        env: EventLoopId,
        request_storage_key: String,
        stream_id: FileSystemId,
        blob: SerializedBlob,
        reply: FileSystemReplyTarget,
    ) -> Option<ActiveOperation> {
        if self.take_canceled_pending_stream(content_process, env, stream_id) {
            return None;
        }
        self.trace_start(storage_key, env);
        let reference_entry = blob.byte_sequence.iter().find_map(|part| match part {
            SerializedBlobPart::File { snapshot_state, .. } => Some(snapshot_state.entry),
            SerializedBlobPart::Bytes(_) => None,
        });
        // Step 3: Run the following steps in parallel:
        let prepared = self.prepare_stream(content_process, &request_storage_key, &blob);
        match prepared {
            Ok(prepared_stream) => {
                let file_specs: Vec<FileReadSpec> = prepared_stream
                    .segments
                    .iter()
                    .filter_map(|segment| match segment {
                        PreparedStreamSegment::Bytes(_) => None,
                        PreparedStreamSegment::File(spec) => Some(spec.clone()),
                    })
                    .collect();
                self.submit_operation_io(
                    storage_key,
                    operation_id,
                    FileSystemIoOperation::InspectFileRanges { specs: file_specs },
                );
                Some(ActiveOperation::GetStream {
                    env,
                    content_process,
                    request_storage_key,
                    stream_id,
                    reply,
                    reference_entry,
                    prepared: prepared_stream,
                })
            }
            Err(error) => {
                self.pending_streams.remove(&stream_id);
                self.trace_event(storage_key, "GetStreamSteps", vec![env.to_string()]);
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
                None
            }
        }
    }

    /// <https://w3c.github.io/FileAPI/#blob-get-stream>
    pub(super) fn prepare_stream(
        &self,
        content_process: Uuid,
        storage_key: &str,
        blob: &SerializedBlob,
    ) -> Result<PreparedStream, FileSystemError> {
        // Step 3: Run the following steps in parallel:
        if !self.storage_key_is_authorized(content_process, storage_key) {
            return Err(FileSystemError::new(
                "SecurityError",
                "the storage key is not authorized",
            ));
        }
        self.require_storage_key(storage_key)?;
        let mut segments = Vec::with_capacity(blob.byte_sequence.len());
        let mut entries = BTreeMap::new();
        for part in &blob.byte_sequence {
            match part {
                SerializedBlobPart::Bytes(data) => {
                    segments.push(PreparedStreamSegment::Bytes(data.clone()));
                }
                SerializedBlobPart::File {
                    snapshot_state,
                    offset,
                    length,
                } => {
                    if let Some(entry) = self.entries.get(&snapshot_state.entry)
                        && !matches!(entry.lock, LOCK_OPEN | LOCK_SHARED)
                    {
                        return Err(FileSystemError::new(
                            "NotReadableError",
                            "the file is locked",
                        ));
                    }
                    let spec = self.reference_read_spec(
                        content_process,
                        storage_key,
                        snapshot_state,
                        *offset,
                        *length,
                    )?;
                    entries.insert(snapshot_state.entry, snapshot_state.version);
                    segments.push(PreparedStreamSegment::File(spec));
                }
            }
        }
        Ok(PreparedStream {
            segments,
            entries: entries.into_iter().collect(),
        })
    }

    /// <https://w3c.github.io/FileAPI/#blob-get-stream>
    pub(super) fn begin_stream_read(
        &mut self,
        content_process: Uuid,
        env: EventLoopId,
        storage_key: String,
        stream_id: FileSystemId,
        reply: FileSystemReplyTarget,
        opened: OpenedStream,
    ) -> Result<(), FileSystemError> {
        // Step 3.1: While not all bytes of blob have been read:
        let pending = self.pending_streams.remove(&stream_id);
        let chunk_requests = match pending {
            Some(pending) if pending.content_process == content_process && pending.env == env => {
                if pending.canceled {
                    return Ok(());
                }
                pending.chunk_requests
            }
            Some(_) => 0,
            None => 0,
        };
        let mut taken = Vec::new();
        for (entry_id, _) in &opened.entries {
            if !self.file_entry_lock_take(*entry_id, false) {
                for taken_id in taken {
                    self.file_entry_lock_release(taken_id);
                }
                return Err(FileSystemError::new(
                    "NotReadableError",
                    "the file is locked",
                ));
            }
            taken.push(*entry_id);
        }
        let mut segments = Vec::new();
        let mut start = 0u64;
        for segment in opened.segments {
            let (kind, length) = match segment {
                OpenedStreamSegment::Bytes(data) => {
                    let length = data.len() as u64;
                    (StreamReadSegmentKind::Bytes(data), length)
                }
                OpenedStreamSegment::File {
                    path,
                    file_offset,
                    length,
                } => (
                    StreamReadSegmentKind::File {
                        path,
                        file_offset,
                        length,
                    },
                    length,
                ),
            };
            segments.push(StreamReadSegment { start, kind });
            start += length;
        }
        let total_length = start;
        self.reads.insert(
            stream_id,
            StreamReadState {
                content_process,
                env,
                storage_key,
                reply,
                segments,
                position: 0,
                total_length,
                entry_locks: opened.entries,
                active: true,
                pending_chunk: None,
                chunk_requests,
            },
        );
        if total_length == 0 {
            self.close_stream_read(stream_id);
        } else if chunk_requests > 0 {
            self.schedule_stream_chunk(stream_id);
        }
        Ok(())
    }

    fn stream_read_lock_state(&self, state: &StreamReadState) -> &'static str {
        match state.entry_locks.first() {
            Some((entry_id, _)) => self
                .entries
                .get(entry_id)
                .map(|entry| lock_state_name(entry.lock))
                .unwrap_or("open"),
            None => "open",
        }
    }

    fn stream_read_matches(&self, state: &StreamReadState) -> bool {
        state.active
            && state.entry_locks.iter().all(|(entry_id, version)| {
                self.entries.get(entry_id).is_some_and(|entry| {
                    entry.present
                        && entry.kind == FileSystemHandleKind::File
                        && entry.version == *version
                })
            })
    }

    /// <https://w3c.github.io/FileAPI/#blob-get-stream>
    fn stream_chunk_plan(
        state: &StreamReadState,
    ) -> Result<(StreamChunkPlan, Vec<FileReadSpec>), FileSystemError> {
        // Step 3.1.1: Let bytes be the byte sequence that results from reading a chunk from blob, or failure if a chunk cannot be read.
        let chunk_start = state.position;
        let chunk_end = chunk_start
            .saturating_add(STREAM_CHUNK_SIZE as u64)
            .min(state.total_length);
        let mut parts = Vec::new();
        let mut file_specs = Vec::new();
        for segment in &state.segments {
            let segment_end = segment.start.saturating_add(segment.length());
            if segment_end <= chunk_start || segment.start >= chunk_end {
                continue;
            }
            let overlap_start = chunk_start.max(segment.start);
            let overlap_end = chunk_end.min(segment_end);
            let length = overlap_end.saturating_sub(overlap_start);
            if length == 0 {
                continue;
            }
            let local = overlap_start - segment.start;
            match &segment.kind {
                StreamReadSegmentKind::Bytes(data) => {
                    let start = local as usize;
                    let end = start + length as usize;
                    parts.push(StreamChunkPlanPart::Bytes(data[start..end].to_vec()));
                }
                StreamReadSegmentKind::File {
                    path, file_offset, ..
                } => {
                    parts.push(StreamChunkPlanPart::File);
                    file_specs.push(FileReadSpec {
                        path: path.clone(),
                        offset: file_offset + local,
                        length,
                    });
                }
            }
        }
        if parts.is_empty() && chunk_start < chunk_end {
            return Err(FileSystemError::new(
                "NotReadableError",
                "the streamed byte sequence is inconsistent",
            ));
        }
        Ok((StreamChunkPlan { parts }, file_specs))
    }

    /// <https://w3c.github.io/FileAPI/#blob-get-stream>
    pub(super) fn schedule_stream_chunk(&mut self, stream_id: FileSystemId) {
        // Step 3.1: While not all bytes of blob have been read:
        loop {
            let planned = {
                let Some(state) = self.reads.get_mut(&stream_id) else {
                    return;
                };
                if !state.active || state.pending_chunk.is_some() || state.chunk_requests == 0 {
                    return;
                }
                state.chunk_requests -= 1;
                Self::stream_chunk_plan(state)
            };
            match planned {
                Ok((plan, file_specs)) => {
                    if let Some(state) = self.reads.get_mut(&stream_id) {
                        state.pending_chunk = Some(plan);
                    }
                    if file_specs.is_empty() {
                        self.complete_stream_chunk(stream_id, Ok(Vec::new()));
                    } else {
                        self.submit_stream_io(
                            stream_id,
                            FileSystemIoOperation::ReadExactFileRanges { specs: file_specs },
                        );
                        return;
                    }
                }
                Err(error) => {
                    self.fail_stream_read(stream_id, error);
                    return;
                }
            }
        }
    }

    /// <https://w3c.github.io/FileAPI/#blob-get-stream>
    pub(super) fn complete_stream_chunk(
        &mut self,
        stream_id: FileSystemId,
        result: Result<Vec<Vec<u8>>, FileSystemError>,
    ) {
        // Step 3.1.2: Queue a global task on the file reading task source given blob’s relevant global object to perform the following steps:
        let Some(state) = self.reads.get(&stream_id) else {
            return;
        };
        let matches = self.stream_read_matches(state);
        if !matches || result.is_err() {
            let error = match result {
                Err(error) => error,
                Ok(_) => {
                    FileSystemError::new("NotReadableError", "the file changed or was removed")
                }
            };
            self.fail_stream_read(stream_id, error);
            return;
        }
        let file_ranges = result.expect("stream chunk result is ok");
        let plan = self
            .reads
            .get_mut(&stream_id)
            .and_then(|state| state.pending_chunk.take())
            .expect("stream chunk plan exists");
        let bytes = match assemble_stream_chunk(plan, file_ranges) {
            Ok(bytes) => bytes,
            Err(error) => {
                self.fail_stream_read(stream_id, error);
                return;
            }
        };
        if bytes.is_empty() {
            self.fail_stream_read(
                stream_id,
                FileSystemError::new("NotReadableError", "the stream ended early"),
            );
            return;
        }
        let (key, env, lock_state, position, total_length, reply) = {
            let state = self
                .reads
                .get(&stream_id)
                .expect("stream read state exists");
            (
                state.storage_key.clone(),
                state.env,
                self.stream_read_lock_state(state),
                state.position,
                state.total_length,
                state.reply.clone(),
            )
        };
        let new_position = position.saturating_add(bytes.len() as u64);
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
                result: Ok(SharedBytes::from_vec(bytes)),
            },
        );
        if new_position >= total_length {
            self.close_stream_read(stream_id);
        } else if let Some(state) = self.reads.get_mut(&stream_id) {
            state.position = new_position;
        }
    }

    pub(super) fn release_stream_locks(&mut self, state: &StreamReadState) {
        for (entry_id, _) in &state.entry_locks {
            self.file_entry_lock_release(*entry_id);
        }
    }

    /// <https://w3c.github.io/FileAPI/#blob-get-stream>
    fn close_stream_read(&mut self, stream_id: FileSystemId) {
        // Step 3.1: While not all bytes of blob have been read:
        let Some(state) = self.reads.get(&stream_id) else {
            return;
        };
        let key = state.storage_key.clone();
        let env = state.env;
        let lock_state = self.stream_read_lock_state(state);
        self.trace_event(
            &key,
            "ReadChunk",
            vec![
                env.to_string(),
                stream_id.to_string(),
                lock_state.to_owned(),
            ],
        );
        let state = self
            .reads
            .remove(&stream_id)
            .expect("stream read state exists");
        self.release_stream_locks(&state);
        self.send_task(&state.reply, FileSystemTask::StreamClose { stream_id });
    }

    /// <https://w3c.github.io/FileAPI/#blob-get-stream>
    fn fail_stream_read(&mut self, stream_id: FileSystemId, error: FileSystemError) {
        // Step 3.1.2.1: If bytes is failure, then error stream with a failure reason and abort these steps.
        let Some(state) = self.reads.get(&stream_id) else {
            return;
        };
        let key = state.storage_key.clone();
        let env = state.env;
        let lock_state = self.stream_read_lock_state(state);
        self.trace_event(
            &key,
            "ReadChunk",
            vec![
                env.to_string(),
                stream_id.to_string(),
                lock_state.to_owned(),
            ],
        );
        let state = self
            .reads
            .remove(&stream_id)
            .expect("stream read state exists");
        self.release_stream_locks(&state);
        self.send_task(
            &state.reply,
            FileSystemTask::StreamChunk {
                stream_id,
                result: Err(error),
            },
        );
    }

    pub(super) fn request_stream_chunk(
        &mut self,
        content_process: Uuid,
        env: EventLoopId,
        stream_id: FileSystemId,
    ) {
        if let Some(state) = self.reads.get_mut(&stream_id) {
            if state.content_process != content_process || state.env != env {
                return;
            }
            state.chunk_requests = state.chunk_requests.saturating_add(1);
            self.schedule_stream_chunk(stream_id);
            return;
        }
        if let Some(pending) = self.pending_streams.get_mut(&stream_id) {
            if pending.content_process != content_process || pending.env != env {
                return;
            }
            if !pending.canceled {
                pending.chunk_requests = pending.chunk_requests.saturating_add(1);
            }
            return;
        }
        if !self.has_pending_get_stream(content_process, env, stream_id) {
            return;
        }
        self.pending_streams.insert(
            stream_id,
            PendingStream {
                content_process,
                env,
                chunk_requests: 1,
                canceled: false,
            },
        );
    }

    fn has_pending_get_stream(
        &self,
        content_process: Uuid,
        env: EventLoopId,
        stream_id: FileSystemId,
    ) -> bool {
        let matches = |request: &FileSystemRequest| match request {
            FileSystemRequest::GetStream {
                content_process: request_process,
                env: request_env,
                stream_id: request_stream_id,
                ..
            } => {
                *request_process == content_process
                    && *request_env == env
                    && *request_stream_id == stream_id
            }
            _ => false,
        };
        if self
            .blocked_requests
            .iter()
            .any(|pending| matches(&pending.request))
        {
            return true;
        }
        self.storage_key_queues.values().any(|queue| {
            if let Some(ActiveOperation::GetStream {
                content_process: active_process,
                env: active_env,
                stream_id: active_stream_id,
                ..
            }) = &queue.active_operation
                && *active_process == content_process
                && *active_env == env
                && *active_stream_id == stream_id
            {
                return true;
            }
            queue
                .queue
                .iter()
                .any(|queued| match queued.operation.as_ref() {
                    Some(FileSystemOperation::Request(request)) => matches(request),
                    _ => false,
                })
        })
    }

    pub(super) fn take_canceled_pending_stream(
        &mut self,
        content_process: Uuid,
        env: EventLoopId,
        stream_id: FileSystemId,
    ) -> bool {
        let canceled = self.pending_streams.get(&stream_id).is_some_and(|pending| {
            pending.content_process == content_process && pending.env == env && pending.canceled
        });
        if canceled {
            self.pending_streams.remove(&stream_id);
        }
        canceled
    }

    /// Cancels an active or pending blob read when the readable stream is canceled.
    pub(super) fn cancel_stream(
        &mut self,
        content_process: Uuid,
        env: EventLoopId,
        stream_id: FileSystemId,
    ) {
        if let Some(state) = self.reads.get(&stream_id) {
            if state.content_process != content_process || state.env != env {
                return;
            }
            let key = state.storage_key.clone();
            self.trace_event(
                &key,
                "CancelStream",
                vec![env.to_string(), stream_id.to_string()],
            );
            let state = self
                .reads
                .remove(&stream_id)
                .expect("stream read state exists");
            self.begin_touched();
            self.release_stream_locks(&state);
            self.assert_invariants();
            return;
        }
        if !self.has_pending_get_stream(content_process, env, stream_id) {
            return;
        }
        let pending = self
            .pending_streams
            .entry(stream_id)
            .or_insert(PendingStream {
                content_process,
                env,
                chunk_requests: 0,
                canceled: false,
            });
        if pending.content_process == content_process && pending.env == env {
            pending.canceled = true;
            pending.chunk_requests = 0;
        }
    }
}
