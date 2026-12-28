use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Seek, SeekFrom};

use ipc::SharedBytes;
use ipc_messages::content::EventLoopId;
use ipc_messages::filesystem::{
    FileSystemError, FileSystemHandleKind, FileSystemId, FileSystemReplyTarget, FileSystemTask,
    SerializedBlob, SerializedBlobPart,
};
use uuid::Uuid;

use super::blob_reads::{FileReadSpec, open_reference_file};
use super::locks::lock_state_name;
use super::{
    FileSystemEffect, FileSystemJob, FileSystemJobRun, FileSystemManager, LOCK_OPEN, LOCK_SHARED,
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
        file: fs::File,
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
        file: fs::File,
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
}

pub(super) enum StreamReadPart {
    Bytes(Vec<u8>),
    File {
        file: fs::File,
        start: u64,
        length: u64,
    },
}

pub(super) fn open_prepared_stream(
    prepared: PreparedStream,
) -> Result<OpenedStream, FileSystemError> {
    let mut segments = Vec::with_capacity(prepared.segments.len());
    for segment in prepared.segments {
        match segment {
            PreparedStreamSegment::Bytes(data) => {
                segments.push(OpenedStreamSegment::Bytes(data));
            }
            PreparedStreamSegment::File(spec) => {
                let (file, file_offset, length) = open_reference_file(&spec)?;
                segments.push(OpenedStreamSegment::File {
                    file,
                    file_offset,
                    length,
                });
            }
        }
    }
    Ok(OpenedStream {
        segments,
        entries: prepared.entries,
    })
}

fn read_stream_parts(parts: Vec<StreamReadPart>) -> Result<Vec<u8>, FileSystemError> {
    let mut bytes = Vec::new();
    for part in parts {
        match part {
            StreamReadPart::Bytes(data) => bytes.extend_from_slice(&data),
            StreamReadPart::File {
                mut file,
                start,
                length,
            } => {
                if length == 0 {
                    continue;
                }
                file.seek(SeekFrom::Start(start)).map_err(|error| {
                    FileSystemError::new("NotReadableError", &error.to_string())
                })?;
                let mut remaining = length;
                let mut buffer = [0u8; STREAM_CHUNK_SIZE];
                while remaining > 0 {
                    let want = remaining.min(STREAM_CHUNK_SIZE as u64) as usize;
                    let read = file.read(&mut buffer[..want]).map_err(|error| {
                        FileSystemError::new("NotReadableError", &error.to_string())
                    })?;
                    if read == 0 {
                        return Err(FileSystemError::new(
                            "NotReadableError",
                            "the file ended before its streamed range",
                        ));
                    }
                    bytes.extend_from_slice(&buffer[..read]);
                    remaining -= read as u64;
                }
            }
        }
    }
    Ok(bytes)
}

impl FileSystemManager {
    pub(super) fn prepare_stream(
        &self,
        content_process: Uuid,
        storage_key: &str,
        blob: &SerializedBlob,
    ) -> Result<PreparedStream, FileSystemError> {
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

    pub(super) fn begin_stream_read(
        &mut self,
        content_process: Uuid,
        env: EventLoopId,
        storage_key: String,
        stream_id: FileSystemId,
        reply: FileSystemReplyTarget,
        opened: OpenedStream,
    ) -> Result<(), FileSystemError> {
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
                    file,
                    file_offset,
                    length,
                } => (
                    StreamReadSegmentKind::File {
                        file,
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
            },
        );
        if total_length == 0 {
            self.close_stream_read(stream_id);
        } else {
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

    fn stream_chunk_parts(state: &StreamReadState) -> Result<Vec<StreamReadPart>, FileSystemError> {
        let chunk_start = state.position;
        let chunk_end = chunk_start
            .saturating_add(STREAM_CHUNK_SIZE as u64)
            .min(state.total_length);
        let mut parts = Vec::new();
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
                    parts.push(StreamReadPart::Bytes(data[start..end].to_vec()));
                }
                StreamReadSegmentKind::File {
                    file, file_offset, ..
                } => {
                    let file = file.try_clone().map_err(|error| {
                        FileSystemError::new(
                            "NotReadableError",
                            &format!("failed to open the streamed file: {error}"),
                        )
                    })?;
                    parts.push(StreamReadPart::File {
                        file,
                        start: file_offset + local,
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
        Ok(parts)
    }

    fn schedule_stream_chunk(&mut self, stream_id: FileSystemId) {
        let Some(state) = self.reads.get(&stream_id) else {
            return;
        };
        if !state.active {
            return;
        }
        let key = state.storage_key.clone();
        let parts = Self::stream_chunk_parts(state);
        match parts {
            Ok(parts) if !parts.is_empty() => {
                let panic_effect: FileSystemEffect = Box::new(move |manager| {
                    manager.fail_stream_read(
                        stream_id,
                        FileSystemError::new(
                            "UnknownError",
                            "the file system stream read worker panicked",
                        ),
                    );
                });
                let run: FileSystemJobRun = Box::new(move || {
                    let result = read_stream_parts(parts);
                    Box::new(move |manager| manager.complete_stream_chunk(stream_id, result))
                });
                self.pool.submit(FileSystemJob {
                    storage_key: key,
                    operation_id: None,
                    run,
                    panic_effect,
                });
            }
            Ok(_) => self.close_stream_read(stream_id),
            Err(error) => self.fail_stream_read(stream_id, error),
        }
    }

    fn complete_stream_chunk(
        &mut self,
        stream_id: FileSystemId,
        result: Result<Vec<u8>, FileSystemError>,
    ) {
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
        let bytes = result.expect("stream chunk result is ok");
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
        } else {
            if let Some(state) = self.reads.get_mut(&stream_id) {
                state.position = new_position;
            }
            self.schedule_stream_chunk(stream_id);
        }
    }

    pub(super) fn release_stream_locks(&mut self, state: &StreamReadState) {
        for (entry_id, _) in &state.entry_locks {
            self.file_entry_lock_release(*entry_id);
        }
    }

    fn close_stream_read(&mut self, stream_id: FileSystemId) {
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

    fn fail_stream_read(&mut self, stream_id: FileSystemId, error: FileSystemError) {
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

    pub(super) fn cancel_stream(
        &mut self,
        content_process: Uuid,
        env: EventLoopId,
        stream_id: FileSystemId,
    ) {
        let Some(state) = self.reads.get(&stream_id) else {
            return;
        };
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
    }
}
