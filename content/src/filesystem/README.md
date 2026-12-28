# content/src/filesystem — File System Standard

Implements the script-handle side of <https://fs.spec.whatwg.org/>.  Handles
hold a net-signed locator (kind, root and path); `kind` and `name` are read
from it, and every request sends the signed copy back to net, which verifies
the signature before locating the entry.  Stream, access handle and iterator
ids carry a UUID scope plus a local sequence number; net checks the caller's
process, environment and storage key on every request, so an id from another
process or realm is rejected and cannot address its state.

`realm.rs` keeps per-realm pendings keyed by a call id: promise resolvers,
Blob byte streams, and FileReader reads.  Each script method creates its
promise with `create_file_system_promise`, builds its request from
`file_system_realm_info`, and sends it through `dispatch_file_system_call`,
which registers the promise on success or rejects it on a send error; promise
creation stays separate from queuing the parallel steps.  A `Command::FileSystemTask` queues
one `Task::RunFileSystem`; net never settles a promise except through that
task.  A Blob stream's pull algorithm and the Blob-bytes/FileReader consumers
send `ReadStreamChunk` for each next chunk; a `StreamChunk` task appends one
chunk to a Blob stream, Blob-bytes promise or FileReader read; a
`StreamClose` task closes the stream or settles the accumulated bytes, and a
`StreamChunk` error errors the stream or rejects the read.  While net reads a
file entry it holds a shared lock on that entry until the last chunk, error,
cancellation or environment release.  Cancelling a Blob stream sends
`CancelStream` to net to drop the read or pending get-stream request and
release its locks.

`FileSystemWritableFileStream` is a `WritableStream` platform object with this
interface's prototype and native streams sink algorithms
(`WriteAlgorithm::FileSystemWritable` and friends); its `write`/`seek`/
`truncate` methods go through a writer as the standard requires, and all
stream state lives in the Streams implementation.  Trace tokens for written
bytes are computed only when a trace sender is installed.

Each realm gets a file system environment id distinct from its event loop id,
so destroying one document releases only that document's locks.  Locks are
released when the writable stream closes, aborts or fails, when an access
handle closes, and on document destroy or worker exit: content sends
`ReleaseEnvironment` with that environment id; the user agent sends
`ReleaseContentProcess` to net when a content process exits.  Net's
per-request assertions name the `FileSystem.tla` invariants
(`LocksMatchHolders`, `LockedEntriesArePresent`,
`ContentsChangeUnderALock`).

## Remaining work

- Directory iteration order is sorted by name rather than filesystem order;
  the standard leaves the order implementation-defined.
