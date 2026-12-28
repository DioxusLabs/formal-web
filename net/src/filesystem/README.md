# net/src/filesystem — File System queue

Runs the parallel state of <https://fs.spec.whatwg.org/> on one manager thread
(`manager.rs`).  The manager keeps one file system queue per storage key and
runs every operation's state-machine transitions on its own thread; the
worker pool executes only actual file I/O.  `manager/io.rs` defines the
worker jobs as explicit filesystem operations and returns typed results on the
completion channel; all branching, state updates, lock changes and replies
stay on the manager thread.  A blob read's loop (deciding the next chunk,
reading in-memory bytes, queueing the content task, advancing the cursor and
marking the read finished) is manager state in `manager/streams.rs`; only
reading the file-backed byte ranges is submitted to the worker pool.  A request stays at the head of its
key's queue until its disk work returns, and operations that need no disk work
complete synchronously on the manager thread.  Different storage keys have
independent queues and can run their disk work in parallel.  Entries are
addressed by a net-signed locator (kind, root, path) and by a signed file
reference (entry id, version).

The signing key is generated from the OS random generator and written
atomically with owner-only permissions to
`<storage-root>/filesystem/signing-key`; locators and file references are
signed with HMAC-SHA256 under separate labels.  A file reference also covers
the entry's storage key and a random per-run value, and reading it checks that
the entry's storage key equals the caller's storage key and is authorized for
the caller.  Locators persist across restarts; file references do not survive
a net restart.

Each storage key gets a directory under `<storage-root>/filesystem/<hash>`
holding `table.json` (entry ids, web-visible names, kinds, versions and
timestamps) and `files/<entry-id>` for file bytes.  Entry ids are allocated
from a persisted global counter, never reused, and stable across restarts, so
web-visible names live only in the table and two names differing only in case
never share a disk file on a case-insensitive filesystem.  File sizes are
capped until storage quotas exist.  A missing `table.json` creates a fresh
root; any other read or parse failure fails the storage-key load and refuses
later requests for that key instead of replacing the table.  Table writes
write and sync a temporary file before renaming it, and a failed table write
fails the operation.  Removal persists the table before deleting entry files so
a crash leaves orphan files rather than entries without data; removed entries
are deleted from the manager's maps, and an exhausted directory iterator is
removed from its map when it yields its last result.

Entry locks are open, taken-shared with a count, or taken-exclusive.
Writable streams keep their buffer in a swap file under
`<storage-root>/filesystem/swap`; stale swap files are removed when net
starts, writes and truncates update the swap file in place, and closing syncs
and atomically renames the swap file over the entry and increments its version
in memory even when the table write after the rename fails.
Sync access handles use the same entry bytes through the entry's exclusive lock
and reply over the per-request synchronous IPC channel; writes and truncates
update the entry's version and timestamp in memory and `flush()` and `close()`
sync the file and write the entry table, so a crash before either leaves stale
metadata on disk.  Stream, access and iterator ids carry the owning content
process or realm UUID as their scope, so a sequential local id cannot address
another process's or realm's record.

`get stream` takes a shared lock on each referenced file entry when the queue
head runs, then reads the blob off the key queue one bounded chunk per
content request (`ReadStreamChunk`) and sends each chunk as a stream chunk
task, followed by a close task (or an error task when the entry changed, was
removed, or became unreadable).  The lock is held until the last chunk, error,
cancellation (`CancelStream`), or environment release, and each `ReadChunk`
trace event records the entry's lock state for model validation.  File copies — both writing a referenced `File` into a writable
stream and copying a referenced blob for Indexed Database storage — run on the
file system pool in bounded chunks while their operation holds the key queue.
The Indexed Database copy is asynchronous: content sends the copy command
before the put's execute request, and the Indexed Database manager holds the
operation until the copy result arrives.  A `blob:` URL fetch's referenced
bytes are read on the file system pool; the fetch stays pending and the reply
is sent on the fetch reply channel.

### Content-ordered Indexed Database copies

A read or a copy of a `FileReference` checks the entry's version against the
reference's snapshot state and fails with `NotReadableError` when they differ;
that check is what keeps a stale reference from returning changed bytes.

A put whose record references file bytes needs the copy to run before any file
system request content issues after the put.  Content detects the file
reference while it serializes the record and sends `Request::CopyIdbRecord`
(the record and its execute request's `(factory, request)` id) to net before
sending the Indexed Database `ExecuteRequest`; the execute request that needs
the copy is marked `pending_copy = true` and carries a placeholder value.  The
net main loop
routes the copy command to this manager in arrival order, so the copy joins the
storage key queue exactly where content issued it: earlier file system requests
run before it and later ones run after it, with no ordering state in the main
loop or either manager.

The copy runs like any other storage key operation (`CopyRecord`), and its
completion carries the `(factory, request)` id to the Indexed Database manager.
That manager pairs the result with the execute request in whichever order they
arrive: an execute request that arrives first waits in
`pending_copy_requests`, and a copy result that arrives first waits in
`completed_copies`; a request whose transaction was dropped or ended before
the result arrives records the id in `dropped_copy_requests` so the late
result is discarded.  The pair is modelled by
`verification/tla_specs/FileSystemCopy.tla`; see `verification/README.md`
("FileSystemCopy scope") for the model.

The user agent sends `ReleaseContentProcess` when a content process exits, so
net releases the locks and jobs of every environment in that process.
`assert_invariants` checks only the entries an operation completion touched and
names the `FileSystem.tla` invariants `LocksMatchHolders`,
`LockedEntriesArePresent`, and `ContentsChangeUnderALock`; queue completions
assert `QueuesWellFormed`, and closed stream and access records are removed
from the manager maps instead of accumulating.

`FileSystemCopyHandle` is a second handle to the manager's command channel.
The net main loop uses it to copy the file-referenced parts of a record before
storing the record; in-memory byte-sequence parts move through untouched, a
missing or changed reference turns the put into an `IdbOperation::Fail` with
that error, and a value with no file reference is not copied or cloned.

## Remaining work

- Storage quotas and eviction are not implemented; file sizes are capped at
  64 MiB.
- Directory iteration snapshots the children when an iterator is first used,
  so entries created later during the same iteration are not visited.
- Metadata work grows with the number of entries: create, remove, close,
  sync access flush and close scan the manager's entries for the storage key
  and rewrite the key's whole persisted table.  Creating many files therefore
  costs quadratic time and blocks other requests on the same key; an index or
  per-entry metadata writes would avoid the scan and full-table rewrite.
- The network side consults the file manager only for `Request::BlobFetch`,
  which content sends after resolving a blob URL.  `Request::NavigationFetch`
  bypasses the blob URL owner and the file manager, so a navigation to a
  `blob:` URL whose bytes are in memory in content cannot be served; this needs
  a content lookup plus a lease that keeps the blob alive across the
  asynchronous fetch.
