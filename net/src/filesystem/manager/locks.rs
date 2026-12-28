use std::mem::take;

use ipc_messages::filesystem::FileSystemHandleKind;

use super::{FileSystemManager, LOCK_EXCLUSIVE, LOCK_OPEN, LOCK_SHARED};

pub(super) fn lock_state_name(lock: u8) -> &'static str {
    match lock {
        LOCK_OPEN => "open",
        LOCK_SHARED => "taken-shared",
        LOCK_EXCLUSIVE => "taken-exclusive",
        _ => "invalid",
    }
}

impl FileSystemManager {
    pub(super) fn descendant_locked(&self, entry_id: u64) -> bool {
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
    pub(super) fn file_entry_lock_take(&mut self, entry_id: u64, exclusive: bool) -> bool {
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
    pub(super) fn file_entry_lock_release(&mut self, entry_id: u64) {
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

    pub(super) fn assert_invariants(&mut self) {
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
                let open_reads = self
                    .reads
                    .values()
                    .filter(|state| {
                        state.active && state.entry_locks.iter().any(|(id, _)| *id == entry_id)
                    })
                    .count();
                assert!(
                    open_writables == 0 && open_accesses == 0 && open_reads == 0,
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
            let open_reads = self
                .reads
                .values()
                .filter(|state| {
                    state.active && state.entry_locks.iter().any(|(id, _)| *id == entry_id)
                })
                .count() as u32;
            match entry.lock {
                LOCK_OPEN => assert!(
                    open_writables == 0 && open_accesses == 0 && open_reads == 0,
                    "LocksMatchHolders: open entry {entry_id} has holders"
                ),
                LOCK_SHARED => assert!(
                    open_accesses == 0
                        && open_writables + open_reads == entry.shared_count
                        && entry.shared_count > 0,
                    "LocksMatchHolders: shared lock count does not match holders on entry {entry_id}"
                ),
                LOCK_EXCLUSIVE => assert!(
                    open_writables == 0 && open_accesses == 1 && open_reads == 0,
                    "LocksMatchHolders: exclusive lock does not match its holder on entry {entry_id}"
                ),
                other => panic!("TypeOK: invalid lock state {other} on entry {entry_id}"),
            }
        }
    }
}
