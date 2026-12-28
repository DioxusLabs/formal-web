use std::collections::HashMap;
use std::fs;
use std::io::{self, ErrorKind, Write};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use ipc_messages::filesystem::{FileSystemError, FileSystemHandleKind};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{Entry, FileSystemJobRun, FileSystemManager, LOCK_OPEN};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct PersistedEntry {
    pub(super) id: u64,
    pub(super) parent: Option<u64>,
    pub(super) name: String,
    pub(super) kind: FileSystemHandleKind,
    pub(super) version: u64,
    pub(super) last_modified_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedTable {
    next_entry_id: u64,
    entries: Vec<PersistedEntry>,
}

pub(super) fn clear_swap_directory(root: &Path) {
    let swap_directory = root.join("filesystem").join("swap");
    let entries = match fs::read_dir(&swap_directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return,
        Err(error) => {
            log::error!("failed to read file system swap directory: {error}");
            return;
        }
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                log::error!("failed to read file system swap directory entry: {error}");
                continue;
            }
        };
        let path = entry.path();
        let result = if path.is_dir() {
            fs::remove_dir_all(&path)
        } else {
            fs::remove_file(&path)
        };
        if let Err(error) = result {
            log::error!("failed to remove stale file system swap file: {error}");
        }
    }
}

pub(super) fn random_bytes<const N: usize>() -> [u8; N] {
    let mut bytes = [0u8; N];
    if let Err(error) = getrandom::getrandom(&mut bytes) {
        panic!("failed to obtain OS randomness for the file system key: {error}");
    }
    bytes
}

pub(super) fn load_or_create_signing_key(root: &Path) -> [u8; 32] {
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

pub(super) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

pub(super) fn storage_key_directory(root: &Path, storage_key: &str) -> PathBuf {
    let mut hasher = Sha256::new();
    hasher.update(storage_key.as_bytes());
    let digest = hasher.finalize();
    let name: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    root.join("filesystem").join(name)
}

pub(super) fn write_storage_table(
    root: &Path,
    storage_key: &str,
    bytes: &[u8],
) -> Result<(), FileSystemError> {
    let directory = storage_key_directory(root, storage_key);
    fs::create_dir_all(&directory).map_err(|error| {
        FileSystemError::new(
            "UnknownError",
            &format!("failed to create file system storage directory: {error}"),
        )
    })?;
    let path = directory.join("table.json");
    let temporary = directory.join(format!(".table.{}.tmp", Uuid::new_v4()));
    let result = (|| -> io::Result<()> {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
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
        return Err(FileSystemError::new(
            "UnknownError",
            &format!("failed to store file system entry table: {error}"),
        ));
    }
    Ok(())
}

pub(super) fn write_next_entry_id_at_least(
    root: &Path,
    next_entry_id: u64,
) -> Result<(), FileSystemError> {
    let path = root.join("filesystem").join("next-entry-id");
    let Some(directory) = path.parent() else {
        return Ok(());
    };
    fs::create_dir_all(directory).map_err(|error| {
        FileSystemError::new(
            "UnknownError",
            &format!("failed to create file system directory: {error}"),
        )
    })?;
    let existing = match fs::read_to_string(&path) {
        Ok(text) => text.trim().parse::<u64>().map_err(|error| {
            FileSystemError::new(
                "UnknownError",
                &format!("failed to parse file system next entry id: {error}"),
            )
        })?,
        Err(error) if error.kind() == ErrorKind::NotFound => 1,
        Err(error) => {
            return Err(FileSystemError::new(
                "UnknownError",
                &format!("failed to read file system next entry id: {error}"),
            ));
        }
    };
    let value = existing.max(next_entry_id);
    let temporary = directory.join(format!(".next-entry-id.{}.tmp", Uuid::new_v4()));
    let result = (|| -> io::Result<()> {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(value.to_string().as_bytes())?;
        file.sync_all()?;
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
        return Err(FileSystemError::new(
            "UnknownError",
            &format!("failed to store file system next entry id: {error}"),
        ));
    }
    Ok(())
}

pub(super) fn load_storage_key_on_disk(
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
    let table_bytes = match fs::read(&table_path) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => {
            return Err(FileSystemError::new(
                "UnknownError",
                &format!("failed to read file system entry table: {error}"),
            ));
        }
    };
    if let Some(bytes) = table_bytes {
        let table = serde_json::from_slice::<PersistedTable>(&bytes).map_err(|error| {
            FileSystemError::new(
                "UnknownError",
                &format!("failed to parse file system entry table: {error}"),
            )
        })?;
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
        if loaded_root.is_none() {
            return Err(FileSystemError::new(
                "UnknownError",
                "file system entry table has no root directory",
            ));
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
                write_next_entry_id_at_least(root, next_value)?;
                (next_value, root_id, None)
            }
            None => {
                let root_id = next_entry_id.fetch_add(1, Ordering::SeqCst);
                next_value = next_value.max(root_id + 1);
                write_next_entry_id_at_least(root, next_value)?;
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
        let bytes = serde_json::to_vec(&PersistedTable {
            next_entry_id: next_value,
            entries: persisted,
        })
        .map_err(|error| {
            FileSystemError::new(
                "UnknownError",
                &format!("failed to serialize file system entry table: {error}"),
            )
        })?;
        write_storage_table(root, storage_key, &bytes)?;
    }
    next_value = next_value.max(next_entry_id.load(Ordering::SeqCst));
    Ok(LoadedStorageKey {
        entries: entries.into_values().collect(),
        root_id,
        next_entry_id: next_value,
    })
}

pub(super) struct LoadedStorageKey {
    pub(super) entries: Vec<Entry>,
    pub(super) root_id: u64,
    next_entry_id: u64,
}

impl FileSystemManager {
    pub(super) fn persisted_entries_for(&self, storage_key: &str) -> Vec<PersistedEntry> {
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

    pub(super) fn serialize_persisted_table(
        &self,
        storage_key: &str,
        mut entries: Vec<PersistedEntry>,
    ) -> Result<Vec<u8>, FileSystemError> {
        entries.sort_by_key(|entry| entry.id);
        let table = PersistedTable {
            next_entry_id: self.next_entry_id.load(Ordering::SeqCst),
            entries,
        };
        serde_json::to_vec(&table).map_err(|error| {
            log::error!("failed to serialize file system entry table for {storage_key}: {error}");
            FileSystemError::new(
                "UnknownError",
                &format!("failed to serialize file system entry table: {error}"),
            )
        })
    }

    pub(super) fn prepare_load_storage_key(&mut self, storage_key: String) -> FileSystemJobRun {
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
                        log::error!(
                            "failed to initialize file system storage key {storage_key}: {}",
                            error.message
                        );
                        manager.storage_key_errors.insert(storage_key, error);
                    }
                }
            })
        })
    }
}
