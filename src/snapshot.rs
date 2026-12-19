use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::{Error, Result};
use crate::filesystem::FileSystem;

pub const RECOVERY_DIRECTORY: &str = "recovery";
pub const RECOVERY_STATE: &str = "recovery.state";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecoveryPhase {
    Pending,
    Ready,
    Failed,
}

#[derive(Debug)]
pub(crate) struct RecoveryRecord {
    source: String,
    size: u64,
    phase: RecoveryPhase,
}

impl RecoveryRecord {
    pub(crate) fn write(
        &mut self,
        fs: &impl FileSystem,
        catalog: &Path,
        phase: RecoveryPhase,
    ) -> Result<()> {
        let phase_name = match phase {
            RecoveryPhase::Pending => "pending",
            RecoveryPhase::Ready => "ready",
            RecoveryPhase::Failed => "failed",
        };
        fs.write_text_atomic(
            &catalog.join(RECOVERY_STATE),
            &serde_json::json!({
                "version": 1, "source": self.source, "size": self.size, "phase": phase_name,
            })
            .to_string(),
        )?;
        self.phase = phase;
        Ok(())
    }

    fn read(fs: &impl FileSystem, catalog: &Path) -> Result<Self> {
        fs.require_regular_file(&catalog.join(RECOVERY_STATE))?;
        let value: serde_json::Value = serde_json::from_str(
            &fs.read_text(&catalog.join(RECOVERY_STATE))?,
        )
        .map_err(|error| {
            Error::new(format!(
                "invalid recovery state: {error}; retained evidence requires inspection"
            ))
        })?;
        let source = value["source"]
            .as_str()
            .ok_or_else(|| Error::new("recovery state has no source snapshot"))?;
        let id = source
            .strip_prefix("snap-")
            .and_then(|id| id.parse::<u64>().ok());
        if value["version"] != 1
            || value.as_object().map(|object| object.len()) != Some(4)
            || id.is_none_or(|id| source != format!("snap-{id:06}"))
        {
            return Err(Error::new(
                "invalid recovery state; retained evidence requires inspection",
            ));
        }
        let size = value["size"]
            .as_u64()
            .filter(|size| *size > 0)
            .ok_or_else(|| Error::new("invalid recovery image size"))?;
        let phase = match value["phase"].as_str() {
            Some("pending") => RecoveryPhase::Pending,
            Some("ready") => RecoveryPhase::Ready,
            Some("failed") => RecoveryPhase::Failed,
            _ => {
                return Err(Error::new(
                    "invalid recovery phase; retained evidence requires inspection",
                ))
            }
        };
        Ok(Self {
            source: source.to_string(),
            size,
            phase,
        })
    }
}

fn has_snapshot_marker(fs: &impl FileSystem, directory: &Path) -> Result<bool> {
    fs.require_directory(directory)?;
    Ok(fs
        .regular_file_metadata(&directory.join("snap.toc"))?
        .is_some())
}

fn retained_recovery(catalog: &Path) -> Error {
    Error::new(format!(
        "snapshot recovery evidence already exists at {}; inspect retained files before archiving again",
        catalog.join(RECOVERY_DIRECTORY).display()
    ))
}

pub(crate) fn begin_recovery(fs: &impl FileSystem, image: &Path) -> Result<RecoveryRecord> {
    let snapshot = image
        .parent()
        .ok_or_else(|| Error::new("snapshot image has no directory"))?;
    let catalog = snapshot
        .parent()
        .ok_or_else(|| Error::new("snapshot image has no catalog"))?;
    if fs.exists(&catalog.join(RECOVERY_DIRECTORY)) || fs.exists(&catalog.join(RECOVERY_STATE)) {
        return Err(retained_recovery(catalog));
    }
    let source = snapshot
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| Error::new("invalid source snapshot path"))?;
    if source
        .strip_prefix("snap-")
        .and_then(|id| id.parse::<u64>().ok())
        .is_none_or(|id| source != format!("snap-{id:06}"))
        || image.file_name().and_then(|name| name.to_str()) != Some("snap.bin")
    {
        return Err(Error::new("invalid source snapshot path"));
    }
    fs.require_directory(snapshot)?;
    fs.require_regular_file(&snapshot.join("snap.toc"))?;
    let mut record = RecoveryRecord {
        source: source.to_string(),
        size: fs.require_regular_file(image)?.size,
        phase: RecoveryPhase::Pending,
    };
    record.write(fs, catalog, RecoveryPhase::Pending)?;
    Ok(record)
}

fn check_recovery_owners(fs: &impl FileSystem, catalog: &Path) -> Result<()> {
    let recovery = catalog.join(RECOVERY_DIRECTORY);
    if !fs.exists(&recovery) {
        return Ok(());
    }
    fs.require_directory(&recovery)?;
    for name in fs.list_dir_names(&recovery)? {
        if !matches!(name.as_str(), "raw.bin" | "recovered.bin") {
            return Err(Error::new(format!(
                "unexpected recovery entry {name:?}; retained evidence requires inspection"
            )));
        }
        let image = recovery.join(name);
        fs.require_regular_file(&image)?;
        fs.ensure_image_detached(&image)?;
    }
    Ok(())
}

pub(crate) fn prepare_recovery(
    fs: &impl FileSystem,
    catalog: &Path,
    record: &mut RecoveryRecord,
) -> Result<()> {
    check_recovery_owners(fs, catalog)?;
    let recovery = catalog.join(RECOVERY_DIRECTORY);
    let result = (|| -> Result<()> {
        if !fs.exists(&recovery) {
            fs.create_private_dir(&recovery)?;
            fs.sync_dir(catalog)?;
        }
        let raw = recovery.join("raw.bin");
        if !fs.exists(&raw) {
            let source = catalog.join(&record.source);
            if !has_snapshot_marker(fs, &source)? {
                return Err(Error::new(
                    "pending recovery has no preserved raw image or complete source snapshot",
                ));
            }
            fs.require_regular_file(&source.join("snap.bin"))?;
            fs.hard_link(&source.join("snap.bin"), &raw)?;
            fs.sync_dir(&recovery)?;
        }
        if fs.file_size(&raw)? != record.size {
            return Err(Error::new("preserved raw image size changed"));
        }
        fs.ensure_image_detached(&raw)?;
        let recovered = recovery.join("recovered.bin");
        if fs.exists(&recovered) {
            fs.remove_file(&recovered)?;
        }
        fs.create_private_file(&recovered, "")?;
        fs.copy_reflink(&raw, &recovered)?;
        fs.recover_ext4_image(&recovered)?;
        record.write(fs, catalog, RecoveryPhase::Ready)
    })();
    if let Err(error) = result {
        return Err(latch_recovery_failure(fs, catalog, record, error));
    }
    Ok(())
}

pub(crate) fn latch_recovery_failure(
    fs: &impl FileSystem,
    catalog: &Path,
    record: &mut RecoveryRecord,
    error: Error,
) -> Error {
    match record.write(fs, catalog, RecoveryPhase::Failed) {
        Ok(()) => error.context(format!(
            "snapshot recovery failed; raw input and recovery copy retained at {}",
            catalog.join(RECOVERY_DIRECTORY).display()
        )),
        Err(marker) => Error::new(format!(
            "{error}; failed to persist recovery failure: {marker}"
        )),
    }
}

pub(crate) fn release_recovery(fs: &impl FileSystem, catalog: &Path) -> Result<()> {
    let record = RecoveryRecord::read(fs, catalog)?;
    if record.phase != RecoveryPhase::Ready {
        return Err(retained_recovery(catalog));
    }
    check_recovery_owners(fs, catalog)?;
    let recovery = catalog.join(RECOVERY_DIRECTORY);
    if fs.exists(&recovery) {
        for name in ["recovered.bin", "raw.bin"] {
            let image = recovery.join(name);
            if fs.exists(&image) && fs.file_size(&image)? != record.size {
                return Err(Error::new(format!(
                    "verified recovery image size changed: {}",
                    image.display()
                )));
            }
        }
        for name in ["recovered.bin", "raw.bin"] {
            let image = recovery.join(name);
            if fs.exists(&image) {
                fs.remove_file(&image)?;
            }
        }
        fs.remove_dir(&recovery)?;
    }
    fs.remove_file(&catalog.join(RECOVERY_STATE))
}

pub fn validate_camera_image(fs: &impl FileSystem, path: &Path) -> Result<()> {
    if !fs.exists(path) {
        return Err(Error::new(format!(
            "camera disk not found: {}; run 'teslausb init'",
            path.display()
        )));
    }
    if fs.is_dir(path) {
        return Err(Error::new(format!(
            "camera disk is a directory: {}",
            path.display()
        )));
    }
    if fs.file_size(path)? == 0 {
        return Err(Error::new(format!(
            "camera disk is empty: {}; run 'teslausb init'",
            path.display()
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapshotState {
    Pending,
    Archiving,
}

impl SnapshotState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Archiving => "archiving",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub id: u64,
    pub path: PathBuf,
    pub created_secs: u64,
    pub refcount: u32,
    pub externally_locked: bool,
}

impl Snapshot {
    pub fn image_path(&self) -> PathBuf {
        self.path.join("snap.bin")
    }

    pub fn toc_path(&self) -> PathBuf {
        self.path.join("snap.toc")
    }

    pub fn metadata_path(&self) -> PathBuf {
        self.path.join("metadata.json")
    }

    pub fn archive_plan_path(&self) -> PathBuf {
        self.path.join("archive-plan.json")
    }

    pub fn lock_path(&self) -> PathBuf {
        self.path.join("snap.lock")
    }

    pub fn state(&self) -> SnapshotState {
        if self.refcount > 0 || self.externally_locked {
            SnapshotState::Archiving
        } else {
            SnapshotState::Pending
        }
    }
}

#[derive(Debug)]
struct SnapshotInner<L> {
    snapshots: HashMap<u64, Snapshot>,
    next_id: u64,
    process_locks: HashMap<u64, L>,
}

#[derive(Debug)]
pub struct SnapshotManager<F: FileSystem> {
    fs: F,
    cam_disk_path: PathBuf,
    snapshots_path: PathBuf,
    inner: Arc<Mutex<SnapshotInner<F::Lock>>>,
}

impl<F: FileSystem> Clone for SnapshotManager<F> {
    fn clone(&self) -> Self {
        Self {
            fs: self.fs.clone(),
            cam_disk_path: self.cam_disk_path.clone(),
            snapshots_path: self.snapshots_path.clone(),
            inner: self.inner.clone(),
        }
    }
}

impl<F: FileSystem> SnapshotManager<F> {
    pub fn new(fs: F, cam_disk_path: PathBuf, snapshots_path: PathBuf) -> Result<Self> {
        let manager = Self {
            fs,
            cam_disk_path,
            snapshots_path,
            inner: Arc::new(Mutex::new(SnapshotInner {
                snapshots: HashMap::new(),
                next_id: 0,
                process_locks: HashMap::new(),
            })),
        };
        manager.fs.create_dir_all(&manager.snapshots_path)?;
        let _catalog_lock = manager.lock_catalog()?;
        manager.load_snapshots(&mut manager.inner.lock().unwrap())?;
        Ok(manager)
    }

    fn lock_catalog(&self) -> Result<F::Lock> {
        // Keep this inode outside snapshot directories so deletion cannot replace it.
        self.fs
            .try_lock(&self.snapshots_path.join(".snapshots.lock"))?
            .ok_or_else(|| Error::new("snapshot catalog is in use by another operation"))
    }

    // The caller holds the catalog lock for the entire scan and any subsequent mutation.
    fn load_snapshots(&self, inner: &mut SnapshotInner<F::Lock>) -> Result<()> {
        let mut loaded = HashMap::new();
        let mut next_id = inner.next_id;
        let counter_path = self.snapshots_path.join(".next-id");
        if self.fs.regular_file_metadata(&counter_path)?.is_some() {
            let counter = self.fs.read_text(&counter_path)?;
            let counter = counter
                .trim()
                .parse::<u64>()
                .map_err(|error| Error::new(format!("invalid snapshot ID counter: {}", error)))?;
            next_id = next_id.max(counter);
        }
        for name in self.fs.list_dir_names(&self.snapshots_path)? {
            let Some(id_part) = name.strip_prefix("snap-") else {
                continue;
            };
            let Ok(id) = id_part.parse::<u64>() else {
                eprintln!("warning: invalid snapshot directory name: {}", name);
                continue;
            };
            let path = self.snapshots_path.join(&name);
            next_id = next_id.max(
                id.checked_add(1)
                    .ok_or_else(|| Error::new("snapshot ID space is exhausted"))?,
            );

            if !has_snapshot_marker(&self.fs, &path)? {
                continue;
            }

            let mut snapshot = match inner.snapshots.get(&id) {
                Some(snapshot) => snapshot.clone(),
                None => Snapshot {
                    id,
                    path,
                    created_secs: self
                        .fs
                        .mtime_secs(&self.snapshots_path.join(&name).join("snap.bin"))?,
                    refcount: 0,
                    externally_locked: false,
                },
            };
            if self
                .fs
                .regular_file_metadata(&snapshot.image_path())?
                .is_none()
            {
                return Err(Error::new(format!(
                    "complete snapshot {} is missing its camera image",
                    id
                )));
            }
            snapshot.externally_locked = if inner.process_locks.contains_key(&id) {
                false
            } else {
                self.fs.is_locked(&snapshot.lock_path())?
            };
            loaded.insert(id, snapshot);
        }
        for id in inner.process_locks.keys() {
            if !loaded.contains_key(id) {
                return Err(Error::new(format!("active snapshot {} disappeared", id)));
            }
        }
        inner.snapshots = loaded;
        inner.next_id = next_id;
        Ok(())
    }

    pub fn recover(&self) -> Result<()> {
        let _catalog_lock = self.lock_catalog()?;
        self.recover_archive_workspace()?;
        self.load_snapshots(&mut self.inner.lock().unwrap())?;
        self.clean_incomplete_locked(false)?;
        Ok(())
    }

    pub fn clean_incomplete(&self, dry_run: bool) -> Result<Vec<PathBuf>> {
        let _catalog_lock = self.lock_catalog()?;
        self.require_no_recovery_workspace()?;
        self.load_snapshots(&mut self.inner.lock().unwrap())?;
        self.clean_incomplete_locked(dry_run)
    }

    fn require_no_recovery_workspace(&self) -> Result<()> {
        if self
            .fs
            .list_dir_names(&self.snapshots_path)?
            .iter()
            .any(|name| name == RECOVERY_DIRECTORY || name == RECOVERY_STATE)
        {
            return Err(retained_recovery(&self.snapshots_path));
        }
        Ok(())
    }

    fn clean_incomplete_locked(&self, dry_run: bool) -> Result<Vec<PathBuf>> {
        let mut cleaned = Vec::new();
        for name in self.fs.list_dir_names(&self.snapshots_path)? {
            if name
                .strip_prefix("snap-")
                .and_then(|id| id.parse::<u64>().ok())
                .is_none()
            {
                continue;
            }
            let path = self.snapshots_path.join(name);
            if has_snapshot_marker(&self.fs, &path)? {
                continue;
            }
            let lock_path = path.join("snap.lock");
            if dry_run {
                if !self.fs.is_locked(&lock_path)? {
                    cleaned.push(path);
                }
            } else if let Some(_lock) = self.fs.try_lock(&lock_path)? {
                self.fs.remove_dir_all(&path)?;
                cleaned.push(path);
            }
        }
        Ok(cleaned)
    }

    // The caller holds the catalog lock until recovery and incomplete cleanup finish.
    fn recover_archive_workspace(&self) -> Result<()> {
        let catalog = &self.snapshots_path;
        if !self.fs.exists(&catalog.join(RECOVERY_STATE)) {
            if self.fs.exists(&catalog.join(RECOVERY_DIRECTORY)) {
                return Err(retained_recovery(catalog));
            }
            return Ok(());
        }
        let mut record = RecoveryRecord::read(&self.fs, catalog)?;
        let source = catalog.join(&record.source);
        let source_check = (|| -> Result<()> {
            self.fs.require_directory(&source)?;
            self.fs.require_regular_file(&source.join("snap.toc"))?;
            if self.fs.require_regular_file(&source.join("snap.bin"))?.size != record.size {
                return Err(Error::new("source image size changed"));
            }
            Ok(())
        })();
        source_check.map_err(|error| {
            error.context(format!(
                "recovery source snapshot {} is incomplete; retained evidence requires inspection",
                source.display()
            ))
        })?;
        let _source_lock = self
            .fs
            .try_lock(&source.join("snap.lock"))?
            .ok_or_else(|| Error::new("recovery source snapshot is still in use"))?;
        match record.phase {
            RecoveryPhase::Failed => return Err(retained_recovery(catalog)),
            RecoveryPhase::Pending => prepare_recovery(&self.fs, catalog, &mut record)?,
            RecoveryPhase::Ready => {}
        }
        release_recovery(&self.fs, catalog)?;
        eprintln!("released verified archive recovery workspace after interruption");
        Ok(())
    }

    pub fn create_snapshot(&self, archive_plan_json: &str) -> Result<Snapshot> {
        let _catalog_lock = self.lock_catalog()?;
        self.require_no_recovery_workspace()?;
        validate_camera_image(&self.fs, &self.cam_disk_path)?;
        let mut inner = self.inner.lock().unwrap();
        self.load_snapshots(&mut inner)?;
        let snap_id = inner.next_id;
        let next_id = snap_id
            .checked_add(1)
            .ok_or_else(|| Error::new("snapshot ID space is exhausted"))?;
        self.fs
            .write_text_atomic(&self.snapshots_path.join(".next-id"), &next_id.to_string())?;
        let snap_path = self.snapshots_path.join(format!("snap-{snap_id:06}"));
        self.fs.create_dir_all(&snap_path)?;

        let snapshot = Snapshot {
            id: snap_id,
            path: snap_path,
            created_secs: now_secs(),
            refcount: 0,
            externally_locked: false,
        };
        if let Err(error) = self
            .fs
            .copy_reflink(&self.cam_disk_path, &snapshot.image_path())
        {
            self.fs
                .remove_dir_all(&snapshot.path)
                .map_err(|cleanup_error| {
                    Error::new(format!(
                        "failed to copy cam disk: {}; failed to remove incomplete snapshot: {}",
                        error, cleanup_error
                    ))
                })?;
            return Err(error.context("failed to copy cam disk"));
        }
        self.write_metadata(&snapshot)?;
        self.fs
            .write_text_atomic(&snapshot.archive_plan_path(), archive_plan_json)?;
        self.fs.write_text_atomic(&snapshot.toc_path(), "")?;
        self.fs.sync_dir(&snapshot.path)?;
        self.fs.sync_dir(&self.snapshots_path)?;
        inner.next_id = next_id;
        inner.snapshots.insert(snapshot.id, snapshot.clone());
        Ok(snapshot)
    }

    fn write_metadata(&self, snapshot: &Snapshot) -> Result<()> {
        let metadata = serde_json::json!({
            "id": snapshot.id,
            "path": snapshot.path,
            "created_at_unix": snapshot.created_secs,
        });
        self.fs
            .write_text_atomic(&snapshot.metadata_path(), &metadata.to_string())
    }

    pub fn acquire(&self, snapshot_id: u64) -> Result<SnapshotHandle<F>> {
        let _catalog_lock = self.lock_catalog()?;
        let mut inner = self.inner.lock().unwrap();
        self.load_snapshots(&mut inner)?;
        let snapshot = inner
            .snapshots
            .get(&snapshot_id)
            .ok_or_else(|| Error::new(format!("snapshot {} not found", snapshot_id)))?;
        if snapshot.refcount == 0 {
            let lock = self.fs.try_lock(&snapshot.lock_path())?.ok_or_else(|| {
                Error::new(format!(
                    "snapshot {} is locked by another process",
                    snapshot_id
                ))
            })?;
            inner.process_locks.insert(snapshot_id, lock);
        }
        let snapshot = inner.snapshots.get_mut(&snapshot_id).unwrap();
        snapshot.refcount += 1;
        snapshot.externally_locked = false;
        Ok(SnapshotHandle {
            manager: self.clone(),
            snapshot: snapshot.clone(),
            released: false,
        })
    }

    fn release(&self, snapshot_id: u64) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(snapshot) = inner.snapshots.get_mut(&snapshot_id) {
            snapshot.refcount -= 1;
            if snapshot.refcount == 0 {
                inner.process_locks.remove(&snapshot_id);
            }
        }
    }

    pub fn get_snapshots(&self) -> Result<Vec<Snapshot>> {
        let _catalog_lock = self.lock_catalog()?;
        let mut inner = self.inner.lock().unwrap();
        self.load_snapshots(&mut inner)?;
        let mut snapshots: Vec<_> = inner.snapshots.values().cloned().collect();
        snapshots.sort_by_key(|snapshot| (snapshot.created_secs, snapshot.id));
        Ok(snapshots)
    }

    #[cfg(test)]
    pub fn get_snapshot(&self, snapshot_id: u64) -> Option<Snapshot> {
        self.inner
            .lock()
            .unwrap()
            .snapshots
            .get(&snapshot_id)
            .cloned()
    }

    // Called only after the archive confirms every file required by the snapshot plan.
    pub fn retire_snapshot(&self, snapshot_id: u64) -> Result<bool> {
        let _catalog_lock = self.lock_catalog()?;
        let mut inner = self.inner.lock().unwrap();
        self.load_snapshots(&mut inner)?;
        let Some(snapshot) = inner.snapshots.get(&snapshot_id) else {
            return Ok(false);
        };
        if snapshot.refcount > 0 {
            return Err(Error::new(format!("snapshot {} is in use", snapshot_id)));
        }
        let _snapshot_lock = self
            .fs
            .try_lock(&snapshot.lock_path())?
            .ok_or_else(|| Error::new(format!("snapshot {} is in use", snapshot_id)))?;

        self.fs.remove_file(&snapshot.toc_path())?;
        self.fs.sync_dir(&snapshot.path)?;
        self.fs.remove_dir_all(&snapshot.path)?;
        self.fs.sync_dir(&self.snapshots_path)?;
        inner.snapshots.remove(&snapshot_id);
        Ok(true)
    }
}

#[derive(Debug)]
pub struct SnapshotHandle<F: FileSystem> {
    manager: SnapshotManager<F>,
    snapshot: Snapshot,
    released: bool,
}

impl<F: FileSystem> SnapshotHandle<F> {
    pub fn snapshot(&self) -> Result<&Snapshot> {
        if self.released {
            Err(Error::new("snapshot handle has been released"))
        } else {
            Ok(&self.snapshot)
        }
    }

    pub fn release(&mut self) {
        if !self.released {
            self.manager.release(self.snapshot.id);
            self.released = true;
        }
    }
}

impl<F: FileSystem> Drop for SnapshotHandle<F> {
    fn drop(&mut self) {
        self.release();
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use crate::filesystem::MockFileSystem;

    use super::*;

    const ARCHIVE_PLAN: &str = r#"{"version":1,"archive":"test"}"#;

    fn manager() -> SnapshotManager<MockFileSystem> {
        let fs = MockFileSystem::new();
        manager_with_fs(fs)
    }

    fn manager_with_fs(fs: MockFileSystem) -> SnapshotManager<MockFileSystem> {
        fs.create_dir_all(Path::new("/backingfiles/snapshots"))
            .unwrap();
        fs.write_bytes("/backingfiles/cam_disk.bin", b"cam");
        SnapshotManager::new(
            fs,
            PathBuf::from("/backingfiles/cam_disk.bin"),
            PathBuf::from("/backingfiles/snapshots"),
        )
        .unwrap()
    }

    #[test]
    fn creates_complete_snapshot_with_toc() {
        let manager = manager();
        let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        assert_eq!(snapshot.id, 0);
        assert_eq!(snapshot.state(), SnapshotState::Pending);
        assert!(manager.fs.exists(&snapshot.image_path()));
        assert!(manager.fs.exists(&snapshot.toc_path()));
        assert!(manager.fs.exists(&snapshot.metadata_path()));
        assert_eq!(
            manager.fs.read_text(snapshot.archive_plan_path()).unwrap(),
            ARCHIVE_PLAN
        );
        assert!(
            manager
                .fs
                .mtime_secs(&snapshot.archive_plan_path())
                .unwrap()
                < manager.fs.mtime_secs(&snapshot.toc_path()).unwrap()
        );
    }

    #[test]
    fn unreadable_or_invalid_marker_prevents_snapshot_cleanup() {
        for unreadable in [true, false] {
            let manager = manager();
            let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
            let marker = snapshot.toc_path();
            if unreadable {
                manager.fs.fail_read(&marker);
            } else {
                manager.fs.remove_file(&marker).unwrap();
                manager.fs.create_dir_all(&marker).unwrap();
            }

            for error in [
                manager.get_snapshots().unwrap_err(),
                manager.recover().unwrap_err(),
                manager.clean_incomplete(false).unwrap_err(),
                {
                    let _lock = manager.lock_catalog().unwrap();
                    manager.clean_incomplete_locked(false).unwrap_err()
                },
            ] {
                assert!(error.to_string().contains("snap.toc"), "{error}");
            }
            assert!(manager.fs.exists(&marker));
            assert_eq!(
                manager.fs.read_bytes(snapshot.image_path()).unwrap(),
                b"cam"
            );
        }
    }

    #[test]
    fn recovery_and_clean_preserve_pending_uploads_and_their_plans() {
        let manager = manager();
        let first = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        let second = manager
            .create_snapshot("opaque plan owned by archive")
            .unwrap();
        let _handle = manager.acquire(second.id).unwrap();
        let incomplete = manager.snapshots_path.join("snap-000002");
        manager.fs.create_dir_all(&incomplete).unwrap();
        manager
            .fs
            .write_bytes(incomplete.join("snap.bin"), b"partial");
        let before = catalog_files(&manager);

        assert_eq!(
            manager.clean_incomplete(true).unwrap(),
            vec![incomplete.clone()]
        );
        assert_eq!(
            catalog_files(&manager),
            before,
            "dry run must not write lock files"
        );
        assert_eq!(manager.clean_incomplete(false).unwrap(), vec![incomplete]);
        manager.recover().unwrap();
        assert_eq!(manager.get_snapshots().unwrap().len(), 2);
        for snapshot in [&first, &second] {
            assert!(manager.fs.exists(&snapshot.toc_path()));
            assert_eq!(
                manager.fs.read_bytes(snapshot.image_path()).unwrap(),
                b"cam"
            );
        }
        assert_eq!(
            manager.fs.read_text(first.archive_plan_path()).unwrap(),
            ARCHIVE_PLAN
        );
        assert_eq!(
            manager.fs.read_text(second.archive_plan_path()).unwrap(),
            "opaque plan owned by archive"
        );
    }

    fn catalog_files(manager: &SnapshotManager<MockFileSystem>) -> Vec<(PathBuf, Vec<u8>)> {
        manager
            .fs
            .walk_files(&manager.snapshots_path)
            .unwrap()
            .into_iter()
            .map(|path| {
                let bytes = manager.fs.read_bytes(&path).unwrap();
                (path, bytes)
            })
            .collect()
    }

    #[test]
    fn clean_preserves_locked_incomplete_snapshots_without_mutating_during_dry_run() {
        let manager = manager();
        let path = manager.snapshots_path.join("snap-000000");
        manager.fs.create_dir_all(&path).unwrap();
        manager.fs.write_bytes(path.join("snap.bin"), b"partial");
        let lock = manager
            .fs
            .try_lock(&path.join("snap.lock"))
            .unwrap()
            .unwrap();
        let before = catalog_files(&manager);
        for dry_run in [true, false] {
            assert!(manager.clean_incomplete(dry_run).unwrap().is_empty());
            assert_eq!(catalog_files(&manager), before);
        }
        drop(lock);
        assert_eq!(manager.clean_incomplete(true).unwrap(), vec![path.clone()]);
        assert_eq!(catalog_files(&manager), before);
        assert_eq!(manager.clean_incomplete(false).unwrap(), vec![path]);
    }

    #[test]
    fn failed_recovery_prevents_cleanup_of_its_incomplete_source() {
        let manager = manager();
        let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        begin_recovery(&manager.fs, &snapshot.image_path()).unwrap();
        manager.fs.remove_file(&snapshot.toc_path()).unwrap();
        assert!(manager
            .recover()
            .unwrap_err()
            .to_string()
            .contains("recovery source snapshot"));
        assert_eq!(
            manager.fs.read_bytes(snapshot.image_path()).unwrap(),
            b"cam"
        );
        assert!(manager.fs.exists(&snapshot.archive_plan_path()));
        let before = catalog_files(&manager);
        for dry_run in [true, false] {
            assert!(manager.clean_incomplete(dry_run).is_err());
            assert_eq!(catalog_files(&manager), before);
        }
    }

    #[test]
    fn recovery_failure_preserves_unrelated_incomplete_snapshots() {
        for state in [None, Some("invalid JSON")] {
            let manager = manager();
            let incomplete = manager.snapshots_path.join("snap-000000");
            manager.fs.create_dir_all(&incomplete).unwrap();
            manager
                .fs
                .write_bytes(incomplete.join("snap.bin"), b"partial");
            manager
                .fs
                .create_private_dir(&manager.snapshots_path.join(RECOVERY_DIRECTORY))
                .unwrap();
            if let Some(state) = state {
                manager
                    .fs
                    .write_text_atomic(&manager.snapshots_path.join(RECOVERY_STATE), state)
                    .unwrap();
            }
            let before = catalog_files(&manager);
            assert!(manager.recover().is_err());
            assert_eq!(catalog_files(&manager), before);
            for dry_run in [true, false] {
                assert!(manager.clean_incomplete(dry_run).is_err());
                assert_eq!(catalog_files(&manager), before);
            }
        }
    }

    #[test]
    fn pending_recovery_resumes_from_each_interruption_without_copying_the_camera() {
        for stage in 0..4 {
            let manager = manager();
            let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
            begin_recovery(&manager.fs, &snapshot.image_path()).unwrap();
            let recovery = manager.snapshots_path.join(RECOVERY_DIRECTORY);
            if stage >= 1 {
                manager.fs.create_private_dir(&recovery).unwrap();
            }
            if stage >= 2 {
                manager
                    .fs
                    .hard_link(&snapshot.image_path(), &recovery.join("raw.bin"))
                    .unwrap();
            }
            if stage >= 3 {
                manager
                    .fs
                    .write_bytes(recovery.join("recovered.bin"), b"interrupted copy");
            }
            manager
                .fs
                .write_bytes(&manager.cam_disk_path, b"new car recording");
            assert!(manager
                .create_snapshot(ARCHIVE_PLAN)
                .unwrap_err()
                .to_string()
                .contains("recovery evidence already exists"));
            manager.recover().unwrap();
            assert_eq!(manager.fs.recovery_inputs(), vec![b"cam".to_vec()]);
            assert_eq!(
                manager.fs.read_bytes(&manager.cam_disk_path).unwrap(),
                b"new car recording"
            );
            assert!(!manager.fs.exists(&recovery));
            assert!(!manager
                .fs
                .exists(&manager.snapshots_path.join(RECOVERY_STATE)));
            assert_eq!(
                manager
                    .fs
                    .read_text(manager.snapshots_path.join(".next-id"))
                    .unwrap(),
                "1"
            );
        }
    }

    #[test]
    fn ready_recovery_cleanup_can_resume_after_each_unlink() {
        for stage in 0..4 {
            let manager = manager();
            let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
            let mut record = begin_recovery(&manager.fs, &snapshot.image_path()).unwrap();
            prepare_recovery(&manager.fs, &manager.snapshots_path, &mut record).unwrap();
            let recovery = manager.snapshots_path.join(RECOVERY_DIRECTORY);
            if stage >= 1 {
                manager
                    .fs
                    .remove_file(&recovery.join("recovered.bin"))
                    .unwrap();
            }
            if stage >= 2 {
                manager.fs.remove_file(&recovery.join("raw.bin")).unwrap();
            }
            if stage >= 3 {
                manager.fs.remove_dir(&recovery).unwrap();
            }
            manager.recover().unwrap();
            assert_eq!(
                manager.fs.recovery_inputs().len(),
                1,
                "ready images must not be replayed again"
            );
            assert!(!manager.fs.exists(&recovery));
            assert!(!manager
                .fs
                .exists(&manager.snapshots_path.join(RECOVERY_STATE)));
        }
    }

    #[test]
    fn recovery_preserves_sole_evidence_when_the_complete_source_is_unavailable() {
        for phase in [RecoveryPhase::Pending, RecoveryPhase::Ready] {
            for missing in ["directory", "snap.toc", "snap.bin", "image size"] {
                let manager = manager();
                let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
                let mut record = begin_recovery(&manager.fs, &snapshot.image_path()).unwrap();
                prepare_recovery(&manager.fs, &manager.snapshots_path, &mut record).unwrap();
                record
                    .write(&manager.fs, &manager.snapshots_path, phase)
                    .unwrap();
                match missing {
                    "directory" => manager.fs.remove_dir_all(&snapshot.path).unwrap(),
                    "image size" => manager.fs.write_bytes(snapshot.image_path(), b"changed"),
                    name => manager.fs.remove_file(&snapshot.path.join(name)).unwrap(),
                }
                let before = catalog_files(&manager);
                assert!(manager
                    .recover()
                    .unwrap_err()
                    .to_string()
                    .contains("recovery source snapshot"));
                assert_eq!(catalog_files(&manager), before, "{phase:?}: {missing}");
                for dry_run in [true, false] {
                    assert!(manager.clean_incomplete(dry_run).is_err());
                    assert_eq!(catalog_files(&manager), before);
                }
            }
        }
    }

    #[test]
    fn attached_recovery_images_block_reconciliation_without_changing_state() {
        for ready in [false, true] {
            for name in ["raw.bin", "recovered.bin"] {
                let manager = manager();
                let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
                let mut record = begin_recovery(&manager.fs, &snapshot.image_path()).unwrap();
                prepare_recovery(&manager.fs, &manager.snapshots_path, &mut record).unwrap();
                if !ready {
                    record
                        .write(&manager.fs, &manager.snapshots_path, RecoveryPhase::Pending)
                        .unwrap();
                }
                let recovery = manager.snapshots_path.join(RECOVERY_DIRECTORY);
                let state = manager.snapshots_path.join(RECOVERY_STATE);
                let state_before = manager.fs.read_bytes(&state).unwrap();
                manager.fs.set_image_attached(&recovery.join(name), true);
                assert!(manager
                    .recover()
                    .unwrap_err()
                    .to_string()
                    .contains("still has loop owners"));
                assert_eq!(manager.fs.read_bytes(&state).unwrap(), state_before);
                assert_eq!(
                    manager.fs.read_bytes(recovery.join("raw.bin")).unwrap(),
                    b"cam"
                );
                assert_eq!(
                    manager
                        .fs
                        .read_bytes(recovery.join("recovered.bin"))
                        .unwrap(),
                    b"cam"
                );
                manager.fs.set_image_attached(&recovery.join(name), false);
                manager.recover().unwrap();
            }
        }
    }

    #[test]
    fn observed_recovery_failure_is_durable_and_never_retried_automatically() {
        let manager = manager();
        let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        begin_recovery(&manager.fs, &snapshot.image_path()).unwrap();
        let recovery = manager.snapshots_path.join(RECOVERY_DIRECTORY);
        manager.fs.fail_recovery(&recovery.join("recovered.bin"));
        assert!(manager
            .recover()
            .unwrap_err()
            .to_string()
            .contains("injected recovery failure"));
        assert_eq!(
            RecoveryRecord::read(&manager.fs, &manager.snapshots_path)
                .unwrap()
                .phase,
            RecoveryPhase::Failed
        );
        for _ in 0..2 {
            assert!(manager
                .recover()
                .unwrap_err()
                .to_string()
                .contains("recovery evidence already exists"));
            assert!(manager.create_snapshot(ARCHIVE_PLAN).is_err());
        }
        assert_eq!(manager.fs.recovery_inputs().len(), 1);
        assert_eq!(
            manager.fs.read_bytes(recovery.join("raw.bin")).unwrap(),
            b"cam"
        );
        assert_eq!(
            manager
                .fs
                .read_bytes(recovery.join("recovered.bin"))
                .unwrap(),
            b"cam"
        );
    }

    #[test]
    fn malformed_and_legacy_recovery_evidence_is_never_removed() {
        for state in [
            None,
            Some("broken JSON"),
            Some(r#"{"version":1,"source":"../cam_disk.bin","size":3,"phase":"ready"}"#),
            Some(r#"{"version":2,"source":"snap-000000","size":3,"phase":"ready"}"#),
        ] {
            let manager = manager();
            let recovery = manager.snapshots_path.join(RECOVERY_DIRECTORY);
            manager.fs.create_private_dir(&recovery).unwrap();
            manager
                .fs
                .write_bytes(recovery.join("raw.bin"), b"evidence");
            if let Some(state) = state {
                manager
                    .fs
                    .write_text_atomic(&manager.snapshots_path.join(RECOVERY_STATE), state)
                    .unwrap();
            }
            assert!(manager.recover().is_err());
            assert_eq!(
                manager.fs.read_bytes(recovery.join("raw.bin")).unwrap(),
                b"evidence"
            );
        }
    }

    #[test]
    fn recovery_reconciliation_requires_catalog_lock_and_preserves_unexpected_files() {
        let manager = manager();
        let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        let mut record = begin_recovery(&manager.fs, &snapshot.image_path()).unwrap();
        prepare_recovery(&manager.fs, &manager.snapshots_path, &mut record).unwrap();
        let lock = manager.lock_catalog().unwrap();
        assert!(manager.recover().is_err());
        drop(lock);
        let extra = manager
            .snapshots_path
            .join(RECOVERY_DIRECTORY)
            .join("unexpected");
        manager.fs.write_bytes(&extra, b"keep");
        assert!(manager
            .recover()
            .unwrap_err()
            .to_string()
            .contains("unexpected recovery entry"));
        assert_eq!(manager.fs.read_bytes(extra).unwrap(), b"keep");
    }

    #[test]
    fn recovery_reconciliation_respects_source_handle_and_recorded_sizes() {
        let manager = manager();
        let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        let mut record = begin_recovery(&manager.fs, &snapshot.image_path()).unwrap();
        prepare_recovery(&manager.fs, &manager.snapshots_path, &mut record).unwrap();
        let handle = manager.acquire(snapshot.id).unwrap();
        assert!(manager
            .recover()
            .unwrap_err()
            .to_string()
            .contains("source snapshot is still in use"));
        drop(handle);
        let recovery = manager.snapshots_path.join(RECOVERY_DIRECTORY);
        manager
            .fs
            .write_bytes(recovery.join("raw.bin"), b"different image");
        assert!(manager
            .recover()
            .unwrap_err()
            .to_string()
            .contains("image size changed"));
        assert_eq!(
            manager
                .fs
                .read_bytes(recovery.join("recovered.bin"))
                .unwrap(),
            b"cam"
        );
        assert_eq!(
            manager.fs.read_bytes(recovery.join("raw.bin")).unwrap(),
            b"different image"
        );
    }

    #[test]
    fn retained_recovery_evidence_prevents_new_snapshots_and_id_allocation() {
        let manager = manager();
        let recovery = manager.snapshots_path.join(RECOVERY_DIRECTORY);
        manager.fs.create_dir_all(&recovery).unwrap();
        manager
            .fs
            .write_bytes(recovery.join("raw.bin"), b"original");
        manager
            .fs
            .write_bytes(recovery.join("recovered.bin"), b"replayed");
        let catalog_before = manager.fs.list_dir_names(&manager.snapshots_path).unwrap();

        for _ in 0..3 {
            manager
                .fs
                .write_bytes(&manager.cam_disk_path, b"new recording");
            let error = manager
                .create_snapshot(ARCHIVE_PLAN)
                .unwrap_err()
                .to_string();
            assert!(error.contains("recovery evidence already exists"));
            assert!(error.contains(recovery.to_str().unwrap()));
            assert_eq!(
                manager.fs.list_dir_names(&manager.snapshots_path).unwrap(),
                catalog_before
            );
            assert!(!manager.fs.exists(&manager.snapshots_path.join(".next-id")));
            assert_eq!(
                manager.fs.read_bytes(recovery.join("raw.bin")).unwrap(),
                b"original"
            );
            assert_eq!(
                manager
                    .fs
                    .read_bytes(recovery.join("recovered.bin"))
                    .unwrap(),
                b"replayed"
            );
        }

        manager.fs.remove_dir_all(&recovery).unwrap();
        let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        assert_eq!(snapshot.id, 0);
        assert_eq!(
            manager.fs.read_bytes(snapshot.image_path()).unwrap(),
            b"new recording"
        );
    }

    #[test]
    fn invalid_camera_image_cannot_publish_or_recover_snapshots() {
        for condition in ["missing", "empty", "directory"] {
            let manager = manager();
            manager.fs.remove_file(&manager.cam_disk_path).unwrap();
            match condition {
                "empty" => manager.fs.write_bytes(&manager.cam_disk_path, b""),
                "directory" => manager.fs.create_dir_all(&manager.cam_disk_path).unwrap(),
                _ => {}
            }
            let incomplete = manager.snapshots_path.join("snap-000000");
            manager.fs.create_dir_all(&incomplete).unwrap();
            manager
                .fs
                .write_bytes(incomplete.join("snap.bin"), b"recoverable");

            let error = manager
                .create_snapshot(ARCHIVE_PLAN)
                .unwrap_err()
                .to_string();
            assert!(error.contains("camera disk"), "{condition}: {error}");
            assert!(manager.fs.exists(&incomplete.join("snap.bin")));
            assert!(!manager.fs.exists(&incomplete.join("snap.toc")));
            assert!(!manager.fs.exists(&manager.snapshots_path.join(".next-id")));
        }
    }

    #[test]
    fn snapshot_paths_are_stable() {
        let snapshot = Snapshot {
            id: 1,
            path: PathBuf::from("/backingfiles/snapshots/snap-000001"),
            created_secs: 0,
            refcount: 0,
            externally_locked: false,
        };

        assert_eq!(
            snapshot.image_path(),
            PathBuf::from("/backingfiles/snapshots/snap-000001/snap.bin")
        );
        assert_eq!(
            snapshot.toc_path(),
            PathBuf::from("/backingfiles/snapshots/snap-000001/snap.toc")
        );
        assert_eq!(
            snapshot.metadata_path(),
            PathBuf::from("/backingfiles/snapshots/snap-000001/metadata.json")
        );
        assert_eq!(
            snapshot.archive_plan_path(),
            PathBuf::from("/backingfiles/snapshots/snap-000001/archive-plan.json")
        );
        assert_eq!(
            snapshot.lock_path(),
            PathBuf::from("/backingfiles/snapshots/snap-000001/snap.lock")
        );
    }

    #[test]
    fn creates_multiple_snapshots_with_monotonic_ids() {
        let manager = manager();
        let first = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        let second = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        let third = manager.create_snapshot(ARCHIVE_PLAN).unwrap();

        assert_eq!((first.id, second.id, third.id), (0, 1, 2));
        assert_eq!(manager.get_snapshots().unwrap().len(), 3);
    }

    #[test]
    fn inspecting_an_incomplete_snapshot_does_not_remove_it() {
        let fs = MockFileSystem::new();
        fs.create_dir_all(Path::new("/backingfiles/snapshots/snap-000001"))
            .unwrap();
        fs.write_bytes("/backingfiles/snapshots/snap-000001/snap.bin", b"partial");
        fs.write_bytes("/backingfiles/cam_disk.bin", b"cam");

        let manager = SnapshotManager::new(
            fs.clone(),
            PathBuf::from("/backingfiles/cam_disk.bin"),
            PathBuf::from("/backingfiles/snapshots"),
        )
        .unwrap();

        assert!(manager.get_snapshots().unwrap().is_empty());
        assert!(fs.exists(Path::new("/backingfiles/snapshots/snap-000001")));
        manager.recover().unwrap();
        assert!(!fs.exists(Path::new("/backingfiles/snapshots/snap-000001")));
    }

    #[test]
    fn handle_prevents_delete_until_drop() {
        let manager = manager();
        let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        let handle = manager.acquire(snapshot.id).unwrap();
        assert!(manager.retire_snapshot(snapshot.id).is_err());
        drop(handle);
        assert!(manager.retire_snapshot(snapshot.id).unwrap());
    }

    #[test]
    fn failure_to_remove_completion_marker_preserves_the_snapshot() {
        let manager = manager();
        let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        manager.fs.fail_removal(&snapshot.toc_path());
        assert!(manager.retire_snapshot(snapshot.id).is_err());
        assert!(manager.fs.exists(&snapshot.toc_path()));
        assert!(manager.fs.exists(&snapshot.image_path()));
        assert_eq!(manager.get_snapshots().unwrap().len(), 1);
    }

    #[test]
    fn failed_snapshot_removal_is_reported_and_recovered() {
        let manager = manager();
        let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        manager.fs.fail_removal(&snapshot.path);
        assert!(manager.retire_snapshot(snapshot.id).is_err());
        assert!(!manager.fs.exists(&snapshot.toc_path()));
        assert!(manager.fs.exists(&snapshot.image_path()));
        assert!(manager.get_snapshots().unwrap().is_empty());
        assert!(manager.recover().is_err());

        manager.fs.allow_removal(&snapshot.path);
        manager.recover().unwrap();
        assert!(manager.get_snapshots().unwrap().is_empty());
        assert!(!manager.fs.exists(&snapshot.path));
    }

    #[test]
    fn failed_reflink_does_not_publish_a_snapshot_or_reuse_its_id() {
        let manager = manager();
        manager.fs.fail_next_reflink();
        assert!(manager
            .create_snapshot(ARCHIVE_PLAN)
            .unwrap_err()
            .to_string()
            .contains("injected reflink failure"));
        assert!(manager.get_snapshots().unwrap().is_empty());
        assert_eq!(manager.create_snapshot(ARCHIVE_PLAN).unwrap().id, 1);
    }

    #[test]
    fn acquire_nonexistent_snapshot_returns_error() {
        let manager = manager();
        assert!(manager.acquire(999).is_err());
    }

    #[test]
    fn multiple_acquires_increment_refcount_and_release_on_drop() {
        let manager = manager();
        let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();

        let handle1 = manager.acquire(snapshot.id).unwrap();
        assert_eq!(manager.get_snapshot(snapshot.id).unwrap().refcount, 1);
        let mut handle2 = manager.acquire(snapshot.id).unwrap();
        assert_eq!(manager.get_snapshot(snapshot.id).unwrap().refcount, 2);

        drop(handle1);
        assert_eq!(manager.get_snapshot(snapshot.id).unwrap().refcount, 1);
        assert!(manager.retire_snapshot(snapshot.id).is_err());

        handle2.release();
        handle2.release();
        assert_eq!(manager.get_snapshot(snapshot.id).unwrap().refcount, 0);
        assert!(manager.retire_snapshot(snapshot.id).unwrap());
    }

    #[test]
    fn handle_access_after_release_returns_error() {
        let manager = manager();
        let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        let mut handle = manager.acquire(snapshot.id).unwrap();

        handle.release();

        assert!(handle.snapshot().is_err());
    }

    #[test]
    fn load_existing_snapshots_and_continue_id_sequence() {
        let fs = MockFileSystem::new();
        let manager1 = manager_with_fs(fs.clone());
        manager1.create_snapshot(ARCHIVE_PLAN).unwrap();
        manager1.create_snapshot(ARCHIVE_PLAN).unwrap();

        let manager2 = SnapshotManager::new(
            fs,
            PathBuf::from("/backingfiles/cam_disk.bin"),
            PathBuf::from("/backingfiles/snapshots"),
        )
        .unwrap();

        assert_eq!(manager2.get_snapshots().unwrap().len(), 2);
        assert_eq!(manager2.create_snapshot(ARCHIVE_PLAN).unwrap().id, 2);
    }

    #[test]
    fn interrupted_deletion_without_toc_is_completed_during_recovery() {
        let fs = MockFileSystem::new();
        fs.create_dir_all(Path::new("/backingfiles/snapshots/snap-000002"))
            .unwrap();
        fs.write_bytes("/backingfiles/snapshots/snap-000002/snap.bin", b"data");
        fs.write_bytes("/backingfiles/cam_disk.bin", b"cam");

        let manager = SnapshotManager::new(
            fs.clone(),
            PathBuf::from("/backingfiles/cam_disk.bin"),
            PathBuf::from("/backingfiles/snapshots"),
        )
        .unwrap();

        assert!(manager.get_snapshots().unwrap().is_empty());
        assert!(fs.exists(Path::new("/backingfiles/snapshots/snap-000002")));
        manager.recover().unwrap();
        assert!(!fs.exists(Path::new("/backingfiles/snapshots/snap-000002")));
    }

    #[test]
    fn complete_snapshot_with_toc_is_loaded() {
        let fs = MockFileSystem::new();
        fs.create_dir_all(Path::new("/backingfiles/snapshots/snap-000003"))
            .unwrap();
        fs.write_bytes("/backingfiles/snapshots/snap-000003/snap.bin", b"data");
        fs.write_bytes("/backingfiles/snapshots/snap-000003/snap.toc", b"");
        fs.write_bytes("/backingfiles/cam_disk.bin", b"cam");

        let manager = SnapshotManager::new(
            fs,
            PathBuf::from("/backingfiles/cam_disk.bin"),
            PathBuf::from("/backingfiles/snapshots"),
        )
        .unwrap();

        let snapshots = manager.get_snapshots().unwrap();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].id, 3);
        assert_eq!(snapshots[0].state(), SnapshotState::Pending);
        assert_eq!(snapshots[0].refcount, 0);
    }

    #[test]
    fn legacy_snapshot_without_metadata_can_be_inspected_without_writing_metadata() {
        let fs = MockFileSystem::new();
        let snap_path = Path::new("/backingfiles/snapshots/snap-000005");
        fs.create_dir_all(snap_path).unwrap();
        fs.write_bytes(snap_path.join("snap.bin"), b"legacy");
        fs.write_bytes(snap_path.join("snap.toc"), b"");
        fs.write_bytes("/backingfiles/cam_disk.bin", b"cam");

        let manager = SnapshotManager::new(
            fs.clone(),
            PathBuf::from("/backingfiles/cam_disk.bin"),
            PathBuf::from("/backingfiles/snapshots"),
        )
        .unwrap();

        let snapshots = manager.get_snapshots().unwrap();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].id, 5);
        assert!(!fs.exists(&snap_path.join("metadata.json")));
    }

    #[test]
    fn invalid_snapshot_names_are_ignored() {
        let fs = MockFileSystem::new();
        fs.create_dir_all(Path::new("/backingfiles/snapshots/snap-not-a-number"))
            .unwrap();
        fs.write_bytes("/backingfiles/snapshots/snap-not-a-number/snap.toc", b"");
        fs.write_bytes("/backingfiles/cam_disk.bin", b"cam");

        let manager = SnapshotManager::new(
            fs,
            PathBuf::from("/backingfiles/cam_disk.bin"),
            PathBuf::from("/backingfiles/snapshots"),
        )
        .unwrap();

        assert!(manager.get_snapshots().unwrap().is_empty());
    }

    #[test]
    fn process_lock_blocks_other_managers_until_handle_release() {
        let fs = MockFileSystem::new();
        let manager1 = manager_with_fs(fs.clone());
        manager1.create_snapshot(ARCHIVE_PLAN).unwrap();
        let mut handle = manager1.acquire(0).unwrap();
        let manager2 = manager_with_fs(fs);

        let snapshot = manager2.get_snapshots().unwrap().pop().unwrap();
        assert_eq!(snapshot.state(), SnapshotState::Archiving);
        assert!(manager2.acquire(0).is_err());
        assert!(manager2.retire_snapshot(0).is_err());

        handle.release();
        assert_eq!(
            manager2.get_snapshots().unwrap()[0].state(),
            SnapshotState::Pending
        );
        assert!(manager2.retire_snapshot(0).unwrap());
        assert!(manager1.acquire(0).is_err());
        assert!(manager1.get_snapshots().unwrap().is_empty());
    }

    #[test]
    fn separate_managers_allocate_distinct_snapshot_ids() {
        let fs = MockFileSystem::new();
        let manager1 = manager_with_fs(fs.clone());
        let manager2 = manager_with_fs(fs);
        assert_eq!(manager1.create_snapshot(ARCHIVE_PLAN).unwrap().id, 0);
        assert_eq!(manager2.create_snapshot(ARCHIVE_PLAN).unwrap().id, 1);
        assert_eq!(manager1.create_snapshot(ARCHIVE_PLAN).unwrap().id, 2);
        assert_eq!(manager2.get_snapshots().unwrap().len(), 3);
    }

    #[test]
    fn deleted_snapshot_ids_are_not_reused_by_stale_or_new_managers() {
        let fs = MockFileSystem::new();
        let first = manager_with_fs(fs.clone());
        let stale = manager_with_fs(fs.clone());
        let snapshot = first.create_snapshot(ARCHIVE_PLAN).unwrap();
        first.retire_snapshot(snapshot.id).unwrap();
        assert_eq!(stale.create_snapshot(ARCHIVE_PLAN).unwrap().id, 1);
        assert!(first.acquire(snapshot.id).is_err());
        stale.retire_snapshot(1).unwrap();
        assert_eq!(
            manager_with_fs(fs)
                .create_snapshot(ARCHIVE_PLAN)
                .unwrap()
                .id,
            2
        );
    }

    #[test]
    fn corrupt_snapshot_id_counter_fails_loudly() {
        let manager = manager();
        manager
            .fs
            .write_bytes(manager.snapshots_path.join(".next-id"), b"broken");
        assert!(manager.create_snapshot(ARCHIVE_PLAN).is_err());
        assert!(manager.get_snapshots().is_err());
    }

    #[test]
    fn catalog_lock_protects_snapshot_being_created() {
        let fs = MockFileSystem::new();
        let manager = manager_with_fs(fs.clone());
        let catalog_lock = manager.lock_catalog().unwrap();
        let path = Path::new("/backingfiles/snapshots/snap-000000");
        fs.create_dir_all(path).unwrap();
        fs.write_bytes(path.join("snap.bin"), b"partial");

        assert!(SnapshotManager::new(
            fs.clone(),
            manager.cam_disk_path.clone(),
            manager.snapshots_path.clone()
        )
        .is_err());
        assert!(manager.get_snapshots().is_err());
        assert!(manager.create_snapshot(ARCHIVE_PLAN).is_err());
        assert!(manager.retire_snapshot(0).is_err());
        assert!(manager.acquire(0).is_err());
        assert!(fs.exists(&path.join("snap.bin")));

        drop(catalog_lock);
        assert!(manager.get_snapshots().unwrap().is_empty());
        assert!(fs.exists(path));
        manager.recover().unwrap();
        assert!(!fs.exists(path));
        assert_eq!(manager.create_snapshot(ARCHIVE_PLAN).unwrap().id, 1);
    }

    #[test]
    fn locked_incomplete_snapshot_is_preserved() {
        let fs = MockFileSystem::new();
        let manager = manager_with_fs(fs.clone());
        let path = Path::new("/backingfiles/snapshots/snap-000000");
        fs.create_dir_all(path).unwrap();
        fs.write_bytes(path.join("snap.bin"), b"partial");
        let lock = fs.try_lock(&path.join("snap.lock")).unwrap().unwrap();

        assert!(manager.get_snapshots().unwrap().is_empty());
        assert!(fs.exists(&path.join("snap.bin")));
        drop(lock);
        assert!(manager.get_snapshots().unwrap().is_empty());
        manager.recover().unwrap();
        assert!(!fs.exists(path));
    }

    #[test]
    fn complete_snapshot_missing_image_fails_loudly() {
        let fs = MockFileSystem::new();
        let manager = manager_with_fs(fs.clone());
        let snapshot = manager.create_snapshot(ARCHIVE_PLAN).unwrap();
        fs.remove_file(&snapshot.image_path()).unwrap();
        assert!(manager.get_snapshots().is_err());
        assert!(manager.acquire(snapshot.id).is_err());
        assert!(fs.exists(&snapshot.toc_path()));
    }
}
