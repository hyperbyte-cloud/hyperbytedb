//! A node that starts with no data in a cluster owes itself a copy of the
//! rows its peers store.
//!
//! Without sharding every node stores every row. A node that joined, or came
//! back on an empty volume, was brought up to date from a peer's WAL alone,
//! and a peer trims its WAL as it flushes: everything flushed before the node
//! arrived never reached it, while it reported itself in sync.
//!
//! The debt is a file in the data directory, so a restart part way through
//! still owes the copy, and a wiped volume starts over.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

const MARKER: &str = "rows-copy-pending";

/// Whether this node still has to copy its peers' stored rows. The default
/// owes nothing.
#[derive(Clone, Debug, Default)]
pub struct RowsCopy {
    marker: Option<PathBuf>,
    pending: Arc<AtomicBool>,
}

impl RowsCopy {
    /// `raft_dir` is `<data>/raft`; the marker is kept in `<data>`.
    #[must_use]
    pub fn open(raft_dir: &str) -> Self {
        let marker = Path::new(raft_dir).parent().map(|d| d.join(MARKER));
        let pending = marker.as_ref().is_some_and(|m| m.is_file());
        Self {
            marker,
            pending: Arc::new(AtomicBool::new(pending)),
        }
    }

    #[must_use]
    pub fn is_pending(&self) -> bool {
        self.pending.load(Ordering::SeqCst)
    }

    /// Owe a copy, durably, before anything else is stored: what is stored
    /// first would make the node look like one that has its data.
    ///
    /// # Errors
    /// The marker could not be written.
    pub fn owe(&self) -> std::io::Result<()> {
        if let Some(marker) = &self.marker {
            if let Some(dir) = marker.parent() {
                std::fs::create_dir_all(dir)?;
            }
            std::fs::File::create(marker)?.sync_all()?;
            sync_parent(marker)?;
        }
        self.pending.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// # Errors
    /// The marker could not be removed; the copy is then still owed.
    pub fn done(&self) -> std::io::Result<()> {
        if let Some(marker) = &self.marker {
            match std::fs::remove_file(marker) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
                _ => sync_parent(marker)?,
            }
        }
        self.pending.store(false, Ordering::SeqCst);
        Ok(())
    }
}

fn sync_parent(path: &Path) -> std::io::Result<()> {
    match path.parent() {
        Some(dir) => std::fs::File::open(dir)?.sync_all(),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::RowsCopy;

    #[test]
    fn a_copy_is_owed_across_restarts_until_it_is_done() {
        let dir = tempfile::tempdir().unwrap();
        let raft = dir.path().join("data/raft");
        let raft = raft.to_str().unwrap();
        assert!(!RowsCopy::open(raft).is_pending());
        RowsCopy::open(raft).owe().unwrap();
        let again = RowsCopy::open(raft);
        assert!(again.is_pending());
        again.done().unwrap();
        assert!(!again.is_pending());
        assert!(!RowsCopy::open(raft).is_pending());
        // Nothing left to remove: still done.
        again.done().unwrap();
    }
}
