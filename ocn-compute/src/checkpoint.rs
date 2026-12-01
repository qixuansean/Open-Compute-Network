use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;

/// Generic partial-result envelope for a task that can be split into parts.
///
/// Workloads that can resume decide what a "part" means; the shard runner stores one
/// verified part per index and skips indices that are already present.
#[derive(Default, Serialize, Deserialize)]
pub struct TaskCheckpoint {
    pub parts: BTreeMap<usize, Vec<u8>>,
}

impl TaskCheckpoint {
    pub fn load(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let bytes = std::fs::read(path)
            .with_context(|| format!("read checkpoint {}", path.display()))?;
        if bytes.is_empty() {
            return Ok(Self::default());
        }
        serde_json::from_slice(&bytes)
            .with_context(|| format!("parse checkpoint {}", path.display()))
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        std::fs::write(path, serde_json::to_vec_pretty(self)?)?;
        Ok(())
    }

    pub fn get(&self, index: usize) -> Option<&[u8]> {
        self.parts.get(&index).map(Vec::as_slice)
    }

    pub fn insert(&mut self, index: usize, result: Vec<u8>) {
        self.parts.insert(index, result);
    }

    pub fn len(&self) -> usize {
        self.parts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_roundtrips_and_tracks_parts() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("target")
            .join("test-tmp")
            .join(format!("checkpoint-{}-{unique}.json", std::process::id()));

        let mut checkpoint = TaskCheckpoint::load(&path).expect("load missing");
        assert!(checkpoint.is_empty());
        checkpoint.insert(0, b"zero".to_vec());
        checkpoint.insert(2, b"two".to_vec());
        checkpoint.save(&path).expect("save");

        let loaded = TaskCheckpoint::load(&path).expect("reload");
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded.get(0), Some(b"zero".as_slice()));
        assert_eq!(loaded.get(2), Some(b"two".as_slice()));
        assert_eq!(loaded.get(1), None);
        let _ = std::fs::remove_file(&path);
    }
}
