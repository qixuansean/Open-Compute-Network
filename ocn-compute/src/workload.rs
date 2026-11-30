//! Offloadable workload kinds understood by the task server.
//!
//! The wire id carried by `TaskRequestFrame.task_kind` is the stable contract. A server
//! rejects any kind it does not implement with `UNSUPPORTED_TASK`; it never falls back to
//! guessing what the payload means.

use ocn_core::task_wire::TASK_KIND_BATCH_HASH;

/// Wire id of the deterministic NPC pathfinding workload.
pub const TASK_KIND_NPC_AI: u16 = 16;

/// Stable workload ids carried by `TaskRequestFrame.task_kind`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkloadKind {
    BatchHash,
    NpcAi,
    Unknown(u16),
}

impl WorkloadKind {
    /// Map a wire id to a known kind, preserving unknown ids.
    pub fn from_wire(kind: u16) -> Self {
        match kind {
            TASK_KIND_BATCH_HASH => Self::BatchHash,
            TASK_KIND_NPC_AI => Self::NpcAi,
            other => Self::Unknown(other),
        }
    }

    /// Wire id of this kind.
    pub fn wire_id(self) -> u16 {
        match self {
            Self::BatchHash => TASK_KIND_BATCH_HASH,
            Self::NpcAi => TASK_KIND_NPC_AI,
            Self::Unknown(other) => other,
        }
    }

    /// Whether this build can execute the kind.
    pub fn is_supported(self) -> bool {
        matches!(self, Self::BatchHash | Self::NpcAi)
    }

    /// Stable name used in logs and capability advertising.
    pub fn name(self) -> &'static str {
        match self {
            Self::BatchHash => "batch_hash",
            Self::NpcAi => "npc_ai",
            Self::Unknown(_) => "unknown",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_hash_kind_roundtrips() {
        let kind = WorkloadKind::from_wire(TASK_KIND_BATCH_HASH);
        assert_eq!(kind, WorkloadKind::BatchHash);
        assert_eq!(kind.wire_id(), TASK_KIND_BATCH_HASH);
        assert!(kind.is_supported());
        assert_eq!(kind.name(), "batch_hash");
    }

    #[test]
    fn unknown_kind_is_preserved_and_unsupported() {
        let kind = WorkloadKind::from_wire(4242);
        assert_eq!(kind, WorkloadKind::Unknown(4242));
        assert_eq!(kind.wire_id(), 4242);
        assert!(!kind.is_supported());
        assert_eq!(kind.name(), "unknown");
    }
}
