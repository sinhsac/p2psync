//! Conflict detection and resolution policy.
//!
//! Rules (from design):
//! - Peer has newer version (dominates) -> pull
//! - Local has newer version -> push
//! - Same version -> no-op
//! - Concurrent versions -> keep both (create conflict copy)
//! - Delete vs unmodified -> apply tombstone
//! - Delete vs modify -> conflict, do not auto-delete new content
//!
//! Never use wall-clock timestamps to resolve concurrent edits.

use crate::types::{FileVersion, VectorClock};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionRelation {
    /// Local is a descendant of remote (or equal with local progress).
    LocalDominates,
    /// Remote is a descendant of local.
    RemoteDominates,
    /// Identical vector clocks.
    Equal,
    /// Concurrent independent changes.
    Concurrent,
}

/// Compare two versions using their vector clocks.
pub fn compare_versions(local: &VectorClock, remote: &VectorClock) -> VersionRelation {
    if local.semantically_equal(remote) {
        return VersionRelation::Equal;
    }
    let local_dom = local.ge_all(remote);
    let remote_dom = remote.ge_all(local);
    match (local_dom, remote_dom) {
        (true, false) => VersionRelation::LocalDominates,
        (false, true) => VersionRelation::RemoteDominates,
        (true, true) => VersionRelation::Equal,
        (false, false) => VersionRelation::Concurrent,
    }
}

/// Suggested action after comparing local and remote versions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConflictAction {
    /// No action needed.
    None,
    /// Download and apply remote version.
    PullRemote,
    /// Upload local version to peer.
    PushLocal,
    /// Keep both: rename remote into a conflict file.
    KeepBoth { conflict_suffix: String },
    /// Apply deletion (tombstone).
    ApplyTombstone,
}

/// Decide action given local and remote file versions.
pub fn resolve(
    local: Option<&FileVersion>,
    remote: Option<&FileVersion>,
    remote_device_name: &str,
) -> ConflictAction {
    match (local, remote) {
        (None, None) => ConflictAction::None,
        (None, Some(r)) if r.deleted => ConflictAction::ApplyTombstone,
        (None, Some(_)) => ConflictAction::PullRemote,
        (Some(l), None) if l.deleted => ConflictAction::None,
        (Some(_), None) => ConflictAction::PushLocal,
        (Some(l), Some(r)) => match compare_versions(&l.vector_clock, &r.vector_clock) {
            VersionRelation::Equal => {
                if l.deleted == r.deleted {
                    ConflictAction::None
                } else {
                    ConflictAction::KeepBoth {
                        conflict_suffix: format!(
                            ".conflict-{}-{}",
                            remote_device_name,
                            simple_date()
                        ),
                    }
                }
            }
            VersionRelation::LocalDominates => ConflictAction::PushLocal,
            VersionRelation::RemoteDominates => {
                if r.deleted {
                    ConflictAction::ApplyTombstone
                } else {
                    ConflictAction::PullRemote
                }
            }
            VersionRelation::Concurrent => ConflictAction::KeepBoth {
                conflict_suffix: format!(".conflict-{}-{}", remote_device_name, simple_date()),
            },
        },
    }
}

/// Build conflict filename: report.docx -> report.conflict-deviceB-20261211.docx
pub fn conflict_path(relative_path: &str, suffix: &str) -> String {
    if let Some(dot) = relative_path.rfind('.') {
        let (stem, ext) = relative_path.split_at(dot);
        format!("{}{}{}", stem, suffix, ext)
    } else {
        format!("{}{}", relative_path, suffix)
    }
}

fn simple_date() -> String {
    chrono::Utc::now().format("%Y%m%d").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::VectorClock;

    #[test]
    fn concurrent_clocks() {
        let mut a = VectorClock::new();
        a.increment("dev-a");
        let mut b = VectorClock::new();
        b.increment("dev-b");
        assert_eq!(compare_versions(&a, &b), VersionRelation::Concurrent);
    }

    #[test]
    fn dominates() {
        let mut a = VectorClock::new();
        a.increment("dev-a");
        let mut b = a.clone();
        b.increment("dev-a");
        assert_eq!(compare_versions(&b, &a), VersionRelation::LocalDominates);
    }

    fn make_ver(vc: VectorClock, deleted: bool) -> FileVersion {
        FileVersion {
            version_id: crate::types::VersionId::new(),
            file_id: "f1".into(),
            event_id: "e1".into(),
            origin_device_id: crate::types::DeviceId("dev-a".into()),
            vector_clock: vc,
            content_hash: vec![1, 2, 3],
            file_size: 10,
            modified_at: 100,
            deleted,
            created_at: 100,
        }
    }

    #[test]
    fn delete_vs_unmodified_applies_tombstone() {
        let mut vc_local = VectorClock::new();
        vc_local.increment("dev-a");
        let mut vc_remote = vc_local.clone();
        vc_remote.increment("dev-b");

        let local = make_ver(vc_local, false);
        let remote = make_ver(vc_remote, true);
        assert_eq!(
            resolve(Some(&local), Some(&remote), "dev-b"),
            ConflictAction::ApplyTombstone
        );
    }

    #[test]
    fn delete_vs_concurrent_modify_keeps_both() {
        let mut vc_base = VectorClock::new();
        vc_base.increment("dev-a");
        let mut vc_local = vc_base.clone();
        vc_local.increment("dev-a");
        let mut vc_remote = vc_base.clone();
        vc_remote.increment("dev-b");

        let local = make_ver(vc_local, false);
        let remote = make_ver(vc_remote, true);
        assert!(matches!(
            resolve(Some(&local), Some(&remote), "dev-b"),
            ConflictAction::KeepBoth { .. }
        ));
    }
}
