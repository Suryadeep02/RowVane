use crate::{cli::ServeConfig, gateway::GatewayDirectory, session::mount_id};
use serde::Serialize;
use std::{env::consts, fs, os::unix::ffi::OsStrExt, path::Path};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Reason {
    Qualified,
    DirectoryUnavailable,
    MountTableUnavailable,
    MountIdUnavailable,
    MountRecordUnavailable,
    FilesystemNotExt4,
    MountReadOnly,
    FilesystemReadOnly,
    NestedMount,
    SeparateMount,
}

impl Reason {
    pub(super) fn remedy(self) -> &'static str {
        match self {
            Self::Qualified => "",
            Self::DirectoryUnavailable => "select accessible private workspace directories",
            Self::MountIdUnavailable
            | Self::MountRecordUnavailable
            | Self::MountTableUnavailable => {
                "make /proc/self/mountinfo and /proc/self/fdinfo available in the daemon's mount namespace"
            }
            Self::NestedMount => "move descendant mounts outside the workspace directories",
            Self::FilesystemNotExt4
            | Self::MountReadOnly
            | Self::FilesystemReadOnly
            | Self::SeparateMount => {
                "place the engine, runtime, and gateway on the same writable local ext4 mount"
            }
        }
    }
}

#[derive(Serialize, Copy, Clone)]
#[serde(rename_all = "snake_case")]
enum Role {
    Engine,
    Runtime,
    Gateway,
}

#[derive(Debug, Eq, PartialEq, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum Filesystem {
    Ext4,
    Overlay,
    Tmpfs,
    Btrfs,
    Xfs,
    Nfs,
    Other,
}

impl Filesystem {
    fn from_mount(value: &[u8]) -> Self {
        match value {
            b"ext4" => Self::Ext4,
            b"overlay" => Self::Overlay,
            b"tmpfs" => Self::Tmpfs,
            b"btrfs" => Self::Btrfs,
            b"xfs" => Self::Xfs,
            b"nfs" | b"nfs4" => Self::Nfs,
            _ => Self::Other,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Copy, Clone, Serialize)]
struct MountFacts {
    filesystem: Filesystem,
    mount_writable: bool,
    filesystem_writable: bool,
}

#[derive(Serialize)]
pub(super) struct Assessment {
    architecture: &'static str,
    pub(super) reason: Reason,
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<Role>,
    #[serde(flatten)]
    facts: Option<MountFacts>,
}

impl Assessment {
    fn new(reason: Reason, role: Option<Role>, facts: Option<MountFacts>) -> Self {
        Self {
            architecture: consts::ARCH,
            reason,
            role,
            facts,
        }
    }
}

pub(super) fn assess(config: &ServeConfig) -> Assessment {
    let paths = [
        (Role::Engine, Some(config.data_dir.as_path())),
        (Role::Runtime, Some(config.runtime_dir.as_path())),
        (Role::Gateway, config.gateway_dir.as_deref()),
    ];
    let mut directories = Vec::new();
    for (role, path) in paths {
        let Some(path) = path else { continue };
        let Ok(directory) = GatewayDirectory::open(path) else {
            return Assessment::new(Reason::DirectoryUnavailable, Some(role), None);
        };
        directories.push((role, directory));
    }
    assess_directories(
        directories
            .iter()
            .map(|(role, directory)| (*role, directory)),
    )
}

pub(super) fn assess_pinned(
    engine: Option<&GatewayDirectory>,
    runtime: &GatewayDirectory,
    gateway: Option<&GatewayDirectory>,
) -> Assessment {
    let Some(engine) = engine else {
        return Assessment::new(Reason::DirectoryUnavailable, Some(Role::Engine), None);
    };
    let roots = [
        (Role::Engine, Some(engine)),
        (Role::Runtime, Some(runtime)),
        (Role::Gateway, gateway),
    ];
    assess_directories(
        roots
            .into_iter()
            .filter_map(|(role, directory)| directory.map(|directory| (role, directory))),
    )
}

fn assess_directories<'a>(
    directories: impl Iterator<Item = (Role, &'a GatewayDirectory)>,
) -> Assessment {
    // Keep the descriptors live while reading mountinfo so their IDs cannot be reused.
    let Ok(mounts) = fs::read("/proc/self/mountinfo") else {
        return Assessment::new(Reason::MountTableUnavailable, None, None);
    };
    let mut selected = None;
    let mut facts = None;
    for (role, directory) in directories {
        if directory.verify().is_err() {
            return Assessment::new(Reason::DirectoryUnavailable, Some(role), None);
        }
        let Some(id) = mount_id(&directory.folder) else {
            return Assessment::new(Reason::MountIdUnavailable, Some(role), None);
        };
        let info = inspect_mount(&mounts, &id, &directory.path);
        if info.reason != Reason::Qualified {
            return Assessment::new(info.reason, Some(role), info.facts);
        }
        // Distinct ext4 mounts can alias a directory despite disjoint visible paths.
        if selected.as_ref().is_some_and(|first| first != &id) {
            return Assessment::new(Reason::SeparateMount, Some(role), info.facts);
        }
        selected.get_or_insert(id);
        facts = info.facts;
    }
    Assessment::new(Reason::Qualified, None, facts)
}

fn descendant_prefix(root: &Path) -> Vec<u8> {
    // Linux escapes these four characters in mountinfo path fields.
    let mut prefix = Vec::new();
    for &byte in root.as_os_str().as_bytes() {
        match byte {
            b' ' => prefix.extend_from_slice(b"\\040"),
            b'\t' => prefix.extend_from_slice(b"\\011"),
            b'\n' => prefix.extend_from_slice(b"\\012"),
            b'\\' => prefix.extend_from_slice(b"\\134"),
            _ => prefix.push(byte),
        }
    }
    if !prefix.ends_with(b"/") {
        prefix.push(b'/');
    }
    prefix
}

struct MountInfo {
    reason: Reason,
    facts: Option<MountFacts>,
}

fn inspect_mount(records: &[u8], selected_mount: &[u8], root: &Path) -> MountInfo {
    let prefix = descendant_prefix(root);
    let mut facts = None;
    let mut nested = false;
    for record in records.split(|&byte| byte == b'\n') {
        let mut fields = record.split(|&byte| byte == b' ');
        let (Some(id), Some(mountpoint), Some(options)) =
            (fields.next(), fields.nth(3), fields.next())
        else {
            continue;
        };
        if mountpoint.len() > prefix.len() && mountpoint.starts_with(&prefix) {
            nested = true;
        }
        if id != selected_mount {
            continue;
        }
        // The filesystem, source and superblock options follow the separator.
        if fields.any(|field| field == b"-")
            && let (Some(filesystem), Some(superblock)) = (fields.next(), fields.nth(1))
        {
            facts = Some(MountFacts {
                filesystem: Filesystem::from_mount(filesystem),
                mount_writable: writable(options),
                filesystem_writable: writable(superblock),
            });
        }
    }
    let reason = match facts {
        _ if nested => Reason::NestedMount,
        None => Reason::MountRecordUnavailable,
        Some(mount) if mount.filesystem != Filesystem::Ext4 => Reason::FilesystemNotExt4,
        Some(mount) if !mount.mount_writable => Reason::MountReadOnly,
        Some(mount) if !mount.filesystem_writable => Reason::FilesystemReadOnly,
        Some(_) => Reason::Qualified,
    };
    MountInfo { reason, facts }
}

fn writable(options: &[u8]) -> bool {
    options
        .split(|&byte| byte == b',')
        .any(|flag| flag == b"rw")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requires_the_selected_mount_to_be_writable_ext4() {
        let root = Path::new("/vol/engine");
        let records = b"41 1 254:1 / /vol rw,relatime master:1 - ext4 /dev/vda1 rw,discard\n\
                        43 1 0:1 / /tmp rw - overlay overlay rw\n\
                        44 1 254:2 / /other rw - ext3 /dev/vda2 rw\n\
                        45 1 254:1 / /readonly ro - ext4 /dev/vda1 rw\n\
                        46 1 254:3 / /readonly-device rw - ext4 /dev/vda3 ro";
        for (id, reason, filesystem) in [
            (b"41", Reason::Qualified, Some(Filesystem::Ext4)),
            (b"43", Reason::FilesystemNotExt4, Some(Filesystem::Overlay)),
            (b"44", Reason::FilesystemNotExt4, Some(Filesystem::Other)),
            (b"45", Reason::MountReadOnly, Some(Filesystem::Ext4)),
            (b"46", Reason::FilesystemReadOnly, Some(Filesystem::Ext4)),
            (b"99", Reason::MountRecordUnavailable, None),
        ] {
            let result = inspect_mount(records, id, root);
            assert_eq!(result.reason, reason);
            assert_eq!(result.facts.map(|facts| facts.filesystem), filesystem);
        }
    }

    #[test]
    fn refuses_nested_mounts_with_escaped_workspace_paths() {
        let records = b"41 1 254:1 / /vol rw - ext4 /dev/vda1 rw\n\
                        42 41 0:2 / /vol/other\\040engine/wal rw - tmpfs tmpfs rw\n\
                        43 41 0:3 / /vol/safe-engine-extra/wal rw - tmpfs tmpfs rw";
        assert_eq!(
            inspect_mount(records, b"41", Path::new("/vol/other engine")).reason,
            Reason::NestedMount
        );
        assert_eq!(
            inspect_mount(records, b"41", Path::new("/vol/safe-engine")).reason,
            Reason::Qualified
        );
    }

    #[test]
    fn reports_both_writable_flags_without_echoing_mount_fields() {
        let records = b"77 1 254:1 / /private-root rw master:1 - fuse.secret private-device ro\n\
                        78 1 254:2 / /broken rw - ext4 private-device\n";
        let mounted = inspect_mount(records, b"77", Path::new("/private-root/runtime"));
        let report = serde_json::to_value(Assessment::new(
            mounted.reason,
            Some(Role::Runtime),
            mounted.facts,
        ))
        .unwrap();
        assert_eq!(report["reason"], "filesystem_not_ext4");
        assert_eq!(report["role"], "runtime");
        assert_eq!(report["filesystem"], "other");
        assert_eq!(report["mount_writable"], true);
        assert_eq!(report["filesystem_writable"], false);
        assert!(!report.to_string().contains("private-"));
        assert!(!report.to_string().contains("secret"));
        let missing_options = inspect_mount(records, b"78", Path::new("/broken/engine"));
        assert_eq!(missing_options.reason, Reason::MountRecordUnavailable);
        assert!(missing_options.facts.is_none());
    }

    #[test]
    fn recognizes_descendants_of_workspace_paths_with_non_utf8_and_escaped_bytes() {
        use std::ffi::OsStr;

        let records = b"41 1 254:1 / /vol rw - ext4 /dev/vda1 rw\n\
                        42 41 0:2 / /vol/r\\011\\012\\134\xff/parts rw - tmpfs tmpfs rw";
        let root = Path::new(OsStr::from_bytes(b"/vol/r\t\n\\\xff"));
        let result = inspect_mount(records, b"41", root);
        assert_eq!(result.reason, Reason::NestedMount);
        assert_eq!(result.facts.unwrap().filesystem, Filesystem::Ext4);
    }
}
