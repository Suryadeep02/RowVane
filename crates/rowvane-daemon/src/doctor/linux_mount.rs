use crate::{cli::ServeConfig, gateway::GatewayDirectory};
use std::{fs, io, os::fd::AsRawFd, os::unix::ffi::OsStrExt, path::Path};

pub(super) fn qualifies(config: &ServeConfig) -> bool {
    let roots = [config.data_dir.as_path(), config.runtime_dir.as_path()]
        .into_iter()
        .chain(config.gateway_dir.as_deref());
    let Ok(directories) = roots
        .map(GatewayDirectory::open)
        .collect::<io::Result<Vec<_>>>()
    else {
        return false;
    };
    // Keep the descriptors live while reading mountinfo so their IDs cannot be reused.
    let Ok(mounts) = fs::read("/proc/self/mountinfo") else {
        return false;
    };
    let Some((engine, other)) = directories.split_first() else {
        return false;
    };
    let Some(selected) = mount_id(engine) else {
        return false;
    };
    // Distinct ext4 mounts can alias a directory despite disjoint visible paths.
    mount_qualifies(&mounts, &selected, &engine.path)
        && other.iter().all(|directory| {
            mount_id(directory).as_deref() == Some(selected.as_slice())
                && mount_qualifies(&mounts, &selected, &directory.path)
        })
}

fn mount_id(directory: &GatewayDirectory) -> Option<Vec<u8>> {
    let fd = directory.folder.as_raw_fd();
    let fdinfo = fs::read(format!("/proc/self/fdinfo/{fd}")).ok()?;
    fdinfo
        .split(|&byte| byte == b'\n')
        .find_map(|line| line.strip_prefix(b"mnt_id:"))
        .and_then(|field| {
            field
                .split(u8::is_ascii_whitespace)
                .find(|id| !id.is_empty())
        })
        .map(ToOwned::to_owned)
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

fn mount_qualifies(records: &[u8], selected_mount: &[u8], root: &Path) -> bool {
    let prefix = descendant_prefix(root);
    let mut qualified = false;
    for record in records.split(|&byte| byte == b'\n') {
        let mut fields = record.split(|&byte| byte == b' ');
        let (Some(id), Some(mountpoint), Some(options)) =
            (fields.next(), fields.nth(3), fields.next())
        else {
            continue;
        };
        if mountpoint.len() > prefix.len() && mountpoint.starts_with(&prefix) {
            return false;
        }
        if id != selected_mount {
            continue;
        }
        // The filesystem, source and superblock options follow the separator.
        if fields.any(|field| field == b"-") {
            qualified = fields.next() == Some(b"ext4".as_slice())
                && options
                    .split(|&byte| byte == b',')
                    .any(|flag| flag == b"rw")
                && fields.nth(1).is_some_and(|options| {
                    options
                        .split(|&byte| byte == b',')
                        .any(|flag| flag == b"rw")
                });
        }
    }
    qualified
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
        assert!(mount_qualifies(records, b"41", root));
        for id in [b"43", b"44", b"45", b"46", b"99"] {
            assert!(!mount_qualifies(records, id, root));
        }
    }

    #[test]
    fn refuses_nested_mounts_with_escaped_workspace_paths() {
        let records = b"41 1 254:1 / /vol rw - ext4 /dev/vda1 rw\n\
                        42 41 0:2 / /vol/other\\040engine/wal rw - tmpfs tmpfs rw\n\
                        43 41 0:3 / /vol/safe-engine-extra/wal rw - tmpfs tmpfs rw";
        assert!(!mount_qualifies(
            records,
            b"41",
            Path::new("/vol/other engine")
        ));
        assert!(mount_qualifies(
            records,
            b"41",
            Path::new("/vol/safe-engine")
        ));
    }
}
