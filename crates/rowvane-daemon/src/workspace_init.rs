use crate::{
    catalog_apply::{InstalledCatalog, Manifest},
    demo,
    gateway::GatewayDirectory,
    session,
    startup_config::{StartupConfig, config_path},
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id},
    storage::{EngineStore, StoreOptions},
};
use serde::Serialize;
use std::{
    ffi::{CStr, CString},
    fs, io,
    net::SocketAddr,
    os::{
        fd::AsRawFd,
        unix::{ffi::OsStrExt, fs::MetadataExt},
    },
    path::{Path, PathBuf},
};

#[derive(Serialize)]
pub(crate) struct InitializedWorkspace {
    instance_id: Id,
    published_commit: DecimalU64,
    config_path: PathBuf,
    #[serde(skip_serializing_if = "Option::is_none")]
    catalog: Option<InstalledCatalog>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sample: Option<&'static str>,
}

pub(crate) enum Seed<'a> {
    Empty,
    Catalog(&'a Path),
    Revenue,
}

pub(crate) fn initialize(
    workspace: &Path,
    bind: SocketAddr,
    use_gateway: bool,
    console: Option<&Path>,
    seed: Seed<'_>,
) -> Result<InitializedWorkspace> {
    let parent = workspace
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = workspace.file_name().ok_or_else(invalid_target)?;
    let destination = CString::new(name.as_bytes()).map_err(|_| invalid_target())?;
    let canonical_parent = parent.canonicalize().map_err(|_| invalid_target())?;
    let bound = GatewayDirectory::open(&canonical_parent).map_err(|_| invalid_target())?;
    check_parent(&bound).map_err(|_| {
        Error::new(
            "WORKSPACE_PARENT_UNSAFE",
            "select a parent controlled by your account or a trusted sticky temporary directory",
        )
    })?;
    let workspace = bound.path.join(name);
    match workspace.symlink_metadata() {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        _ => return Err(invalid_target()),
    }
    let startup = StartupConfig::new(bind, use_gateway, console, None, None)?;
    let manifest = match seed {
        Seed::Catalog(path) => Some(Manifest::read(path)?),
        Seed::Empty | Seed::Revenue => None,
    };
    let revenue = matches!(seed, Seed::Revenue);
    let config_path = config_path(&workspace)?;

    let mut stage = Stage::new(bound).map_err(staging_failed)?;
    let data = stage.directory.path.join("engine");
    let gateway = use_gateway
        .then(|| session::private_child(&stage.directory, c"gateway"))
        .transpose()
        .map_err(staging_failed)?;
    let identity = Id::new(&session::random_id().map_err(staging_failed)?)?;
    let mut store = EngineStore::initialize(&data, identity, StoreOptions::default())?;
    let catalog = manifest
        .map(|manifest| manifest.install_fresh(&mut store))
        .transpose()?;
    if revenue {
        demo::install_revenue_tables(&mut store)?;
    }
    let result = InitializedWorkspace {
        instance_id: store.instance_id().clone(),
        published_commit: DecimalU64::new(store.published_commit()),
        config_path,
        catalog,
        sample: revenue.then_some("revenue"),
    };
    drop(store);

    startup.install(&stage.directory)?;
    if let Some(gateway) = &gateway {
        gateway
            .verify()
            .and_then(|()| gateway.folder.sync_all())
            .map_err(staging_failed)?;
    }
    stage.publish(parent, &destination).map_err(|error| {
        if error.kind() == io::ErrorKind::AlreadyExists {
            invalid_target()
        } else {
            staging_failed(error)
        }
    })?;
    Ok(result)
}

struct Stage {
    parent: GatewayDirectory,
    directory: GatewayDirectory,
    name: CString,
    installed: bool,
}

impl Stage {
    fn new(parent: GatewayDirectory) -> io::Result<Self> {
        check_parent(&parent)?;
        let name = CString::new(format!(
            ".rowvane-workspace-{}.partial",
            session::random_id()?
        ))?;
        // SAFETY: the directory descriptor and fixed-depth component remain live.
        if unsafe { libc::mkdirat(parent.folder.as_raw_fd(), name.as_ptr(), 0o700) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let directory = match session::read_private_child(&parent, &name) {
            Ok(directory) => directory,
            Err(error) => {
                // SAFETY: the descriptor and name remain live. Only the new empty stage is removed.
                unsafe {
                    libc::unlinkat(parent.folder.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR);
                }
                return Err(error);
            }
        };
        Ok(Self {
            parent,
            directory,
            name,
            installed: false,
        })
    }

    fn publish(&mut self, requested_parent: &Path, destination: &CStr) -> io::Result<()> {
        self.directory.folder.sync_all()?;
        check_parent(&self.parent)?;
        self.directory.verify()?;
        if requested_parent.canonicalize()? != self.parent.path {
            return Err(io::Error::other(
                "workspace destination changed during preparation",
            ));
        }
        session::rename_directory_noreplace(&self.parent.folder, &self.name, destination)?;
        self.installed = true;
        let expected = self.directory.folder.metadata()?;
        if session::entry_identity(&self.parent.folder, destination)?
            != (expected.dev(), expected.ino())
        {
            return Err(io::Error::other(
                "published workspace differs from its stage",
            ));
        }
        self.parent.folder.sync_all()
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        if !self.installed && check_parent(&self.parent).is_ok() && self.directory.verify().is_ok()
        {
            let _ = fs::remove_dir_all(&self.directory.path);
        }
    }
}

fn check_parent(parent: &GatewayDirectory) -> io::Result<()> {
    parent.verify()?;
    let metadata = parent.folder.metadata()?;
    // SAFETY: geteuid reads the process's effective identity without parameters.
    let user = unsafe { libc::geteuid() };
    let owned = metadata.uid() == user && metadata.mode() & 0o022 == 0;
    let sticky_owner = metadata.uid() == 0 || metadata.uid() == user;
    if !(owned || sticky_owner && metadata.mode() & 0o1000 != 0) {
        return Err(io::Error::from(io::ErrorKind::PermissionDenied));
    }
    session::require_no_extended_acl(&parent.folder)
}

fn invalid_target() -> Error {
    Error::new(
        "WORKSPACE_DESTINATION",
        "select a new workspace directory below an existing parent",
    )
}

fn staging_failed(_: io::Error) -> Error {
    Error::new(
        "WORKSPACE_INITIALIZATION",
        "the private workspace could not be prepared and synchronized",
    )
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;
    use crate::startup_config::write_config;
    use std::os::unix::fs::{MetadataExt, symlink};

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            let root = std::env::temp_dir().join(session::random_id().unwrap());
            fs::create_dir(&root).unwrap();
            Self(root)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn workspace_publication_never_replaces_a_late_empty_directory() {
        let root = Scratch::new();
        let mut stage = Stage::new(GatewayDirectory::open(&root.0).unwrap()).unwrap();
        let stage_path = stage.directory.path.clone();
        write_config(&stage.directory, b"{}").unwrap();
        let destination = root.0.join("workspace");
        fs::create_dir(&destination).unwrap();
        let identity = destination.metadata().unwrap().ino();
        assert_eq!(
            stage.publish(&root.0, c"workspace").unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        drop(stage);
        assert_eq!(destination.metadata().unwrap().ino(), identity);
        assert_eq!(fs::read_dir(&destination).unwrap().count(), 0);
        assert!(!stage_path.exists());
    }

    #[test]
    fn workspace_publication_refuses_an_alias_retargeted_to_a_different_parent() {
        let root = Scratch::new();
        let first = root.0.join("first");
        let second = root.0.join("second");
        fs::create_dir_all(first.join("parent")).unwrap();
        fs::create_dir_all(second.join("parent")).unwrap();
        let alias = root.0.join("alias");
        symlink(&first, &alias).unwrap();
        let requested = alias.join("parent");
        let mut stage = Stage::new(GatewayDirectory::open(&requested).unwrap()).unwrap();
        let stage_path = stage.directory.path.clone();
        fs::remove_file(&alias).unwrap();
        symlink(&second, &alias).unwrap();
        assert!(stage.publish(&requested, c"workspace").is_err());
        assert!(!first.join("parent/workspace").exists());
        assert!(!second.join("parent/workspace").exists());
        drop(stage);
        assert!(!stage_path.exists());
    }

    #[test]
    fn neither_publication_nor_cleanup_acts_on_a_replaced_stage() {
        let root = Scratch::new();
        let mut stage = Stage::new(GatewayDirectory::open(&root.0).unwrap()).unwrap();
        let stage_path = stage.directory.path.clone();
        let moved = root.0.join("moved");
        fs::rename(&stage_path, &moved).unwrap();
        fs::create_dir(&stage_path).unwrap();
        fs::write(stage_path.join("sentinel"), b"preserve").unwrap();
        assert!(stage.publish(&root.0, c"workspace").is_err());
        drop(stage);
        assert_eq!(fs::read(stage_path.join("sentinel")).unwrap(), b"preserve");
        assert!(moved.is_dir());
        assert!(!root.0.join("workspace").exists());
    }
}
