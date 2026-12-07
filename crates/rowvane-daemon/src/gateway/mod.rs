mod ledger;
mod runtime;

pub(crate) use runtime::{Gateway, GatewayRoute, GatewayStatus};

use std::{
    fs::{File, OpenOptions},
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

pub(crate) struct GatewayDirectory {
    pub(crate) path: PathBuf,
    pub(crate) folder: File,
}

impl GatewayDirectory {
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        let folder = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(path)?;
        let directory = Self {
            path: path.canonicalize()?,
            folder,
        };
        directory.verify()?;
        Ok(directory)
    }

    pub(crate) fn verify(&self) -> io::Result<()> {
        let opened = self.folder.metadata()?;
        let named = self.path.symlink_metadata()?;
        if !named.is_dir() || (opened.dev(), opened.ino()) != (named.dev(), named.ino()) {
            return Err(io::Error::other(
                "gateway directory changed after validation",
            ));
        }
        Ok(())
    }
}
