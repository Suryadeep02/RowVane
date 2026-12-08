use hyper::{Method, Request, body::Bytes};
use std::{
    ffi::CStr,
    fs::{File, OpenOptions},
    io::{self, Read},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::Path,
};

const MAX_ASSET_BYTES: u64 = 4 * 1024 * 1024;
pub(crate) const CONTENT_POLICY: &str = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'";

pub(crate) struct ConsoleAssets {
    html: Bytes,
    javascript: Bytes,
    css: Bytes,
}

impl ConsoleAssets {
    pub(crate) fn load(build: &Path, data: &Path, runtime: &Path) -> io::Result<Self> {
        let directory = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(build)?;
        let resolved = build.canonicalize()?;
        for private in [data, runtime] {
            let private = private.canonicalize()?;
            if resolved.starts_with(&private) || private.starts_with(&resolved) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "console build and private directories must be disjoint",
                ));
            }
        }
        Ok(Self {
            html: read_asset(&directory, c"index.html")?,
            javascript: read_asset(&directory, c"rowvane.js")?,
            css: read_asset(&directory, c"rowvane.css")?,
        })
    }

    pub(crate) fn find<B>(&self, request: &Request<B>) -> Option<(&'static str, &Bytes)> {
        if request.method() != Method::GET {
            return None;
        }
        match request.uri().path_and_query()?.as_str() {
            "/" => Some(("text/html; charset=utf-8", &self.html)),
            "/rowvane.js" => Some(("text/javascript; charset=utf-8", &self.javascript)),
            "/rowvane.css" => Some(("text/css; charset=utf-8", &self.css)),
            _ => None,
        }
    }
}

fn read_asset(directory: &File, name: &CStr) -> io::Result<Bytes> {
    // SAFETY: the directory descriptor is live and every asset name is a static C string.
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(io::Error::other(format!(
            "cannot open regular console asset {} ({})",
            name.to_string_lossy(),
            io::Error::last_os_error()
        )));
    }
    // SAFETY: openat returned a new owned descriptor.
    let mut file = unsafe { File::from_raw_fd(fd) };
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return Err(io::Error::other(
            "console assets must be regular files with one directory entry",
        ));
    }
    let bytes = metadata.len();
    if bytes == 0 {
        return Err(io::Error::other("console asset is empty"));
    }
    if bytes > MAX_ASSET_BYTES {
        return Err(io::Error::other("console asset exceeds the 4 MiB bound"));
    }
    let mut contents = vec![0; bytes as usize];
    file.read_exact(&mut contents)?;
    if file.read(&mut [0])? != 0 {
        return Err(io::Error::other("console asset grew during startup"));
    }
    Ok(Bytes::from(contents))
}
