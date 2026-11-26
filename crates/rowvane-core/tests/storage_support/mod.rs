#![allow(dead_code)] // Shared integration-test adapter; each test uses a subset.
use rowvane_core::{
    Error, Result,
    journal::JournalIo,
    storage::{DirectoryLock, StorageDir, StorageEntry, StorageEntryKind, StorageFile, StorageFs},
};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    io::{self, Read, Seek, SeekFrom, Write},
    rc::Rc,
};
#[derive(Clone, Default)]
pub struct ModelFs(Rc<RefCell<Disk>>);
#[derive(Default)]
struct Disk {
    root_live: bool,
    root_durable: bool,
    visible: BTreeMap<String, usize>,
    durable: BTreeMap<String, usize>,
    nodes: Vec<Node>,
    locked: bool,
    trace: Vec<String>,
    fail_at: Option<usize>,
    write_chunk: Option<usize>,
    free_bytes: Option<u64>,
}
struct Node {
    directory: bool,
    live: Vec<u8>,
    durable: Vec<u8>,
}
pub struct ModelFile {
    disk: ModelFs,
    node: usize,
    position: u64,
    name: String,
}
pub struct ModelReadFile(ModelFile);
impl Read for ModelReadFile {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.0.read(bytes)
    }
}
impl Seek for ModelReadFile {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        self.0.seek(to)
    }
}
pub struct ModelLock {
    disk: ModelFs,
    node: usize,
}
fn io() -> Error {
    Error::new("STORAGE_IO", "modeled filesystem failure")
}
fn missing() -> Error {
    Error::new("MISSING_REFERENCED_FILE", "modeled file is absent")
}
impl ModelFs {
    pub fn free_space(&self, bytes: u64) {
        self.0.borrow_mut().free_bytes = Some(bytes);
    }
    pub fn new() -> Self {
        Self::default()
    }
    pub fn trace(&self) -> Vec<String> {
        self.0.borrow().trace.clone()
    }
    pub fn fail_at(&self, index: usize) {
        self.0.borrow_mut().fail_at = Some(index);
    }
    pub fn short_writes(&self, bytes: usize) {
        assert!(bytes > 0);
        self.0.borrow_mut().write_chunk = Some(bytes);
    }
    pub fn crash(&self) {
        let mut disk = self.0.borrow_mut();
        assert!(
            !disk.locked,
            "drop owned process handles before modeling a crash"
        );
        disk.root_live = disk.root_durable;
        disk.visible = if disk.root_durable {
            disk.durable.clone()
        } else {
            BTreeMap::new()
        };
        for node in &mut disk.nodes {
            node.live = node.durable.clone();
        }
        disk.fail_at = None;
        disk.trace.clear();
    }
    pub fn files(&self) -> BTreeMap<String, Vec<u8>> {
        let d = self.0.borrow();
        d.visible
            .iter()
            .filter(|(_, id)| !d.nodes[**id].directory)
            .map(|(p, id)| (p.clone(), d.nodes[*id].live.clone()))
            .collect()
    }
    fn point(&self, name: &str, phase: &str) -> Result<()> {
        let mut disk = self.0.borrow_mut();
        let index = disk.trace.len();
        disk.trace.push(format!("{phase}:{name}"));
        if disk.fail_at == Some(index) {
            return Err(io());
        }
        Ok(())
    }
    fn op<T>(&self, name: &str, action: impl FnOnce(&mut Disk) -> Result<T>) -> Result<T> {
        self.point(name, "before")?;
        let result = action(&mut self.0.borrow_mut())?;
        self.point(name, "after")?;
        Ok(result)
    }
    fn lock(&self, node: usize) -> Result<ModelLock> {
        self.point("lock", "before")?;
        {
            let mut d = self.0.borrow_mut();
            if d.locked {
                return Err(Error::new(
                    "DATA_DIRECTORY_LOCKED",
                    "model already has an owner",
                ));
            }
            d.locked = true;
        }
        let guard = ModelLock {
            disk: self.clone(),
            node,
        };
        self.point("lock", "after")?;
        Ok(guard)
    }
}
impl Drop for ModelLock {
    fn drop(&mut self) {
        self.disk.0.borrow_mut().locked = false;
    }
}
impl DirectoryLock for ModelLock {
    fn synchronize(&mut self) -> io::Result<()> {
        self.disk
            .op("sync:LOCK", |d| {
                d.nodes[self.node].durable = d.nodes[self.node].live.clone();
                Ok(())
            })
            .map_err(|_| io::Error::other("model lock sync"))
    }
}
fn directory(d: &Disk, role: StorageDir) -> bool {
    if role == StorageDir::Root {
        return d.root_live;
    }
    d.root_live
        && d.visible
            .get(role.relative())
            .is_some_and(|id| d.nodes[*id].directory)
}
fn file(d: &Disk, role: StorageFile) -> Result<Option<usize>> {
    if !directory(d, role.directory()) {
        return Err(missing());
    }
    let entry = d.visible.get(&role.relative()).copied();
    if entry.is_some_and(|id| d.nodes[id].directory) {
        return Err(io());
    }
    Ok(entry)
}
impl StorageFs for ModelFs {
    type File = ModelFile;
    type ReadFile = ModelReadFile;
    type Lock = ModelLock;
    fn available_space(&self) -> Result<u64> {
        self.op("available-space", |d| Ok(d.free_bytes.unwrap_or(u64::MAX)))
    }
    fn root_empty(&self) -> Result<bool> {
        self.op("root-empty", |d| Ok(!d.root_live || d.visible.is_empty()))
    }
    fn prepare_root(&mut self) -> Result<()> {
        self.op("prepare-root", |d| {
            if d.root_live && !d.visible.is_empty() {
                return Err(Error::new("DIRECTORY_NOT_EMPTY", "model root is nonempty"));
            }
            d.root_live = true;
            Ok(())
        })
    }
    fn sync_parent(&mut self) -> Result<()> {
        self.op("sync-parent", |d| {
            d.root_durable = d.root_live;
            Ok(())
        })
    }
    fn create_dir(&mut self, role: StorageDir) -> Result<()> {
        self.op(&format!("create-dir:{role:?}"), |d| {
            if !d.root_live || role == StorageDir::Root || d.visible.contains_key(role.relative()) {
                return Err(io());
            }
            let node = d.nodes.len();
            d.nodes.push(Node {
                directory: true,
                live: Vec::new(),
                durable: Vec::new(),
            });
            d.visible.insert(role.relative().into(), node);
            Ok(())
        })
    }
    fn sync_dir(&mut self, role: StorageDir) -> Result<()> {
        self.op(&format!("sync-dir:{role:?}"), |d| {
            if !directory(d, role) {
                return Err(missing());
            }
            let prefix = if role == StorageDir::Root {
                String::new()
            } else {
                format!("{}/", role.relative())
            };
            let child = |path: &str| {
                path.strip_prefix(&prefix)
                    .is_some_and(|tail| !tail.is_empty() && !tail.contains('/'))
            };
            let entries = d
                .visible
                .iter()
                .filter(|(p, _)| child(p))
                .map(|(p, id)| (p.clone(), *id))
                .collect::<Vec<_>>();
            d.durable.retain(|p, _| !child(p));
            for (p, id) in entries {
                d.durable.insert(p, id);
            }
            Ok(())
        })
    }
    fn directory_exists(&self, role: StorageDir) -> Result<bool> {
        self.op(&format!("directory-exists:{role:?}"), |d| {
            Ok(directory(d, role))
        })
    }
    fn file_exists(&self, role: StorageFile) -> Result<bool> {
        self.op(&format!("file-exists:{role:?}"), |d| {
            Ok(file(d, role)?.is_some())
        })
    }
    fn create_lock(&mut self) -> Result<ModelLock> {
        let file = self.create_file(StorageFile::Lock)?;
        self.lock(file.node)
    }
    fn lock_existing(&mut self) -> Result<ModelLock> {
        let file = self.open_file(StorageFile::Lock)?;
        self.lock(file.node)
    }
    fn create_file(&mut self, role: StorageFile) -> Result<ModelFile> {
        let node = self.op(&format!("create:{role:?}"), |d| {
            if file(d, role)?.is_some() {
                return Err(Error::new(
                    "STORAGE_ALREADY_EXISTS",
                    "exclusive model file exists",
                ));
            }
            let id = d.nodes.len();
            d.nodes.push(Node {
                directory: false,
                live: vec![],
                durable: vec![],
            });
            d.visible.insert(role.relative(), id);
            Ok(id)
        })?;
        Ok(ModelFile {
            disk: self.clone(),
            node,
            position: 0,
            name: role.relative(),
        })
    }
    fn open_file(&mut self, role: StorageFile) -> Result<ModelFile> {
        let node = self.op(&format!("open:{role:?}"), |d| {
            file(d, role)?.ok_or_else(missing)
        })?;
        Ok(ModelFile {
            disk: self.clone(),
            node,
            position: 0,
            name: role.relative(),
        })
    }
    fn rename(&mut self, from: StorageFile, to: StorageFile) -> Result<()> {
        self.op(&format!("rename:{from:?}->{to:?}"), |d| {
            let node = file(d, from)?.ok_or_else(missing)?;
            if file(d, to)?.is_some() && to != StorageFile::Manifest {
                return Err(io());
            }
            d.visible.remove(&from.relative());
            d.visible.insert(to.relative(), node);
            Ok(())
        })
    }
    fn open_readonly(&mut self, role: StorageFile) -> Result<ModelReadFile> {
        let node = self.op(&format!("open-readonly:{role:?}"), |d| {
            file(d, role)?.ok_or_else(missing)
        })?;
        Ok(ModelReadFile(ModelFile {
            disk: self.clone(),
            node,
            position: 0,
            name: role.relative(),
        }))
    }
    fn sync_existing(&mut self, role: StorageFile) -> Result<()> {
        self.open_file(role)?.sync_all().map_err(|_| io())
    }
    fn inventory(&mut self, role: StorageDir, limit: usize) -> Result<Vec<StorageEntry>> {
        self.op(&format!("inventory:{role:?}"), |d| {
            if !directory(d, role) {
                return Err(missing());
            }
            let prefix = if role == StorageDir::Root {
                String::new()
            } else {
                format!("{}/", role.relative())
            };
            let mut entries = Vec::new();
            for (path, id) in &d.visible {
                if let Some(name) = path
                    .strip_prefix(&prefix)
                    .filter(|name| !name.is_empty() && !name.contains('/'))
                {
                    if entries.len() >= limit {
                        return Err(Error::new(
                            "CHECKPOINT_RESOURCE_LIMIT",
                            "model inventory bound",
                        ));
                    }
                    let kind = if d.nodes[*id].directory {
                        StorageEntryKind::Directory
                    } else {
                        StorageEntryKind::File
                    };
                    let file = StorageFile::recognize(role, name.as_ref());
                    entries.push(StorageEntry {
                        name: name.into(),
                        kind,
                        file,
                    });
                }
            }
            Ok(entries)
        })
    }
    fn remove_file(&mut self, role: StorageFile) -> Result<()> {
        self.op(&format!("remove:{role:?}"), |d| {
            file(d, role)?.ok_or_else(missing)?;
            d.visible.remove(&role.relative());
            Ok(())
        })
    }
}
impl Read for ModelFile {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let position = self.position;
        let node = self.node;
        let count = self
            .disk
            .op(&format!("read:{}", self.name), |d| {
                let data = &d.nodes[node].live;
                let start = usize::try_from(position).map_err(|_| io())?.min(data.len());
                let count = out.len().min(data.len() - start);
                out[..count].copy_from_slice(&data[start..start + count]);
                Ok(count)
            })
            .map_err(|_| io::Error::other("model read"))?;
        self.position += count as u64;
        Ok(count)
    }
}
impl Write for ModelFile {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        let node = self.node;
        let position = self.position;
        let count = self
            .disk
            .op(&format!("write:{}", self.name), |d| {
                let count = input.len().min(d.write_chunk.unwrap_or(input.len()));
                let start = usize::try_from(position).map_err(|_| io())?;
                let end = start.checked_add(count).ok_or_else(io)?;
                let bytes = &mut d.nodes[node].live;
                if bytes.len() < end {
                    bytes.resize(end, 0);
                }
                bytes[start..end].copy_from_slice(&input[..count]);
                Ok(count)
            })
            .map_err(|_| io::Error::other("model write"))?;
        self.position += count as u64;
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl Seek for ModelFile {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let current = self.position;
        let node = self.node;
        let position = self
            .disk
            .op(&format!("seek:{}", self.name), |d| {
                let next = match to {
                    SeekFrom::Start(n) => i128::from(n),
                    SeekFrom::End(n) => d.nodes[node].live.len() as i128 + i128::from(n),
                    SeekFrom::Current(n) => i128::from(current) + i128::from(n),
                };
                u64::try_from(next).map_err(|_| io())
            })
            .map_err(|_| io::Error::other("model seek"))?;
        self.position = position;
        Ok(position)
    }
}
impl JournalIo for ModelFile {
    fn sync_all(&mut self) -> io::Result<()> {
        let node = self.node;
        self.disk
            .op(&format!("sync:{}", self.name), |d| {
                d.nodes[node].durable = d.nodes[node].live.clone();
                Ok(())
            })
            .map_err(|_| io::Error::other("model sync"))
    }
    fn set_len(&mut self, length: u64) -> io::Result<()> {
        let node = self.node;
        self.disk
            .op(&format!("truncate:{}", self.name), |d| {
                d.nodes[node]
                    .live
                    .resize(usize::try_from(length).map_err(|_| io())?, 0);
                Ok(())
            })
            .map_err(|_| io::Error::other("model truncate"))
    }
}
