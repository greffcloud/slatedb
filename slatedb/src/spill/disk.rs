//! One anonymous data file and one locked, sparse reservation per pending SST.
//! All processes in the directory count the same reservations. A process exit
//! closes the anonymous file and releases its lock. The next allocator sweeps it.
use super::SpillOptions;
use bytes::Bytes;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

const PREFIX: &str = "reservation-";

struct Directory {
    path: PathBuf,
    _lock: File,
}

impl Directory {
    fn lock(root: &Path) -> io::Result<Self> {
        let path = root.join(".slatedb-spill-v1");
        fs::create_dir_all(&path)?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.join("lock"))?;
        lock.lock()?;
        Ok(Self { path, _lock: lock })
    }

    fn used(&self) -> io::Result<(u64, usize)> {
        let mut bytes = 0u64;
        let mut count = 0;
        for entry in fs::read_dir(&self.path)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(suffix) = name.to_str().and_then(|n| n.strip_prefix(PREFIX)) else {
                continue;
            };
            if suffix.len() != 12
                || !suffix.bytes().all(|b| b.is_ascii_alphanumeric())
                || !entry.file_type()?.is_file()
            {
                continue;
            }
            let path = entry.path();
            let file = match File::options().read(true).write(true).open(&path) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                result => result?,
            };
            match file.try_lock() {
                Ok(()) => {
                    if let Err(e) = fs::remove_file(&path) {
                        if e.kind() != io::ErrorKind::NotFound {
                            return Err(e);
                        }
                    }
                }
                Err(fs::TryLockError::WouldBlock) => {
                    bytes = bytes.saturating_add(file.metadata()?.len());
                    count += 1;
                }
                Err(fs::TryLockError::Error(e)) => return Err(e),
            }
        }
        Ok((bytes, count))
    }
}

fn full() -> io::Error {
    io::Error::new(
        io::ErrorKind::StorageFull,
        "SlateDB spill capacity exhausted",
    )
}

pub(super) struct Output {
    file: File,
    lease: tempfile::NamedTempFile,
    config: Arc<SpillOptions>,
    len: u64,
    reserved: u64,
    needed: Arc<AtomicU64>,
    digest: blake3::Hasher,
}

impl Output {
    pub(super) fn create(config: Arc<SpillOptions>, needed: Arc<AtomicU64>) -> io::Result<Self> {
        let dir = Directory::lock(&config.directory)?;
        let (used, count) = dir.used()?;
        if count >= config.max_files
            || used >= config.max_bytes
            || fs4::available_space(&dir.path)? <= config.min_free_disk_bytes
        {
            return Err(full());
        }
        let lease = tempfile::Builder::new()
            .prefix(PREFIX)
            .rand_bytes(12)
            .tempfile_in(&dir.path)?;
        lease.as_file().lock()?;
        let file = tempfile::tempfile_in(&dir.path)?;
        let reserve = needed.load(Ordering::Relaxed);
        let mut output = Self {
            file,
            lease,
            config,
            len: 0,
            reserved: 0,
            needed,
            digest: blake3::Hasher::new(),
        };
        drop(dir);
        if reserve > 0 {
            output.extend(reserve)?;
        }
        Ok(output)
    }

    fn extend(&mut self, end: u64) -> io::Result<()> {
        let dir = Directory::lock(&self.config.directory)?;
        let (used, _) = dir.used()?;
        let room =
            self.config.max_bytes.saturating_sub(used).min(
                fs4::available_space(&dir.path)?.saturating_sub(self.config.min_free_disk_bytes),
            );
        self.needed.store(end, Ordering::Relaxed);
        let extra = end - self.reserved;
        if extra > room {
            return Err(full());
        }
        // Reserve the space before writing. A large key can exceed the nominal L0 size.
        let next = self.reserved + extra.max(1 << 20).min(room);
        fs4::fs_std::FileExt::allocate(&self.file, next)?;
        self.lease.as_file().set_len(next)?;
        self.reserved = next;
        Ok(())
    }

    pub(super) fn append(&mut self, chunks: impl AsRef<[Bytes]>) -> io::Result<()> {
        let chunks = chunks.as_ref();
        let end = chunks
            .iter()
            .try_fold(self.len, |n, b| n.checked_add(b.len() as u64))
            .ok_or_else(full)?;
        if end > self.reserved {
            self.extend(end)?;
        }
        for b in chunks {
            self.file.write_all(b)?;
            self.digest.update(b);
        }
        self.len = end;
        Ok(())
    }

    pub(super) fn finish(self) -> io::Result<Mapped> {
        self.file.set_len(self.len)?;
        self.lease.as_file().set_len(self.len)?;
        // SAFETY: only Output owns the anonymous file. No writable handle escapes.
        // No subsequent writes or truncations occur. Drop the handle before sharing.
        let data = unsafe { memmap2::Mmap::map(&self.file)? };
        drop(self.file);
        Ok(Mapped {
            data,
            digest: self.digest.finalize(),
            _lease: self.lease,
        })
    }
}

#[derive(Debug)]
pub(crate) struct Mapped {
    data: memmap2::Mmap,
    pub(crate) digest: blake3::Hash,
    _lease: tempfile::NamedTempFile,
}

impl Mapped {
    pub(crate) fn len(&self) -> usize {
        self.data.len()
    }

    // Fault pages on the blocking pool. A caller keeping one value must not pin
    // the file or its quota reservation after the remote upload completes.
    pub(crate) async fn read(
        self: &Arc<Self>,
        range: std::ops::Range<u64>,
    ) -> object_store::Result<Bytes> {
        let file = self.clone();
        tokio::task::spawn_blocking(move || {
            Bytes::copy_from_slice(&file.data[range.start as usize..range.end as usize])
        })
        .await
        .map_err(|source| object_store::Error::JoinError { source })
    }
}
