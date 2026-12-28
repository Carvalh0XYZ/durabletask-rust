//! File payloads compatible with durabletask-go/payload/file.go.
use super::{DEFAULT_MAX, PayloadError, PayloadPolicy, PayloadStore, check_size, sha256};
use crate::payload_transport::{FilePublication, LocalPublication, PublicationFailure};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

const PREFIX: &str = "file://sha256/";

/// Blocking store in a private directory. Only trusted writers may modify this
/// directory or its ancestors. Keep it outside the web root. All instances
/// sharing a directory can read the same content. The owner manages retention.
pub struct FileStore {
    root: PathBuf,
    maximum: usize,
}

fn storage(error: io::Error) -> PayloadError {
    PayloadError::Store(Arc::new(error))
}

struct Pending(PathBuf);

impl Drop for Pending {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

impl FileStore {
    /// Open or create a payload directory. Zero selects the 64 MiB limit.
    ///
    /// # Errors
    /// Rejects blank paths and reports directory creation and resolution failures.
    pub fn new(root: impl AsRef<Path>, maximum: usize) -> Result<Self, PayloadError> {
        let root = root.as_ref();
        if root.as_os_str().as_encoded_bytes().trim_ascii().is_empty() {
            return Err(PayloadError::InvalidOptions);
        }
        let mut directory = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            directory.mode(0o700);
        }
        directory.recursive(true).create(root).map_err(storage)?;
        Ok(Self {
            root: root.canonicalize().map_err(storage)?,
            maximum: if maximum == 0 { DEFAULT_MAX } else { maximum },
        })
    }

    fn path(&self, digest: &str) -> PathBuf {
        self.root.join(format!("{digest}.payload"))
    }

    fn read(
        &self,
        digest: &str,
        limit: usize,
        for_sync: bool,
        mut active: impl FnMut() -> bool,
    ) -> Result<(File, Vec<u8>), PayloadError> {
        let mut check = || {
            if active() {
                Ok(())
            } else {
                Err(PayloadError::Cancelled(Arc::new(io::Error::from(
                    io::ErrorKind::Interrupted,
                ))))
            }
        };
        check()?;
        let path = self.path(digest);
        if !path.symlink_metadata().map_err(storage)?.is_file() {
            return Err(PayloadError::InvalidReference);
        }
        // Windows requires write access for FlushFileBuffers on the verified handle.
        let mut file = File::options()
            .read(true)
            .write(cfg!(windows) && for_sync)
            .open(path)
            .map_err(storage)?;
        let size = usize::try_from(file.metadata().map_err(storage)?.len()).unwrap_or(usize::MAX);
        check_size(size, limit.min(self.maximum))?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(size)
            .map_err(|error| PayloadError::Store(Arc::new(error)))?;
        bytes.resize(size, 0);
        for block in bytes.chunks_mut(64 * 1024) {
            check()?;
            file.read_exact(block).map_err(storage)?;
        }
        check()?;
        if file.read(&mut [0]).map_err(storage)? != 0
            || !sha256(&bytes).eq_ignore_ascii_case(digest)
        {
            return Err(PayloadError::Integrity);
        }
        Ok((file, bytes))
    }

    /// Verify a local payload. Return no bytes if the caller cancels.
    ///
    /// # Errors
    /// Rejects invalid locations, oversized or corrupt files, I/O failures
    /// and cancellation before or between reads.
    pub fn download_while(
        &self,
        location: &str,
        limit: usize,
        active: impl FnMut() -> bool,
    ) -> Result<Vec<u8>, PayloadError> {
        let digest = location
            .strip_prefix(PREFIX)
            .filter(|s| s.len() == 64 && s.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .ok_or(PayloadError::InvalidReference)?;
        Ok(self.read(digest, limit, false, active)?.1)
    }

    /// Publish through trusted durability operations. Cancellation is checked
    /// before publication and while verifying any competing writer's bytes.
    ///
    /// # Errors
    /// Reports size, verification, publication, sync and cancellation failures.
    pub fn publish_while(
        &self,
        data: &[u8],
        publication: &impl FilePublication,
        mut active: impl FnMut() -> bool,
    ) -> Result<String, PayloadError> {
        if !active() {
            return Err(PayloadError::Cancelled(Arc::new(io::Error::from(
                io::ErrorKind::Interrupted,
            ))));
        }
        check_size(data.len(), self.maximum)?;
        let digest = sha256(data);
        let location = format!("{PREFIX}{digest}");
        let path = self.path(&digest);
        match self.read(&digest, self.maximum, true, &mut active) {
            Ok((file, _)) => {
                publication.sync_file(&file).map_err(storage)?;
                publication.sync_directory(&self.root).map_err(storage)?;
                return Ok(location);
            }
            Err(PayloadError::Integrity | PayloadError::TooLarge { .. }) => {}
            Err(PayloadError::Store(error))
                if error
                    .downcast_ref::<io::Error>()
                    .is_some_and(|e| e.kind() == io::ErrorKind::NotFound) => {}
            Err(error) => return Err(error),
        }
        let mut options = OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let temp = self.root.join(format!(".payload-{}", uuid::Uuid::new_v4()));
        let mut file = options
            .create_new(true)
            .write(true)
            .open(&temp)
            .map_err(storage)?;
        let pending = Pending(temp);
        let flushed = file
            .write_all(data)
            .and_then(|()| publication.sync_file(&file));
        drop(file);
        flushed.map_err(storage)?;
        if !active() {
            return Err(PayloadError::Cancelled(Arc::new(io::Error::from(
                io::ErrorKind::Interrupted,
            ))));
        }
        if let Err(error) = publication.rename(&pending.0, &path) {
            // A concurrent publisher may have won the race. Only reuse verified bytes.
            let (existing, _) = self
                .read(&digest, self.maximum, true, &mut active)
                .map_err(|cause| PublicationFailure::classify(error, cause))?;
            publication.sync_file(&existing).map_err(storage)?;
        }
        publication.sync_directory(&self.root).map_err(storage)?;
        Ok(location)
    }
}

impl PayloadPolicy for FileStore {}

impl PayloadStore for FileStore {
    fn upload(&self, data: &[u8], _: Option<&str>) -> Result<String, PayloadError> {
        self.publish_while(data, &LocalPublication, || true)
    }

    fn download(&self, location: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        self.download_while(location, limit, || true)
    }
}
