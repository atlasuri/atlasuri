//! Content-addressed dataset blob persistence with local/RWX PVC, AWS S3, and Azure Blob backends.

use crate::engine::mapped_data_source::{MappedDataSource, MappedFormat};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{Stream, StreamExt as _};
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::azure::MicrosoftAzureBuilder;
use object_store::path::Path as ObjectPath;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thiserror::Error;
use tokio::io::AsyncWriteExt as _;
use url::Url;
use uuid::Uuid;

/// Default maximum dataset upload size (`2 GiB`), overridable via `EVENTO_MAX_FEED_BYTES`.
pub const DEFAULT_MAX_FEED_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// Errors returned by [`FeedStore`] ingestion, hydration, and validation operations.
#[derive(Debug, Error)]
pub enum FeedStoreError {
    #[error("payload exceeds maximum feed size limit of {limit} bytes (received {received} bytes)")]
    PayloadTooLarge { limit: u64, received: u64 },

    #[error("invalid feed input: {0}")]
    InvalidInput(String),

    #[error("feed blob not found: {0}")]
    NotFound(String),

    #[error("feed I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("remote feed store error: {0}")]
    Remote(String),

    #[error("invalid dataset format: {0}")]
    Format(#[from] anyhow::Error),
}

/// Metadata produced when a feed is ingested and indexed into [`FeedStore`].
#[derive(Debug, Clone)]
pub struct IngestedFeed {
    pub sha256: String,
    pub local_path: PathBuf,
    pub format: MappedFormat,
    pub headers: Vec<String>,
    pub row_count: u64,
    pub byte_size: u64,
}

/// Pluggable durable blob store backing multi-Manager HA failover for datasets.
#[async_trait]
pub trait FeedBlobStore: Send + Sync + std::fmt::Debug {
    fn backend_name(&self) -> &'static str;

    async fn put_file(&self, sha256: &str, local_path: &Path) -> Result<(), FeedStoreError>;

    async fn stream_to_file(
        &self,
        sha256: &str,
        file: &mut tokio::fs::File,
        hasher: &mut Sha256,
    ) -> Result<u64, FeedStoreError>;

    async fn delete_blob(&self, sha256: &str) -> Result<(), FeedStoreError>;

    async fn exists(&self, sha256: &str) -> Result<bool, FeedStoreError>;
}

#[derive(Debug)]
struct ObjectStoreFeedBackend {
    backend_name: &'static str,
    prefix: String,
    store: Arc<dyn ObjectStore>,
}

impl ObjectStoreFeedBackend {
    fn object_path(&self, sha256: &str) -> ObjectPath {
        if self.prefix.is_empty() {
            ObjectPath::from(format!("{sha256}.data"))
        } else {
            ObjectPath::from(format!("{}/{sha256}.data", self.prefix))
        }
    }
}

#[async_trait]
impl FeedBlobStore for ObjectStoreFeedBackend {
    fn backend_name(&self) -> &'static str {
        self.backend_name
    }

    async fn put_file(&self, sha256: &str, local_path: &Path) -> Result<(), FeedStoreError> {
        use tokio::io::AsyncReadExt as _;

        let path = self.object_path(sha256);
        let mut file = tokio::fs::File::open(local_path).await?;
        let mut upload =
            self.store.put_multipart(&path).await.map_err(|e| {
                FeedStoreError::Remote(format!("multipart upload init failed: {e}"))
            })?;

        let mut buf = vec![0u8; 5 * 1024 * 1024];
        loop {
            let n = file.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            if let Err(e) = upload
                .put_part(Bytes::copy_from_slice(&buf[..n]).into())
                .await
            {
                let _ = upload.abort().await;
                return Err(FeedStoreError::Remote(format!(
                    "multipart part upload failed: {e}"
                )));
            }
        }
        upload.complete().await.map_err(|e| {
            FeedStoreError::Remote(format!("multipart upload complete failed: {e}"))
        })?;
        Ok(())
    }

    async fn stream_to_file(
        &self,
        sha256: &str,
        file: &mut tokio::fs::File,
        hasher: &mut Sha256,
    ) -> Result<u64, FeedStoreError> {
        let path = self.object_path(sha256);
        let resp = self.store.get(&path).await.map_err(|e| match e {
            object_store::Error::NotFound { .. } => FeedStoreError::NotFound(sha256.to_string()),
            other => FeedStoreError::Remote(format!("remote get failed: {other}")),
        })?;
        let mut stream = resp.into_stream();
        let mut total = 0u64;
        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res
                .map_err(|e| FeedStoreError::Remote(format!("remote stream read failed: {e}")))?;
            hasher.update(&chunk);
            file.write_all(&chunk).await?;
            total = total.saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
        }
        Ok(total)
    }

    async fn delete_blob(&self, sha256: &str) -> Result<(), FeedStoreError> {
        let path = self.object_path(sha256);
        match self.store.delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(FeedStoreError::Remote(format!("remote delete failed: {e}"))),
        }
    }

    async fn exists(&self, sha256: &str) -> Result<bool, FeedStoreError> {
        let path = self.object_path(sha256);
        match self.store.head(&path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(FeedStoreError::Remote(format!("remote head failed: {e}"))),
        }
    }
}

#[derive(Debug)]
struct DirectoryFeedBackend {
    dir: PathBuf,
}

#[async_trait]
impl FeedBlobStore for DirectoryFeedBackend {
    fn backend_name(&self) -> &'static str {
        "file"
    }

    async fn put_file(&self, sha256: &str, local_path: &Path) -> Result<(), FeedStoreError> {
        tokio::fs::create_dir_all(&self.dir).await?;
        let target = self.dir.join(format!("{sha256}.data"));
        if target == local_path || target.exists() {
            return Ok(());
        }
        let tmp = self.dir.join(format!(".tmp-copy-{}", Uuid::new_v4()));
        if let Err(e) = tokio::fs::copy(local_path, &tmp).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(FeedStoreError::Io(e));
        }
        set_readonly_permissions(&tmp).await;
        if let Err(e) = tokio::fs::rename(&tmp, &target).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(FeedStoreError::Io(e));
        }
        Ok(())
    }

    async fn stream_to_file(
        &self,
        sha256: &str,
        file: &mut tokio::fs::File,
        hasher: &mut Sha256,
    ) -> Result<u64, FeedStoreError> {
        use tokio::io::AsyncReadExt as _;

        let src_path = self.dir.join(format!("{sha256}.data"));
        if !src_path.exists() {
            return Err(FeedStoreError::NotFound(sha256.to_string()));
        }
        let mut src = tokio::fs::File::open(&src_path).await?;
        let mut buf = vec![0u8; 64 * 1024];
        let mut total = 0u64;
        loop {
            let n = src.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            file.write_all(&buf[..n]).await?;
            total = total.saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
        }
        Ok(total)
    }

    async fn delete_blob(&self, sha256: &str) -> Result<(), FeedStoreError> {
        let target = self.dir.join(format!("{sha256}.data"));
        match tokio::fs::remove_file(&target).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(FeedStoreError::Io(e)),
        }
    }

    async fn exists(&self, sha256: &str) -> Result<bool, FeedStoreError> {
        Ok(self.dir.join(format!("{sha256}.data")).exists())
    }
}

/// Validates a content-addressed SHA-256 hex digest (strictly 64 lowercase hex characters).
pub fn validate_sha256(sha256: &str) -> Result<(), FeedStoreError> {
    if sha256.len() != 64
        || !sha256
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(FeedStoreError::InvalidInput(format!(
            "invalid sha256 digest '{}': expected 64 lowercase hex characters",
            sha256
        )));
    }
    Ok(())
}

/// Validates a dataset name or `dataset://` identifier against path traversal and control bytes.
pub fn validate_dataset_name(name: &str) -> Result<String, FeedStoreError> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(FeedStoreError::InvalidInput(
            "dataset identifier must not be empty".to_string(),
        ));
    }
    if trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || trimmed.contains('\0')
    {
        return Err(FeedStoreError::InvalidInput(format!(
            "dataset identifier '{}' contains disallowed path characters",
            trimmed
        )));
    }
    Ok(trimmed.to_string())
}

async fn set_readonly_permissions(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        if let Ok(meta) = tokio::fs::metadata(path).await {
            let mut perms = meta.permissions();
            perms.set_mode(0o444);
            let _ = tokio::fs::set_permissions(path, perms).await;
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

fn build_remote_backend(
    url_str: &str,
    local_feeds_dir: &Path,
) -> Result<Option<Arc<dyn FeedBlobStore>>, FeedStoreError> {
    let trimmed = url_str.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let parsed = Url::parse(trimmed).map_err(|e| {
        FeedStoreError::InvalidInput(format!(
            "invalid EVENTO_FEED_STORE_URL '{}': {}",
            trimmed, e
        ))
    })?;
    let prefix = parsed.path().trim_matches('/').to_string();
    match parsed.scheme() {
        "file" => {
            let dir = parsed.to_file_path().map_err(|()| {
                FeedStoreError::InvalidInput(format!(
                    "invalid file:// EVENTO_FEED_STORE_URL '{}'",
                    trimmed
                ))
            })?;
            if dir == local_feeds_dir {
                Ok(None)
            } else {
                Ok(Some(Arc::new(DirectoryFeedBackend { dir })))
            }
        }
        "s3" => {
            let bucket = parsed.host_str().ok_or_else(|| {
                FeedStoreError::InvalidInput(format!(
                    "s3:// EVENTO_FEED_STORE_URL '{}' must include bucket host",
                    trimmed
                ))
            })?;
            let store = AmazonS3Builder::from_env()
                .with_bucket_name(bucket)
                .build()
                .map_err(|e| {
                    FeedStoreError::Remote(format!("failed to build S3 feed store: {e}"))
                })?;
            Ok(Some(Arc::new(ObjectStoreFeedBackend {
                backend_name: "s3",
                prefix,
                store: Arc::new(store),
            })))
        }
        "az" | "abfs" | "abfss" => {
            let container = parsed.host_str().ok_or_else(|| {
                FeedStoreError::InvalidInput(format!(
                    "{}:// EVENTO_FEED_STORE_URL '{}' must include container host",
                    parsed.scheme(),
                    trimmed
                ))
            })?;
            let store = MicrosoftAzureBuilder::from_env()
                .with_container_name(container)
                .build()
                .map_err(|e| {
                    FeedStoreError::Remote(format!("failed to build Azure Blob feed store: {e}"))
                })?;
            Ok(Some(Arc::new(ObjectStoreFeedBackend {
                backend_name: "azure",
                prefix,
                store: Arc::new(store),
            })))
        }
        other => Err(FeedStoreError::InvalidInput(format!(
            "unsupported EVENTO_FEED_STORE_URL scheme '{}': expected file://, s3://, az://, or abfs://",
            other
        ))),
    }
}

/// Content-addressed local cache + pluggable durable blob store for uploaded and run-bound feeds.
#[derive(Debug, Clone)]
pub struct FeedStore {
    feeds_dir: PathBuf,
    max_feed_bytes: u64,
    remote: Option<Arc<dyn FeedBlobStore>>,
}

impl FeedStore {
    /// Builds a [`FeedStore`] from environment variables (`EVENTO_FEEDS_DIR`, `EVENTO_FEED_STORE_URL`, `EVENTO_MAX_FEED_BYTES`).
    pub fn from_env(data_dir: &Path) -> Result<Self, FeedStoreError> {
        let feeds_dir = std::env::var("EVENTO_FEEDS_DIR")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| data_dir.join("feeds"));

        let max_feed_bytes = std::env::var("EVENTO_MAX_FEED_BYTES")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_MAX_FEED_BYTES);

        let remote = match std::env::var("EVENTO_FEED_STORE_URL") {
            Ok(url_str) if !url_str.trim().is_empty() => {
                build_remote_backend(&url_str, &feeds_dir)?
            }
            _ => None,
        };

        std::fs::create_dir_all(&feeds_dir)?;
        Ok(Self {
            feeds_dir,
            max_feed_bytes,
            remote,
        })
    }

    /// Creates a [`FeedStore`] with explicit local directory, upload byte limit, and optional remote backend.
    pub fn new(
        feeds_dir: PathBuf,
        max_feed_bytes: u64,
        remote: Option<Arc<dyn FeedBlobStore>>,
    ) -> Result<Self, FeedStoreError> {
        std::fs::create_dir_all(&feeds_dir)?;
        Ok(Self {
            feeds_dir,
            max_feed_bytes: max_feed_bytes.max(1),
            remote,
        })
    }

    /// Returns the local directory where `<sha256>.data` files are cached.
    #[must_use]
    pub fn feeds_dir(&self) -> &Path {
        &self.feeds_dir
    }

    /// Returns the configured maximum upload size in bytes.
    #[must_use]
    pub fn max_feed_bytes(&self) -> u64 {
        self.max_feed_bytes
    }

    /// Returns the local cache path for `sha256` after validating format.
    pub fn blob_path(&self, sha256: &str) -> Result<PathBuf, FeedStoreError> {
        validate_sha256(sha256)?;
        Ok(self.feeds_dir.join(format!("{sha256}.data")))
    }

    /// Allocates a unique temporary staging path inside `feeds_dir`.
    #[must_use]
    pub fn new_temp_path(&self) -> PathBuf {
        self.feeds_dir.join(format!(".tmp-{}", Uuid::new_v4()))
    }

    /// Atomically promotes a staged temp file to `<feeds_dir>/<sha256>.data`, indexes it, and replicates to remote store.
    pub async fn finalize_temp_upload(
        &self,
        tmp_path: &Path,
        sha256: String,
        format_hint: &str,
    ) -> Result<IngestedFeed, FeedStoreError> {
        let final_path = self.blob_path(&sha256)?;
        let already_existed = final_path.exists();

        if !already_existed {
            set_readonly_permissions(tmp_path).await;
            if let Err(e) = tokio::fs::rename(tmp_path, &final_path).await {
                let _ = tokio::fs::remove_file(tmp_path).await;
                return Err(FeedStoreError::Io(e));
            }
        } else {
            let _ = tokio::fs::remove_file(tmp_path).await;
        }

        let path_for_index = final_path.clone();
        let hint_owned = format_hint.to_string();
        let indexed = tokio::task::spawn_blocking(move || {
            MappedDataSource::open(&path_for_index, &hint_owned)
        })
        .await
        .map_err(|e| FeedStoreError::Format(anyhow::anyhow!("index task panicked: {e}")))?;

        let ds = match indexed {
            Ok(ds) => ds,
            Err(e) => {
                if !already_existed {
                    let _ = tokio::fs::remove_file(&final_path).await;
                }
                return Err(FeedStoreError::Format(e));
            }
        };

        if let Some(remote) = &self.remote
            && !remote.exists(&sha256).await?
        {
            remote.put_file(&sha256, &final_path).await?;
        }

        Ok(IngestedFeed {
            sha256,
            local_path: final_path,
            format: ds.format(),
            headers: ds.headers().to_vec(),
            row_count: u64::try_from(ds.row_count()).unwrap_or(0),
            byte_size: ds.byte_size(),
        })
    }

    /// Streams `stream` into `<feeds_dir>/<sha256>.data`, indexes headers/rows, and replicates to remote store.
    pub async fn ingest_async_stream<S, E>(
        &self,
        mut stream: S,
        format_hint: &str,
    ) -> Result<IngestedFeed, FeedStoreError>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin,
        E: std::fmt::Display,
    {
        tokio::fs::create_dir_all(&self.feeds_dir).await?;
        let tmp_path = self.new_temp_path();
        let mut file = tokio::fs::File::create(&tmp_path).await?;
        let mut hasher = Sha256::new();
        let mut received: u64 = 0;

        while let Some(item) = stream.next().await {
            let chunk = match item {
                Ok(b) => b,
                Err(e) => {
                    drop(file);
                    let _ = tokio::fs::remove_file(&tmp_path).await;
                    return Err(FeedStoreError::InvalidInput(format!(
                        "upload stream error: {e}"
                    )));
                }
            };
            received = received.saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
            if received > self.max_feed_bytes {
                drop(file);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(FeedStoreError::PayloadTooLarge {
                    limit: self.max_feed_bytes,
                    received,
                });
            }
            hasher.update(&chunk);
            if let Err(e) = file.write_all(&chunk).await {
                drop(file);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(FeedStoreError::Io(e));
            }
        }

        if received == 0 {
            drop(file);
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(FeedStoreError::InvalidInput(
                "uploaded dataset file is empty (0 bytes)".to_string(),
            ));
        }

        if let Err(e) = file.flush().await.and(file.sync_all().await) {
            drop(file);
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(FeedStoreError::Io(e));
        }
        drop(file);

        let sha256 = hex::encode(hasher.finalize());
        self.finalize_temp_upload(&tmp_path, sha256, format_hint)
            .await
    }

    /// Streams an existing local file into content-addressed storage without loading it into RAM.
    pub async fn ingest_local_file(
        &self,
        path: &Path,
        format_hint: &str,
    ) -> Result<IngestedFeed, FeedStoreError> {
        use tokio::io::AsyncReadExt as _;

        let meta = tokio::fs::metadata(path).await?;
        if meta.len() == 0 {
            return Err(FeedStoreError::InvalidInput(format!(
                "data source file '{}' is empty (0 bytes)",
                path.display()
            )));
        }
        if meta.len() > self.max_feed_bytes {
            return Err(FeedStoreError::PayloadTooLarge {
                limit: self.max_feed_bytes,
                received: meta.len(),
            });
        }

        let mut src = tokio::fs::File::open(path).await?;

        tokio::fs::create_dir_all(&self.feeds_dir).await?;
        let tmp_path = self.feeds_dir.join(format!(".tmp-{}", Uuid::new_v4()));
        let mut dst = tokio::fs::File::create(&tmp_path).await?;
        let mut hasher = Sha256::new();
        let mut buf = vec![0u8; 64 * 1024];
        let mut received = 0u64;

        loop {
            let n = match src.read(&mut buf).await {
                Ok(n) => n,
                Err(e) => {
                    drop(dst);
                    let _ = tokio::fs::remove_file(&tmp_path).await;
                    return Err(FeedStoreError::Io(e));
                }
            };
            if n == 0 {
                break;
            }
            received = received.saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
            if received > self.max_feed_bytes {
                drop(dst);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(FeedStoreError::PayloadTooLarge {
                    limit: self.max_feed_bytes,
                    received,
                });
            }
            hasher.update(&buf[..n]);
            if let Err(e) = dst.write_all(&buf[..n]).await {
                drop(dst);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(FeedStoreError::Io(e));
            }
        }

        if let Err(e) = dst.flush().await.and(dst.sync_all().await) {
            drop(dst);
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(FeedStoreError::Io(e));
        }
        drop(dst);

        let sha256 = hex::encode(hasher.finalize());
        let final_path = self.blob_path(&sha256)?;
        let already_existed = final_path.exists();

        if !already_existed {
            set_readonly_permissions(&tmp_path).await;
            if let Err(e) = tokio::fs::rename(&tmp_path, &final_path).await {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(FeedStoreError::Io(e));
            }
        } else {
            let _ = tokio::fs::remove_file(&tmp_path).await;
        }

        let path_for_index = final_path.clone();
        let hint_owned = format_hint.to_string();
        let ds = tokio::task::spawn_blocking(move || {
            MappedDataSource::open(&path_for_index, &hint_owned)
        })
        .await
        .map_err(|e| FeedStoreError::Format(anyhow::anyhow!("index task panicked: {e}")))?
        .map_err(|e| {
            if !already_existed {
                let _ = std::fs::remove_file(&final_path);
            }
            FeedStoreError::Format(e)
        })?;

        if let Some(remote) = &self.remote
            && !remote.exists(&sha256).await?
        {
            remote.put_file(&sha256, &final_path).await?;
        }

        Ok(IngestedFeed {
            sha256,
            local_path: final_path,
            format: ds.format(),
            headers: ds.headers().to_vec(),
            row_count: u64::try_from(ds.row_count()).unwrap_or(0),
            byte_size: ds.byte_size(),
        })
    }

    /// Ensures `<feeds_dir>/<sha256>.data` is present locally, hydrating from remote store on miss.
    pub async fn ensure_local(&self, sha256: &str) -> Result<PathBuf, FeedStoreError> {
        let local_path = self.blob_path(sha256)?;
        if let Ok(meta) = tokio::fs::metadata(&local_path).await
            && meta.len() > 0
        {
            return Ok(local_path);
        }

        let Some(remote) = &self.remote else {
            return Err(FeedStoreError::NotFound(sha256.to_string()));
        };

        tokio::fs::create_dir_all(&self.feeds_dir).await?;
        let tmp_path = self
            .feeds_dir
            .join(format!(".tmp-hydrate-{}", Uuid::new_v4()));
        let mut file = tokio::fs::File::create(&tmp_path).await?;
        let mut hasher = Sha256::new();
        let stream_res = remote.stream_to_file(sha256, &mut file, &mut hasher).await;
        if let Err(e) = stream_res {
            drop(file);
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(e);
        }

        if let Err(e) = file.flush().await.and(file.sync_all().await) {
            drop(file);
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(FeedStoreError::Io(e));
        }
        drop(file);

        let actual_sha = hex::encode(hasher.finalize());
        if actual_sha != sha256 {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(FeedStoreError::Remote(format!(
                "hydrated blob checksum mismatch: expected {}, got {}",
                sha256, actual_sha
            )));
        }

        set_readonly_permissions(&tmp_path).await;
        if let Err(e) = tokio::fs::rename(&tmp_path, &local_path).await {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(FeedStoreError::Io(e));
        }
        Ok(local_path)
    }

    /// Removes local and remote blobs for `sha256` once no metadata row references it.
    pub async fn delete_blob(&self, sha256: &str) -> Result<(), FeedStoreError> {
        let local_path = self.blob_path(sha256)?;
        match tokio::fs::remove_file(&local_path).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(FeedStoreError::Io(e)),
        }
        if let Some(remote) = &self.remote {
            remote.delete_blob(sha256).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_feed_store_stream_ingest_dedup_limit_and_failover_hydration() {
        let primary_dir = tempdir().unwrap();
        let secondary_dir = tempdir().unwrap();
        let remote_dir = tempdir().unwrap();

        let remote_backend: Arc<dyn FeedBlobStore> = Arc::new(DirectoryFeedBackend {
            dir: remote_dir.path().to_path_buf(),
        });
        let primary = FeedStore::new(
            primary_dir.path().to_path_buf(),
            1024,
            Some(Arc::clone(&remote_backend)),
        )
        .unwrap();
        let secondary = FeedStore::new(
            secondary_dir.path().to_path_buf(),
            1024,
            Some(Arc::clone(&remote_backend)),
        )
        .unwrap();

        // 1. Streaming upload succeeds and indexes CSV headers + row_count
        let payload = vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"id,tier\n")),
            Ok(Bytes::from_static(b"001,gold\n002,silver\n")),
        ];
        let ingested = primary
            .ingest_async_stream(stream::iter(payload), "csv")
            .await
            .unwrap();
        assert_eq!(ingested.row_count, 2);
        assert_eq!(ingested.headers, vec!["id", "tier"]);
        assert!(ingested.local_path.exists());

        // 2. Secondary Manager cache miss automatically hydrates from remote FeedBlobStore
        assert!(!secondary.blob_path(&ingested.sha256).unwrap().exists());
        let hydrated_path = secondary.ensure_local(&ingested.sha256).await.unwrap();
        assert!(hydrated_path.exists());
        let ds = MappedDataSource::open(&hydrated_path, "csv").unwrap();
        assert_eq!(ds.row_count(), 2);

        // 3. Exceeding max_feed_bytes returns PayloadTooLarge and leaves no temp files
        let oversized = vec![Ok::<Bytes, std::io::Error>(Bytes::from(vec![b'a'; 2048]))];
        let err = primary
            .ingest_async_stream(stream::iter(oversized), "csv")
            .await
            .unwrap_err();
        assert!(matches!(err, FeedStoreError::PayloadTooLarge { .. }));
        let leftovers: Vec<_> = std::fs::read_dir(primary.feeds_dir())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with(".tmp-"))
            .collect();
        assert!(leftovers.is_empty(), "temp files must be cleaned up");

        // 4. Path traversal & invalid sha256 rejected
        assert!(validate_dataset_name("../etc/passwd").is_err());
        assert!(validate_dataset_name("a/b").is_err());
        assert!(validate_dataset_name("").is_err());
        assert!(validate_sha256("not-a-sha").is_err());
    }
}
