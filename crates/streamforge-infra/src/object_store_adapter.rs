//! An [`ObjectStorePort`] adapter over the `object_store` crate, giving
//! StreamForge S3/GCS/Azure/local/in-memory backends behind one interface.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use object_store::{path::Path as OsPath, ObjectStore, ObjectStoreExt, PutPayload};
use streamforge_core::{ObjectStorePort, PortError};

/// Adapts any [`object_store::ObjectStore`] to the domain [`ObjectStorePort`].
#[derive(Clone)]
pub struct ObjectStoreAdapter {
    inner: Arc<dyn ObjectStore>,
}

impl ObjectStoreAdapter {
    /// An in-memory backend (ideal for tests and ephemeral demos).
    #[must_use]
    pub fn in_memory() -> Self {
        Self {
            inner: Arc::new(object_store::memory::InMemory::new()),
        }
    }

    /// A local-filesystem backend rooted at `prefix`.
    ///
    /// # Errors
    /// Returns [`PortError`] if the prefix cannot be initialized.
    pub fn local(prefix: impl AsRef<std::path::Path>) -> Result<Self, PortError> {
        let fs = object_store::local::LocalFileSystem::new_with_prefix(prefix)
            .map_err(|e| PortError::Internal(e.to_string()))?;
        Ok(Self {
            inner: Arc::new(fs),
        })
    }

    /// Wraps a pre-built object store (e.g. an S3 client).
    #[must_use]
    pub fn from_arc(inner: Arc<dyn ObjectStore>) -> Self {
        Self { inner }
    }
}

fn map_err(e: object_store::Error) -> PortError {
    let msg = e.to_string();
    match e {
        object_store::Error::NotFound { .. } => PortError::Unavailable(msg),
        _ => PortError::Internal(msg),
    }
}

#[async_trait]
impl ObjectStorePort for ObjectStoreAdapter {
    async fn put(&self, path: &str, bytes: Bytes) -> Result<(), PortError> {
        let loc = OsPath::from(path);
        self.inner
            .put(&loc, PutPayload::from_bytes(bytes))
            .await
            .map_err(map_err)?;
        Ok(())
    }

    async fn get(&self, path: &str) -> Result<Bytes, PortError> {
        let loc = OsPath::from(path);
        let res = self.inner.get(&loc).await.map_err(map_err)?;
        res.bytes().await.map_err(map_err)
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, PortError> {
        let loc = OsPath::from(prefix);
        let mut stream = self.inner.list(Some(&loc));
        let mut out = Vec::new();
        while let Some(item) = stream.next().await {
            let meta = item.map_err(map_err)?;
            out.push(meta.location.to_string());
        }
        out.sort();
        Ok(out)
    }

    async fn delete(&self, path: &str) -> Result<(), PortError> {
        let loc = OsPath::from(path);
        self.inner.delete(&loc).await.map_err(map_err)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn in_memory_roundtrip() {
        let store = ObjectStoreAdapter::in_memory();
        store
            .put("a/b.parquet", Bytes::from_static(b"hello"))
            .await
            .unwrap();
        let got = store.get("a/b.parquet").await.unwrap();
        assert_eq!(&got[..], b"hello");
        let listed = store.list("a").await.unwrap();
        assert_eq!(listed, vec!["a/b.parquet".to_string()]);
        store.delete("a/b.parquet").await.unwrap();
        assert!(store.get("a/b.parquet").await.is_err());
    }

    #[tokio::test]
    async fn missing_object_is_unavailable() {
        let store = ObjectStoreAdapter::in_memory();
        let err = store.get("nope").await.unwrap_err();
        assert_eq!(err.code(), "unavailable");
    }
}
