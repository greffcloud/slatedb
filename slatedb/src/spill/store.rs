//! Give the existing SST reader a read-only view of a single mapped file.
use super::disk::Mapped;
use async_trait::async_trait;
use futures::stream::{self, BoxStream};
use object_store::{
    path::Path, CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use std::{fmt, sync::Arc};

#[derive(Debug)]
pub(super) struct LocalStore(pub(super) Arc<Mapped>);

impl fmt::Display for LocalStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SlateDB local SST")
    }
}

fn unsupported() -> object_store::Error {
    object_store::Error::NotSupported {
        source: "read-only spill file".into(),
    }
}

#[async_trait]
impl ObjectStore for LocalStore {
    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        let size = self.0.len() as u64;
        let range = match options.range {
            Some(r) => r
                .as_range(size)
                .map_err(|source| object_store::Error::Generic {
                    store: "spill",
                    source: Box::new(source),
                })?,
            None => 0..size,
        };
        let meta = ObjectMeta {
            location: path.clone(),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size,
            e_tag: None,
            version: None,
        };
        let value = if options.head {
            bytes::Bytes::new()
        } else {
            self.0.read(range.clone()).await?
        };
        Ok(GetResult {
            meta,
            range,
            payload: GetResultPayload::Stream(Box::pin(stream::once(async move { Ok(value) }))),
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }
    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Err(unsupported())
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(unsupported())
    }
    fn delete_stream(
        &self,
        _: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        Box::pin(stream::once(async { Err(unsupported()) }))
    }
    fn list(&self, _: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        Box::pin(stream::empty())
    }
    async fn list_with_delimiter(&self, _: Option<&Path>) -> Result<ListResult> {
        Err(unsupported())
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(unsupported())
    }
}
