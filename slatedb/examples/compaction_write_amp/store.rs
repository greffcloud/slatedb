//! Count object-store operations at the SlateDB boundary.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::stream::{BoxStream, StreamExt};
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::*;
use slatedb::object_store_tag::{ObjectStoreCallTag, TableStoreKind};

pub(super) type Metrics = BTreeMap<String, u64>;

#[derive(Debug, Default)]
pub(super) struct Store {
    pub(super) inner: InMemory,
    counts: Arc<Mutex<Metrics>>,
}

impl fmt::Display for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("compaction benchmark store")
    }
}

fn category(path: &Path, extensions: Option<&Extensions>) -> &'static str {
    if let Some(tag) = extensions.and_then(ObjectStoreCallTag::from_extensions) {
        if tag.sst_type == slatedb::object_store_tag::SstType::Wal {
            return "wal";
        }
        return match tag.kind {
            TableStoreKind::Compactor => "compaction_sst",
            TableStoreKind::Main | TableStoreKind::Reader => "main_sst",
            TableStoreKind::GC => "gc_sst",
        };
    }
    path.as_ref()
        .split('/')
        .find_map(|part| match part {
            "manifest.boundary" => Some("manifest_boundary"),
            "compactions.boundary" => Some("compactions_boundary"),
            "manifest" => Some("manifest"),
            "compactions" => Some("compactions"),
            "blobs" => Some("blob"),
            "wal" => Some("wal"),
            "compacted" => Some("untagged_sst"),
            _ => None,
        })
        .unwrap_or("other")
}

impl Store {
    fn add(&self, group: &str, op: &str, value: u64) {
        *self
            .counts
            .lock()
            .unwrap()
            .entry(format!("{group}_{op}"))
            .or_default() += value;
    }

    pub(super) fn snapshot(&self) -> Metrics {
        self.counts.lock().unwrap().clone()
    }
}

#[derive(Debug)]
struct Upload {
    inner: Box<dyn MultipartUpload>,
    counts: Arc<Mutex<Metrics>>,
    group: &'static str,
}

#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let mut counts = self.counts.lock().unwrap();
        *counts
            .entry(format!("{}_put_bytes", self.group))
            .or_default() += data.content_length() as u64;
        *counts.entry(format!("{}_parts", self.group)).or_default() += 1;
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> Result<PutResult> {
        *self
            .counts
            .lock()
            .unwrap()
            .entry(format!("{}_multipart_completes", self.group))
            .or_default() += 1;
        self.inner.complete().await
    }

    async fn abort(&mut self) -> Result<()> {
        *self
            .counts
            .lock()
            .unwrap()
            .entry(format!("{}_multipart_aborts", self.group))
            .or_default() += 1;
        self.inner.abort().await
    }
}

#[async_trait::async_trait]
impl ObjectStore for Store {
    async fn put_opts(&self, path: &Path, data: PutPayload, opts: PutOptions) -> Result<PutResult> {
        let group = category(path, Some(&opts.extensions));
        self.add(group, "puts", 1);
        self.add(group, "put_bytes", data.content_length() as u64);
        self.inner.put_opts(path, data, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let group = category(path, Some(&opts.extensions));
        self.add(group, "puts", 1);
        self.add(group, "multipart", 1);
        Ok(Box::new(Upload {
            inner: self.inner.put_multipart_opts(path, opts).await?,
            counts: self.counts.clone(),
            group,
        }))
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        let group = category(path, Some(&opts.extensions));
        let head = opts.head;
        self.add(group, if head { "heads" } else { "gets" }, 1);
        if opts.range.is_some() {
            self.add(group, "range_gets", 1);
        }
        let result = self.inner.get_opts(path, opts).await?;
        if !head {
            self.add(group, "get_bytes", result.range.end - result.range.start);
        }
        Ok(result)
    }

    async fn get_ranges(&self, path: &Path, ranges: &[std::ops::Range<u64>]) -> Result<Vec<Bytes>> {
        self.add(category(path, None), "get_ranges_calls", 1);
        coalesce_ranges(
            ranges,
            |range| self.get_range(path, range),
            OBJECT_STORE_COALESCE_DEFAULT,
        )
        .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let counts = self.counts.clone();
        self.inner.delete_stream(
            locations
                .inspect_ok(move |path| {
                    *counts
                        .lock()
                        .unwrap()
                        .entry(format!("{}_deletes", category(path, None)))
                        .or_default() += 1;
                })
                .boxed(),
        )
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.add(
            category(prefix.unwrap_or(&Path::default()), None),
            "lists",
            1,
        );
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.add(
            category(prefix.unwrap_or(&Path::default()), None),
            "lists",
            1,
        );
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.add(category(to, None), "copies", 1);
        self.inner.copy_opts(from, to, opts).await
    }
}
