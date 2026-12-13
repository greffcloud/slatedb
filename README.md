<a href="https://slatedb.io">
  <img src="https://github.com/slatedb/slatedb/blob/main/website/public/img/slatedb-gh-banner.png?raw=true" alt="SlateDB" width="100%">
</a>

<a href="https://crates.io/crates/slatedb">![Crates.io Version](https://img.shields.io/crates/v/slatedb?style=flat-square)</a>
![GitHub License](https://img.shields.io/github/license/slatedb/slatedb?style=flat-square)
<a href="https://slatedb.io">![slatedb.io](https://img.shields.io/badge/site-slatedb.io-00A1FF?style=flat-square)</a>
<a href="https://discord.gg/mHYmGy5MgA">![Discord](https://img.shields.io/discord/1232385660460204122?style=flat-square)</a>
<a href="https://docs.rs/slatedb/latest/slatedb/">![Docs](https://img.shields.io/badge/docs-docs.rs-00A1FF?style=flat-square)</a>
<a href="https://github.dosu.com/slatedb/slatedb/ask">![Dosu](https://img.shields.io/badge/bot-dosu.dev-dd404a?style=flat-square)</a>
<a href="https://opencollective.com/commonhaus-foundation/projects/slatedb">![OpenCollective](https://img.shields.io/badge/donate-opencollective.com-287233?style=flat-square)</a>

## Introduction

[SlateDB](https://slatedb.io) is an embedded storage engine built as a [log-structured merge-tree](https://en.wikipedia.org/wiki/Log-structured_merge-tree). Unlike traditional LSM-tree storage engines, SlateDB writes data to object storage (S3, GCS, ABS, MinIO, Tigris, and so on). Leveraging object storage allows SlateDB to provide bottomless storage capacity, high durability, and easy replication. The trade-off is that object storage has a higher latency and higher API cost than local disk.

To mitigate high write API costs (PUTs), SlateDB batches writes. Rather than writing every `put()` call to object storage, MemTables are flushed periodically to object storage as a string-sorted table (SST). The flush interval is configurable.

Write operations return a `WriteHandle` after updating the in-memory WAL and MemTable. Call `handle.await_durable().await` to wait for one write to become durable, or call `db.flush().await` to flush all pending writes.

To mitigate read latency and read API costs (GETs), SlateDB will use standard LSM-tree caching techniques: in-memory block caches, compression, bloom filters, and local SST disk caches.

Checkout [slatedb.io](https://slatedb.io) to learn more.

## Get Started

In this fork, `Db` and `DbReader` give applications [namespace handles](docs/namespaces.md).
For an existing database with unscoped keys or custom routing, use `RawDb` and `RawDbReader`.
Point the `slatedb` dependency at this fork.

```rust
use slatedb::{bytes::Bytes, object_store::memory::InMemory, Db, Error};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let db = Db::open("example", Arc::new(InMemory::new())).await?;
    let main = db.main();
    let value = Bytes::from_static(b"value");
    main.put(b"key", value.clone()).await?.await_durable().await?;
    assert_eq!(main.get(b"key").await?, Some(value));
    assert_eq!(db.namespace(42).get(b"key").await?, None);
    db.close().await
}
```

SlateDB uses the [`object_store`](https://docs.rs/object_store/latest/object_store/) crate to interact with object storage, and therefore supports any object storage that implements the `ObjectStore` trait. You can use the crate in your project to interact with any object storage that implements the `ObjectStore` trait. SlateDB also re-exports the [`object_store`](https://docs.rs/object_store/latest/object_store/) crate for your convenience.

## Documentation

Visit [slatedb.io](https://slatedb.io) to learn more.

## Bindings

- [Go](https://github.com/slatedb/slatedb/tree/main/bindings/go) (official)
- [Java](https://github.com/slatedb/slatedb/tree/main/bindings/java) (official)
- [Node.js / TypeScript](https://github.com/slatedb/slatedb/tree/main/bindings/node) (official)
- [.NET](https://github.com/Pulsy-Global/slatedb-dotnet)
- [.NET](https://github.com/dotstream/slatedb-csharp-binding)
- [Python](https://github.com/slatedb/slatedb/tree/main/bindings/python) (official)
- [Ruby](https://github.com/catkins/slatedb-rb)
- [TypeScript](https://github.com/gadget-inc/slatedb-node)

## Features

- [x] Basic API (get, put, delete)
- [x] SSTs on object storage
- [x] Range queries ([#8](https://github.com/slatedb/slatedb/issues/8))
- [x] Block cache ([#15](https://github.com/slatedb/slatedb/issues/15))
- [x] Disk cache ([#9](https://github.com/slatedb/slatedb/issues/9))
- [x] Compression ([#10](https://github.com/slatedb/slatedb/issues/10))
- [x] Bloom filters ([#11](https://github.com/slatedb/slatedb/issues/11))
- [x] Manifest persistence ([#14](https://github.com/slatedb/slatedb/issues/14))
- [x] Compaction ([#7](https://github.com/slatedb/slatedb/issues/7))
- [x] Transactions ([#785](https://github.com/slatedb/slatedb/issues/785))
- [x] Merge operator ([#328](https://github.com/slatedb/slatedb/issues/328))
- [x] Clones ([#49](https://github.com/slatedb/slatedb/issues/49))
- [ ] Range deletions ([#577](https://github.com/slatedb/slatedb/issues/577))
- [x] Change data capture (CDC) ([#249](https://github.com/slatedb/slatedb/issues/249))
- [x] Database split/merge ([RFC](https://github.com/slatedb/slatedb/blob/main/rfcs/0004-checkpoints.md#manifest-projection-and-union))

## Release Schedule

SlateDB follows Semantic Versioning. We release new versions approximately every 2 months at the end of each even month (February, April, and so on). Each release can read storage formats written by the three previous minor releases (about six months), and by the next minor release so that upgrades can be rolled out and rolled back one process at a time. See [compatibility guide](https://slatedb.io/docs/operations/compatibility/) for upgrade instructions. We do not currently guarantee API compatibility at this time (we reserve the right to break compile-time API compatibility).

## Adopters

See who's using SlateDB.

- [4og.io](https://4og.io)
- [Atomix](https://www.atomix.com)
- [Cloudmersive](https://cloudmersive.com)
- [Dropbox](https://www.dropbox.com)
- [Embucket](https://www.embucket.com)
- [Gadget](https://gadget.dev)
- [Goldsky](https://goldsky.com)
- [HelixDB](https://github.com/HelixDB/helix-db)
- [Malstrom](https://github.com/MalstromDevelopers/malstrom)
- [Massive](https://massive.com)
- [Mav9](https://mav9.com)
- [Merklemap](https://merklemap.com)
- [OpenData](https://www.opendata.dev)
- [Prisma](https://www.prisma.io)
- [Responsive](https://responsive.dev)
- [Rivet](https://rivet.dev)
- [s2-lite](https://github.com/s2-streamstore/s2)
- [Storrito](https://storrito.com)
- [Supermetal](https://supermetal.io)
- [Taquba](https://github.com/micllam/taquba)
- [Tasklet](https://tasklet.ai)
- [Tensorlake](https://www.tensorlake.ai)
- [Triplox](https://github.com/fiv0/triplox)
- [Volga](https://github.com/volga-project/volga)
- [WombatKV](https://github.com/Venkat2811/wombatkv)
- [ZeroFS](https://zerofs.net)
- [LixRay](https://lixray.com)

## Talks

- [SlateDB - Object native LSM tree](https://www.youtube.com/watch?v=KEtVKZMPY0Q) (Almog Gavra, 2026)
- [Internals of SlateDB: An Embedded Key-Value Store Built on Object Storage](https://www.youtube.com/watch?v=gcTRXZeKbNg) (Vignesh Chandramohan, 2025)
- [Internals of SlateDB — by Vignesh Chandramohan](https://www.youtube.com/watch?v=qqF_zFWqFYk) (Vignesh Chandramohan, 2025)
- [Database Internals - SlateDB](https://www.youtube.com/watch?v=wEAcNoJOBFI) (Chris Riccomini, 2024)
- [Building a Cloud Native LSM on Object Storage](https://www.p99conf.io/session/building-a-cloud-native-lsm-on-object-storage/) (Rohan Desai/Chris Riccomini, 2024)

## Infrastructure Sponsors

Thanks to the following companies for donating services and infrastructure to the SlateDB project.

- **[Pulumi](https://www.pulumi.com/)** - Open source platform for automating, securing, and managing cloud resources, configuration, and secrets.
- **[Tigris](https://www.tigrisdata.com/)** – Globally distributed S3-compatible object storage service.

## License

SlateDB is licensed under the Apache License, Version 2.0.

## Foundation

SlateDB is a member of the [Commonhaus Foundation](https://www.commonhaus.org/).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://github.com/commonhaus/artwork/blob/main/foundation/brand/png/CF_logo_horizontal_single_reverse_200px.png?raw=true">
  <img src="https://github.com/commonhaus/artwork/blob/main/foundation/brand/png/CF_logo_horizontal_single_default_200px.png?raw=true">
</picture>
