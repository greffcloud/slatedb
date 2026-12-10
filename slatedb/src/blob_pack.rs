//! Binary records for values stored outside SSTs.

use bytes::{Buf, BufMut, Bytes};
use object_store::buffered::BufWriter;
use parking_lot::Mutex;
use std::{collections::BTreeMap, sync::Arc};
use tokio::io::AsyncWriteExt;
use ulid::Ulid;

use crate::{error::SlateDBError, sst_upload::SstUploadGuard, tablestore::TableStore};

pub const BLOB_PACK_FORMAT_VERSION_V1: u16 = 1;
const HEADER: &[u8; 8] = b"SLBP\x00\x01\x00\x00";
const RECORD_HEADER: usize = 13;

#[derive(Clone)]
pub(crate) struct BlobRef {
    pub id: Ulid,
    pub offset: u64,
    pub len: u32,
    hash: [u8; 32],
}

pub(crate) type BlobPassthrough = Arc<Mutex<BTreeMap<(Bytes, u64), BlobRef>>>;

impl BlobRef {
    pub(crate) const ENCODED_LEN: usize = 61;

    pub(crate) fn encode(&self) -> Bytes {
        let mut bytes = Vec::with_capacity(Self::ENCODED_LEN);
        bytes.put_u8(1);
        bytes.extend(self.id.to_bytes());
        bytes.put_u64(self.offset);
        bytes.put_u32(self.len);
        bytes.extend(self.hash);
        bytes.into()
    }

    pub(crate) fn parse(mut bytes: &[u8]) -> Result<Self, SlateDBError> {
        if bytes.len() != Self::ENCODED_LEN || bytes.get_u8() != 1 {
            return Err(SlateDBError::InvalidDBState);
        }
        let id = Ulid(bytes.get_u128());
        let offset = bytes.get_u64();
        let len = bytes.get_u32();
        if offset < 8 || len < 13 || offset.checked_add(u64::from(len)).is_none() {
            return Err(SlateDBError::InvalidDBState);
        }
        Ok(Self {
            id,
            offset,
            len,
            hash: bytes.try_into().map_err(|_| SlateDBError::InvalidDBState)?,
        })
    }

    pub(crate) fn decode(&self, record: Bytes) -> Result<Bytes, SlateDBError> {
        let invalid = || SlateDBError::ChecksumMismatch { path: None };
        if record.len() != self.len as usize || record.len() < RECORD_HEADER {
            return Err(invalid());
        }
        let mut header = &record[..RECORD_HEADER];
        let codec = header.get_u8();
        let raw_len = header.get_u32() as usize;
        let stored_len = header.get_u32() as usize;
        let checksum = header.get_u32();
        let stored = record.slice(RECORD_HEADER..);
        if stored.len() != stored_len
            || crc32c::crc32c_append(crc32c::crc32c(&record[..9]), &stored) != checksum
        {
            return Err(invalid());
        }
        let raw = match codec {
            0 if raw_len == stored_len => stored,
            1 => lz4_flex::block::decompress(&stored, raw_len)
                .map_err(|_| invalid())?
                .into(),
            _ => return Err(invalid()),
        };
        if raw.len() != raw_len || blake3::hash(&raw).as_bytes() != &self.hash {
            return Err(invalid());
        }
        Ok(raw)
    }
}

struct ActivePack {
    id: Ulid,
    size: u64,
    writer: BufWriter,
    guard: SstUploadGuard,
}

#[derive(Default)]
pub(crate) struct PackWriter {
    active: Option<ActivePack>,
    index: u64,
}

impl PackWriter {
    pub(crate) async fn append(
        &mut self,
        store: &TableStore,
        base: Ulid,
        value: &[u8],
        compress: bool,
        target: usize,
    ) -> Result<BlobRef, SlateDBError> {
        if self
            .active
            .as_ref()
            .is_some_and(|pack| pack.size >= target as u64)
        {
            self.close().await?;
        }
        if self.active.is_none() {
            let mut hash = blake3::Hasher::new();
            hash.update(&base.to_bytes());
            hash.update(&self.index.to_be_bytes());
            let random = u128::from_be_bytes(
                hash.finalize().as_bytes()[..16]
                    .try_into()
                    .expect("16 digest bytes"),
            );
            let id = Ulid::from_parts(base.timestamp_ms(), random);
            self.index += 1;
            let (writer, guard) = store.blob_writer(id);
            let pack = self.active.insert(ActivePack {
                id,
                size: 8,
                writer,
                guard,
            });
            pack.writer.write_all(HEADER).await?;
        }
        let pack = self.active.as_mut().expect("pack is open");
        let compressed = compress
            .then(|| lz4_flex::block::compress(value))
            .filter(|data| data.len() < value.len());
        let payload = compressed.as_deref().unwrap_or(value);
        let mut header = Vec::with_capacity(RECORD_HEADER);
        header.put_u8(u8::from(compressed.is_some()));
        header.put_u32(
            value
                .len()
                .try_into()
                .map_err(|_| SlateDBError::InvalidDBState)?,
        );
        let len = u32::try_from(payload.len())
            .ok()
            .and_then(|n| n.checked_add(13))
            .ok_or(SlateDBError::InvalidDBState)?;
        header.put_u32(len - 13);
        header.put_u32(crc32c::crc32c_append(crc32c::crc32c(&header), payload));
        pack.writer.write_all(&header).await?;
        pack.writer.write_all(payload).await?;
        let reference = BlobRef {
            id: pack.id,
            offset: pack.size,
            len,
            hash: *blake3::hash(value).as_bytes(),
        };
        pack.size += u64::from(len);
        Ok(reference)
    }

    pub(crate) async fn close(&mut self) -> Result<(), SlateDBError> {
        if let Some(pack) = &mut self.active {
            pack.writer.shutdown().await?;
            pack.guard.disarm();
        }
        self.active = None;
        Ok(())
    }

    pub(crate) async fn abort(&mut self) {
        if let Some(mut pack) = self.active.take() {
            if let Err(error) = pack.guard.abort().await {
                log::warn!("Blob upload abort failed: {error}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verify_raw_and_compressed_records_before_returning_values() {
        let raw = vec![42; 4096];
        for codec in [0, 1] {
            let payload = if codec == 0 {
                raw.clone()
            } else {
                lz4_flex::block::compress(&raw)
            };
            let mut record = vec![codec];
            record.put_u32(raw.len() as u32);
            record.put_u32(payload.len() as u32);
            record.put_u32(crc32c::crc32c_append(crc32c::crc32c(&record), &payload));
            record.extend(payload);
            let mut reference = BlobRef {
                id: Ulid::nil(),
                offset: 8,
                len: record.len() as u32,
                hash: *blake3::hash(&raw).as_bytes(),
            };
            let stored = Bytes::from(record);
            assert_eq!(reference.decode(stored.clone()).unwrap(), raw);
            reference.hash[0] ^= 1;
            assert!(reference.decode(stored.clone()).is_err());
            reference.hash[0] ^= 1;
            let mut corrupt = stored.to_vec();
            corrupt[9] ^= 1;
            assert!(reference.decode(corrupt.into()).is_err());
        }
    }
}
