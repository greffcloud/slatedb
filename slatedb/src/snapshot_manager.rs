use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

use crate::oracle::{DbOracle, Oracle};
use crate::transaction_manager::TransactionManager;
use crate::utils::IdGenerator;
use slatedb_common::DbRand;

/// The registration of a snapshot's or a transaction's sequence number, which memtable flushes
/// and compaction retain what it sees of. The snapshot or the transaction holds it, and so does
/// every iterator of its scans: the registration ends when the last of them drops, so an
/// iterator that outlives its snapshot or its transaction still reads a state that its sequence
/// number sees.
pub(crate) struct RetentionPin {
    registration: Option<Registration>,
}

enum Registration {
    Snapshot {
        manager: Arc<SnapshotManager>,
        id: Uuid,
    },
    Transaction {
        manager: Arc<TransactionManager>,
        id: Uuid,
    },
}

impl RetentionPin {
    /// The pin of the snapshot `id`, which `manager` registered.
    pub(crate) fn snapshot(manager: Arc<SnapshotManager>, id: Uuid) -> Arc<Self> {
        Arc::new(Self {
            registration: Some(Registration::Snapshot { manager, id }),
        })
    }

    /// The pin of the transaction `id`, whose sequence number `manager` retains.
    pub(crate) fn transaction(manager: Arc<TransactionManager>, id: Uuid) -> Arc<Self> {
        Arc::new(Self {
            registration: Some(Registration::Transaction { manager, id }),
        })
    }

    /// Leaves the release of the registration to the caller.
    pub(crate) fn disarm(mut self) {
        self.registration = None;
    }
}

impl Drop for RetentionPin {
    fn drop(&mut self) {
        match self.registration.take() {
            Some(Registration::Snapshot { manager, id }) => manager.drop_snapshot(&id),
            Some(Registration::Transaction { manager, id }) => manager.release_retention(&id),
            None => {}
        }
    }
}

/// Tracks active snapshot registrations by sequence number.
///
/// `DbSnapshot` instances register here so the flusher/compactor knows the
/// oldest seq that must be retained.
pub(crate) struct SnapshotManager {
    inner: RwLock<SnapshotManagerInner>,
    db_rand: Arc<DbRand>,
}

struct SnapshotManagerInner {
    pins: ActivePins,
    /// The oracle for tracking the last committed sequence number.
    oracle: Arc<DbOracle>,
}

impl SnapshotManager {
    pub(crate) fn new(oracle: Arc<DbOracle>, db_rand: Arc<DbRand>) -> Self {
        Self {
            inner: RwLock::new(SnapshotManagerInner {
                pins: ActivePins::default(),
                oracle,
            }),
            db_rand,
        }
    }

    pub(crate) fn new_snapshot(&self, seq: Option<u64>) -> (Uuid, u64) {
        let snapshot_id = self.db_rand.rng().gen_uuid();
        let mut inner = self.inner.write();
        let seq = seq.unwrap_or_else(|| inner.oracle.last_committed_seq());
        inner.pins.insert(snapshot_id, seq, None);
        (snapshot_id, seq)
    }

    pub(crate) fn new_tenant_snapshot(&self, tenant: Scope, seq: Option<u64>) -> (Uuid, u64) {
        let id = self.db_rand.rng().gen_uuid();
        let mut inner = self.inner.write();
        let seq = seq.unwrap_or_else(|| inner.oracle.last_committed_seq());
        inner.pins.insert(id, seq, Some(tenant));
        (id, seq)
    }

    pub(crate) fn drop_snapshot(&self, snapshot_id: &Uuid) {
        let removed = self.inner.write().pins.remove(snapshot_id);
        assert!(
            removed.is_some(),
            "drop_snapshot called on snapshot_id that is not tracked"
        );
    }

    /// The min started_seq of all active snapshots. This value
    /// is useful to inform the compactor about the min seq of data still needed to be
    /// retained for active snapshots, so that the compactor can avoid deleting the
    /// data that is still needed.
    ///
    /// The manifest writer samples this value for `recent_snapshot_min_seq`
    /// before each manifest write.
    pub(crate) fn min_active_seq(&self) -> Option<u64> {
        self.inner.read().pins.min()
    }

    pub(crate) fn retention(&self, mut plan: PinPlan) -> Retention {
        self.inner.read().pins.collect(&mut plan);
        plan.finish()
    }
}

/// The pin covers a logical namespace, including segments that the writer creates later.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) enum Scope {
    Tenant(crate::TenantId),
    Single(u64),
    Segmented(u64),
}

impl Scope {
    // Only the private constructors of Scoped can supply a prefix.
    pub(crate) fn from_prefix(prefix: &[u8]) -> Self {
        match prefix.len() {
            8 => Self::Single(u64::from_be_bytes(prefix.try_into().unwrap())),
            16 => Self::Segmented(u64::from_be_bytes(prefix[8..].try_into().unwrap())),
            _ => Self::Tenant(prefix.try_into().expect("fixed tenant prefix")),
        }
    }

    fn for_row(&self, key: &[u8]) -> Option<Self> {
        match self {
            Self::Tenant(_) => Some(Self::Tenant(*key.first_chunk()?)),
            Self::Single(_) => Some(Self::Single(u64::from_be_bytes(*key.first_chunk()?))),
            Self::Segmented(_) => Some(Self::Segmented(u64::from_be_bytes(
                *key.get(8..)?.first_chunk()?,
            ))),
        }
    }
}

/// Keep common registrations compact. Each manager samples the sequence under its own lock.
#[derive(Default)]
pub(crate) struct ActivePins {
    global: HashMap<Uuid, u64>,
    tenants: HashMap<Uuid, (Scope, u64)>,
}

impl ActivePins {
    pub(crate) fn insert(&mut self, id: Uuid, seq: u64, tenant: Option<Scope>) {
        match tenant {
            Some(tenant) => {
                self.tenants.insert(id, (tenant, seq));
            }
            None => {
                self.global.insert(id, seq);
            }
        }
    }

    pub(crate) fn remove(&mut self, id: &Uuid) -> Option<u64> {
        if !self.tenants.is_empty() {
            if let Some((_, seq)) = self.tenants.remove(id) {
                // Reuse small allocations across successive transactions.
                if self.tenants.capacity() > 4 * self.tenants.len().max(8) {
                    self.tenants.shrink_to_fit();
                }
                return Some(seq);
            }
        }
        self.global.remove(id)
    }

    pub(crate) fn min(&self) -> Option<u64> {
        self.global
            .values()
            .copied()
            .chain(self.tenants.values().map(|p| p.1))
            .min()
    }

    pub(crate) fn collect(&self, plan: &mut PinPlan) {
        plan.global = self.global.values().copied().fold(plan.global, u64::min);
        let bound = plan.global;
        plan.pins.extend(
            self.tenants
                .values()
                .copied()
                .filter(|(_, seq)| *seq < bound),
        );
    }
}

pub(crate) struct PinPlan {
    pub(crate) global: u64,
    pub(crate) pins: Vec<(Scope, u64)>,
}

impl PinPlan {
    // Sort after releasing both registration locks. Keep the oldest pin for each tenant.
    fn finish(self) -> Retention {
        let Self { global, mut pins } = self;
        pins.retain(|(_, seq)| *seq < global);
        let Some(min) = pins.iter().map(|p| p.1).min() else {
            return Some(global).into();
        };
        pins.sort_unstable();
        // A raw handle can add legacy pins to a cell. Retain all versions in that case.
        if std::mem::discriminant(&pins[0].0) != std::mem::discriminant(&pins.last().unwrap().0) {
            return Some(min).into();
        }
        pins.dedup_by_key(|p| p.0);
        // A long upload can outlive thousands of scans of a single tenant.
        if pins.capacity() > 4 * pins.len().max(8) {
            pins.shrink_to_fit();
        }
        Retention {
            min: Some(min),
            scopes: Some(Arc::new(Scopes { global, pins })),
        }
    }
}

/// All readers understand the conservative scalar. Only local jobs use the finer bounds.
#[derive(Clone)]
pub(crate) struct Retention {
    pub(crate) min: Option<u64>,
    pub(crate) scopes: Option<Arc<Scopes>>,
}

impl From<Option<u64>> for Retention {
    fn from(min: Option<u64>) -> Self {
        Self { min, scopes: None }
    }
}

#[derive(PartialEq)]
pub(crate) struct Scopes {
    global: u64,
    pins: Vec<(Scope, u64)>,
}

impl Scopes {
    /// Keys advance in namespace order within each segment. A new segment can restart at zero.
    pub(crate) fn boundary(&self, key: &[u8], cursor: &mut usize) -> u64 {
        let Some(prefix) = self.pins[0].0.for_row(key) else {
            return self.global;
        };
        if *cursor > 0 && self.pins[*cursor - 1].0 >= prefix {
            *cursor = self.pins.partition_point(|p| p.0 < prefix);
        }
        while let Some((id, seq)) = self.pins.get(*cursor) {
            match id.cmp(&prefix) {
                std::cmp::Ordering::Less => *cursor += 1,
                std::cmp::Ordering::Equal => return *seq,
                std::cmp::Ordering::Greater => break,
            }
        }
        self.global
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db_status::DbStatusManager;

    fn new_snapshot_manager(seq: u64) -> SnapshotManager {
        SnapshotManager::new(
            Arc::new(DbOracle::new(
                seq,
                seq,
                seq,
                Arc::new(DbStatusManager::new(seq)),
            )),
            Arc::new(DbRand::new(0)),
        )
    }

    #[test]
    fn test_new_snapshot_uses_oracle_seq() {
        let mgr = new_snapshot_manager(123);

        let (_, seq) = mgr.new_snapshot(None);
        assert_eq!(seq, 123);
    }

    #[test]
    fn test_new_snapshot_and_min_seq() {
        let mgr = new_snapshot_manager(0);
        assert_eq!(mgr.min_active_seq(), None);

        mgr.new_snapshot(Some(10));
        assert_eq!(mgr.min_active_seq(), Some(10));

        mgr.new_snapshot(Some(5));
        assert_eq!(mgr.min_active_seq(), Some(5));

        mgr.new_snapshot(Some(20));
        assert_eq!(mgr.min_active_seq(), Some(5));
    }

    #[test]
    fn test_drop_snapshot_removes_entry() {
        let mgr = new_snapshot_manager(0);
        let (snapshot_10, _) = mgr.new_snapshot(Some(10));
        let (snapshot_20, _) = mgr.new_snapshot(Some(20));
        assert_eq!(mgr.min_active_seq(), Some(10));

        mgr.drop_snapshot(&snapshot_10);
        assert_eq!(mgr.min_active_seq(), Some(20));

        mgr.drop_snapshot(&snapshot_20);
        assert_eq!(mgr.min_active_seq(), None);
    }

    #[test]
    fn test_multiple_snapshots_with_same_seq() {
        let mgr = new_snapshot_manager(0);
        let (snapshot_1, _) = mgr.new_snapshot(Some(10));
        let (snapshot_2, _) = mgr.new_snapshot(Some(10));
        let (snapshot_3, _) = mgr.new_snapshot(Some(10));

        mgr.drop_snapshot(&snapshot_1);
        assert_eq!(mgr.min_active_seq(), Some(10));

        mgr.drop_snapshot(&snapshot_2);
        assert_eq!(mgr.min_active_seq(), Some(10));

        mgr.drop_snapshot(&snapshot_3);
        assert_eq!(mgr.min_active_seq(), None);
    }

    #[test]
    #[should_panic]
    fn test_drop_snapshot_nonexistent_panics() {
        let mgr = new_snapshot_manager(0);
        mgr.drop_snapshot(&Uuid::nil());
    }
}
