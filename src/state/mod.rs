//! Gerenciamento de estado particionado por chave, broadcast, durabilidade WAL, LSM-Tree, Bloom Cache e Checkpoints Incrementais.

pub mod backend;
pub mod changelog_backend;
pub mod bloom_cache;
pub mod broadcast;
pub mod durable;
pub mod incremental_ckpt;
pub mod keyed;
pub mod lsm;
pub mod lsm_disk;
pub mod ttl;

pub use changelog_backend::{ChangelogBackendStats, ChangelogStateBackend, StateChangelogEntry, StateMutationOp, CHANGELOG_MAGIC};
pub use backend::{
    open_disk_lsm_state_backend, open_file_state_backend, open_lsm_state_backend,
    open_persistent_lsm_state_backend, FileStateBackend, FsStateBackend, LsmStateBackend,
    MemoryStateBackend, OwnedStateBackend, StateBackend,
};
pub use lsm_disk::{DiskLsmManifest, DiskLsmStateBackend, DiskLsmStats, LruValueCache, DISK_LSM_MANIFEST_VERSION};
pub use bloom_cache::*;
// Explicit re-export disambiguates against the crate-private `lsm::compute_crc32` glob.
pub use bloom_cache::compute_crc32;
pub use broadcast::{BroadcastConnect, BroadcastState, Connected, ReadOnlyBroadcast};
pub use durable::{
    CompactionStats, DurableKeyedState, RecoveryPolicy, RecoveryStats, SyncPolicy, WalOpCode,
    FILE_HEADER_SIZE, FRAME_HEADER_SIZE, MAX_KEY_LEN, MAX_NAMESPACE_LEN, MAX_VALUE_LEN,
    OP_CHECKPOINT_MARKER, OP_CLEAR_NAMESPACE, OP_DELETE, OP_PUT, WAL_MAGIC, WAL_VERSION,
};
pub use incremental_ckpt::*;
pub use keyed::{KeyedState, ValueState};
pub use lsm::*;
pub use ttl::{TtlUpdateType, TtlValueState};
