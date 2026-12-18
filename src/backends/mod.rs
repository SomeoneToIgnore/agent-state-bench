pub mod chunked_blob;
pub mod common;
pub mod db_file_cache;
pub mod indexed_rows;
pub mod raw_files;
pub mod raw_records;
pub mod single_blob_probe;
pub mod tiered_chunks;

use std::path::Path;

use crate::error::StoreResult;
use crate::store::{AgentStore, BackendKind};

pub async fn open_store(
    kind: BackendKind,
    root_dir: &Path,
    ulid: &str,
) -> StoreResult<Box<dyn AgentStore>> {
    match kind {
        BackendKind::RawRecords => Ok(Box::new(
            raw_records::RawRecordsStore::open(root_dir, ulid).await?,
        )),
        BackendKind::IndexedRows => Ok(Box::new(
            indexed_rows::IndexedRowsStore::open(root_dir, ulid).await?,
        )),
        BackendKind::ChunkedBlob => Ok(Box::new(
            chunked_blob::ChunkedBlobStore::open(root_dir, ulid).await?,
        )),
        BackendKind::TieredChunks => Ok(Box::new(
            tiered_chunks::TieredChunksStore::open(root_dir, ulid).await?,
        )),
        BackendKind::DbFileCache => Ok(Box::new(
            db_file_cache::DbFileCacheStore::open(root_dir, ulid).await?,
        )),
        BackendKind::RawFiles => Ok(Box::new(raw_files::RawFilesStore::open(root_dir, ulid)?)),
    }
}
