//! One FIFO writer shares an immediate-durability commit across ready sessions.

use std::error::Error;
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};

use futures_util::future::BoxFuture;
use redb::{Database, Durability, ReadableTable, TableDefinition};
use tokio::sync::oneshot;

use crate::storage::{Change, Commit, Hash, REFERENCE, Result, Storage};

const SESSIONS: TableDefinition<&str, (u64, &[u8])> = TableDefinition::new("sessions");
const RECORDS: TableDefinition<(&str, u8, u64), &[u8]> = TableDefinition::new("records");
const BLOBS: TableDefinition<&Hash, &[u8]> = TableDefinition::new("blobs");
const RECEIPTS: TableDefinition<(&str, &str), (&Hash, &[u8])> = TableDefinition::new("receipts");
const BATCH_SIZE: usize = 32;

type Request = (Change, oneshot::Sender<Result<Commit>>);

pub struct RedbStore {
    db: Arc<Database>,
    tx: Option<mpsc::Sender<Request>>,
    writer: Option<JoinHandle<()>>,
}

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

impl RedbStore {
    pub fn open(path: &Path) -> Result<Self> {
        // redb also caches freshly written blob pages, outside the session LRU.
        let db = Database::builder()
            .set_cache_size(32 * 1024 * 1024)
            .create(path)
            .map_err(err)?;
        Self::from_db(db)
    }

    pub(crate) fn from_db(db: Database) -> Result<Self> {
        let db = Arc::new(db);
        // Create all tables before the first reader can run.
        write_batch(&db, &[]).map_err(err)?;
        let (tx, rx) = mpsc::channel();
        let writer_db = db.clone();
        let writer = thread::Builder::new()
            .name("redb-writer".into())
            .spawn(move || run_writer(&writer_db, rx))
            .map_err(err)?;
        Ok(Self {
            db,
            tx: Some(tx),
            writer: Some(writer),
        })
    }
}

impl Drop for RedbStore {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
    }
}

impl Storage for RedbStore {
    fn index(&self) -> Result<Vec<Vec<u8>>> {
        let txn = self.db.begin_read().map_err(err)?;
        let sessions = txn.open_table(SESSIONS).map_err(err)?;
        let mut index = Vec::new();
        for row in sessions.iter().map_err(err)? {
            let (_, value) = row.map_err(err)?;
            index.push(value.value().1.to_vec());
        }
        Ok(index)
    }

    fn read(&self, key: &str, kind: u8, from: u64, to: u64) -> Result<Vec<(u64, Vec<u8>)>> {
        let mut rows = Vec::new();
        if from > to {
            return Ok(rows);
        }
        let txn = self.db.begin_read().map_err(err)?;
        let records = txn.open_table(RECORDS).map_err(err)?;
        let range = (key, kind, from)..=(key, kind, to);
        for row in records.range(range).map_err(err)? {
            let (id, value) = row.map_err(err)?;
            rows.push((id.value().2, value.value().to_vec()));
        }
        Ok(rows)
    }

    fn blobs(&self, hashes: &[Hash]) -> Result<Vec<Vec<u8>>> {
        let txn = self.db.begin_read().map_err(err)?;
        let blobs = txn.open_table(BLOBS).map_err(err)?;
        hashes
            .iter()
            .map(|hash| {
                blobs
                    .get(hash)
                    .map_err(err)?
                    .map(|value| value.value().to_vec())
                    .ok_or_else(|| format!("missing blob {hash:02x?}"))
            })
            .collect()
    }

    fn receipt(&self, key: &str, id: &str) -> Result<Option<(Hash, Vec<u8>)>> {
        let txn = self.db.begin_read().map_err(err)?;
        let receipts = txn.open_table(RECEIPTS).map_err(err)?;
        Ok(receipts.get((key, id)).map_err(err)?.map(|value| {
            let (fingerprint, result) = value.value();
            (*fingerprint, result.to_vec())
        }))
    }

    fn commit(&self, change: Change) -> BoxFuture<'_, Result<Commit>> {
        Box::pin(async move {
            let (reply, ack) = oneshot::channel();
            self.tx
                .as_ref()
                .unwrap()
                .send((change, reply))
                .map_err(|_| "redb writer stopped")?;
            ack.await.map_err(|_| "redb writer stopped")?
        })
    }
}

fn run_writer(db: &Database, rx: mpsc::Receiver<Request>) {
    let mut batch = Vec::with_capacity(BATCH_SIZE);
    while let Ok(first) = rx.recv() {
        batch.push(first);
        batch.extend(rx.try_iter().take(BATCH_SIZE - 1));
        match write_batch(db, &batch) {
            Ok(results) => {
                for ((_, reply), result) in batch.drain(..).zip(results) {
                    let _ = reply.send(result);
                }
            }
            Err(error) => {
                for (_, reply) in batch.drain(..) {
                    let _ = reply.send(Err(error.to_string()));
                }
            }
        }
    }
}

// Conflicts reject only that request, while a database error aborts the entire batch.
fn write_batch(
    db: &Database,
    batch: &[Request],
) -> redb::Result<Vec<Result<Commit>>, Box<dyn Error>> {
    let mut txn = db.begin_write()?;
    txn.set_durability(Durability::Immediate);
    let mut results = Vec::with_capacity(batch.len());
    {
        let mut sessions = txn.open_table(SESSIONS)?;
        let mut records = txn.open_table(RECORDS)?;
        let mut blobs = txn.open_table(BLOBS)?;
        let mut receipts = txn.open_table(RECEIPTS)?;
        for (change, _) in batch {
            let key = change.key.as_str();
            if let Some(op) = &change.op {
                if let Some(value) = receipts.get((key, op.id.as_str()))? {
                    let (fingerprint, _) = value.value();
                    results.push(if *fingerprint == op.fingerprint {
                        Ok(Commit::Replay)
                    } else {
                        Err("operation fingerprint conflict".into())
                    });
                    continue;
                }
            }
            let current = sessions.get(key)?.map_or(0, |v| v.value().0);
            if current != change.version {
                results.push(Err(format!(
                    "version conflict: expected {}, found {current}",
                    change.version
                )));
                continue;
            }
            let Some(next) = current.checked_add(1) else {
                results.push(Err("session version overflow".into()));
                continue;
            };
            sessions.insert(key, (next, change.meta.as_slice()))?;
            // Before a large Pi view redb splits off one leaf per ascending insert.
            // A temporary right edge beyond all u32 refs lets the small rows share leaves.
            let edge = (key, REFERENCE, u64::MAX);
            let writing_refs = change.records.iter().any(|r| r.0 == REFERENCE);
            if writing_refs {
                records.insert(edge, &[][..])?;
            }
            for (kind, seq, bytes) in &change.records {
                let id = (key, *kind, *seq);
                if bytes.is_empty() {
                    records.remove(id)?;
                } else {
                    records.insert(id, bytes.as_slice())?;
                }
            }
            if writing_refs {
                records.remove(edge)?;
            }
            for (hash, bytes) in &change.blobs {
                if blobs.get(hash)?.is_none() {
                    blobs.insert(hash, bytes.as_slice())?;
                }
            }
            if let Some(op) = &change.op {
                receipts.insert(
                    (key, op.id.as_str()),
                    (&op.fingerprint, op.result.as_slice()),
                )?;
            }
            results.push(Ok(Commit::Applied));
        }
    }
    #[cfg(test)]
    if !batch.is_empty() && std::env::var_os("REDB_CRASH_BEFORE_COMMIT").is_some() {
        std::process::exit(71);
    }
    txn.commit()?;
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::Op;

    fn change(id: &str, n: u8) -> Change {
        Change {
            key: "s".into(),
            version: 0,
            meta: vec![n],
            records: vec![(1, 2, vec![n])],
            blobs: vec![([n; 32], vec![n])],
            op: Some(Op {
                id: id.into(),
                fingerprint: [n; 32],
                result: vec![n],
            }),
        }
    }

    #[tokio::test]
    async fn crash_around_commit_and_ack() -> Result<()> {
        use std::{env, process};

        if let Some(path) = env::var_os("REDB_CRASH_DB") {
            if env::var_os("REDB_CRASH_AFTER_ACK").is_some() {
                let store = RedbStore::open(Path::new(&path))?;
                assert!(matches!(
                    store.commit(change("a", 1)).await?,
                    Commit::Applied
                ));
                process::exit(73);
            }
            let db = Database::create(Path::new(&path)).map_err(err)?;
            let (reply, _ack) = oneshot::channel();
            let batch = [(change("a", 1), reply)];
            let results = write_batch(&db, &batch).map_err(err)?;
            assert!(matches!(results.as_slice(), [Ok(Commit::Applied)]));
            // The writer has committed but hasn't sent its reply yet.
            process::exit(72);
        }

        for exit in [71, 72, 73] {
            let path = env::temp_dir().join(format!("{}.redb", uuid::Uuid::new_v4()));
            let mut child = process::Command::new(env::current_exe().map_err(err)?);
            child
                .arg("--exact")
                .arg(thread::current().name().unwrap())
                .env("REDB_CRASH_DB", &path);
            if exit == 71 {
                child.env("REDB_CRASH_BEFORE_COMMIT", "1");
            } else if exit == 73 {
                child.env("REDB_CRASH_AFTER_ACK", "1");
            }
            let status = child.status().map_err(err)?;
            assert_eq!(status.code(), Some(exit));

            let store = RedbStore::open(&path)?;
            if exit == 71 {
                assert!(store.index()?.is_empty());
                assert!(store.read("s", 1, 0, u64::MAX)?.is_empty());
                assert!(store.blobs(&[[1; 32]]).is_err());
                assert_eq!(store.receipt("s", "a")?, None);
                assert!(matches!(
                    store.commit(change("a", 1)).await?,
                    Commit::Applied
                ));
            }
            assert!(matches!(
                store.commit(change("a", 1)).await?,
                Commit::Replay
            ));
            {
                let txn = store.db.begin_read().map_err(err)?;
                let sessions = txn.open_table(SESSIONS).map_err(err)?;
                let session = sessions.get("s").map_err(err)?.unwrap();
                assert_eq!(session.value(), (1, &[1][..]));
            }
            assert_eq!(store.read("s", 1, 0, u64::MAX)?, [(2, vec![1])]);
            assert_eq!(store.blobs(&[[1; 32]])?, [vec![1]]);
            assert_eq!(store.receipt("s", "a")?, Some(([1; 32], vec![1])));
            drop(store);
            std::fs::remove_file(path).map_err(err)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn conflict_and_replay_are_atomic_across_reopen() -> Result<()> {
        let path = std::env::temp_dir().join(format!("{}.redb", uuid::Uuid::new_v4()));
        let store = RedbStore::open(&path)?;
        assert!(matches!(
            store.commit(change("a", 1)).await?,
            Commit::Applied
        ));
        assert!(store.commit(change("b", 2)).await.is_err());
        drop(store);

        let store = RedbStore::open(&path)?;
        let mut conflict = change("a", 2);
        conflict.version = 1;
        assert!(store.commit(conflict).await.is_err());
        let mut retry = change("a", 2);
        retry.op.as_mut().unwrap().fingerprint = [1; 32];
        assert!(matches!(store.commit(retry).await?, Commit::Replay));
        assert_eq!(store.receipt("s", "a")?, Some(([1; 32], vec![1])));
        assert_eq!(store.index()?, [vec![1]]);
        assert_eq!(store.read("s", 1, 2, 2)?, [(2, vec![1])]);
        assert_eq!(store.blobs(&[[1; 32]])?, [vec![1]]);
        assert!(store.blobs(&[[2; 32]]).is_err());
        assert_eq!(store.receipt("s", "b")?, None);
        drop(store);
        std::fs::remove_file(path).map_err(err)
    }
}
