//! Hold a real redb write, then fail it before any bytes reach the file.
use super::*;
use crate::redb_store::RedbStore;
use redb::{Database, StorageBackend, backends::FileBackend};
use std::{io, sync::Mutex, time::Duration};
use tokio::sync::oneshot;

type Gate = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[derive(Debug)]
struct Disk {
    file: FileBackend,
    gate: Arc<Mutex<Option<Gate>>>,
}

impl StorageBackend for Disk {
    fn len(&self) -> io::Result<u64> {
        self.file.len()
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }
    fn read(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.file.read(offset, len)
    }
    fn sync_data(&self, eventual: bool) -> io::Result<()> {
        self.file.sync_data(eventual)
    }
    fn write(&self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        if let Some((started, release)) = self.gate.lock().unwrap().take() {
            let _ = started.send(());
            let _ = release.blocking_recv();
            return Err(io::Error::other("simulated disk failure"));
        }
        self.file.write(offset, bytes)
    }
}

#[tokio::test]
async fn stalled_write_isolates_readers_and_failed_append_can_retry() {
    let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    fs::create_dir_all(&dir).unwrap();
    let file = fs::File::options()
        .create_new(true)
        .read(true)
        .write(true)
        .open(dir.join("sessions.redb"))
        .unwrap();
    let gate = Arc::default();
    let db = Database::builder()
        .create_with_backend(Disk {
            file: FileBackend::new(file).unwrap(),
            gate: Arc::clone(&gate),
        })
        .unwrap();
    let store = Store {
        db: Some(Arc::new(RedbStore::from_db(db).unwrap())),
        ..Store::new()
    };
    let initial = [Message::text("first", Role::User, "hello")];
    for key in ["a", "b"] {
        store.prepare(key, 200_000, &initial, 2, None).await;
    }
    let (started, blocked) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    *gate.lock().unwrap() = Some((started, wait));
    let delta = [Message::text("second", Role::Assistant, "reply")];
    let writer = store.clone();
    let messages = delta.clone();
    let write = tokio::spawn(async move { writer.append("a", 1, "first", "op", &messages).await });
    blocked.await.unwrap();
    let read = tokio::time::timeout(Duration::from_secs(1), store.lock_session("b")).await;
    drop(release);
    assert_eq!(
        read.unwrap().unwrap().as_ref().unwrap().last_messages,
        initial
    );
    assert!(write.await.unwrap().is_err());
    assert_eq!(store.index.read().await["a"].version, 1);
    drop(store);

    let store = Store::with_dir(dir.clone()).await;
    assert_eq!(
        store
            .lock_session("a")
            .await
            .unwrap()
            .as_ref()
            .unwrap()
            .last_messages,
        initial
    );
    let (version, view) = store.append("a", 1, "first", "op", &delta).await.unwrap();
    assert_eq!(version, 2);
    assert_eq!(view.unwrap().messages.len(), 2);
    drop(store);
    fs::remove_dir_all(dir).unwrap();
}
