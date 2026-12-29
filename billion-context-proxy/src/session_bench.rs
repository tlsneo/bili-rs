//! Run explicitly: cargo test --release -p billion-context-proxy session_bench -- --ignored --nocapture --test-threads=1
use crate::{session_store::Store, usage::Usage};
use billion_context::{Message, Role};
use serde_json::json;
use sqlx::{Connection, SqliteConnection};
use std::time::{Duration, Instant};

fn usage() -> Usage {
    Usage {
        input: 10,
        cached: 3,
        output: 1,
        context: 10,
    }
}

#[tokio::test]
#[ignore = "isolation probe"]
async fn independent_session_read() {
    let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = Store::with_dir(dir.clone()).await;
    for key in ["a", "b"] {
        store
            .prepare(
                key,
                200_000,
                &[Message::text(key, Role::User, "hello")],
                5,
                None,
            )
            .await;
    }
    let mut conn = SqliteConnection::connect(dir.join("sessions.db").to_str().unwrap())
        .await
        .unwrap();
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut conn)
        .await
        .unwrap();
    let mut write = std::pin::pin!(store.record_usage("a", None, usage()));
    let start = Instant::now();
    let read = tokio::select! {
        biased;
        _ = &mut write => panic!("write didn't wait for transaction"),
        result = tokio::time::timeout(Duration::from_secs(1), store.context_limit_of("b")) => result,
    };
    eprintln!("B while A is waiting: {read:?} in {:?}", start.elapsed());
    sqlx::query("ROLLBACK").execute(&mut conn).await.unwrap();
    write.await;
    conn.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(read.unwrap(), Some(200_000));
}

async fn folded(store: &Store, key: &str, n: u32) -> Vec<Message> {
    let mut messages = vec![Message::text("opening", Role::User, "Work on the plan")];
    for i in 0..n {
        messages.push(Message::text(
            format!("h{i}"),
            Role::Assistant,
            format!("{i:08}{}", "x".repeat(4088)),
        ));
    }
    for i in 0..6 {
        messages.push(Message::text(
            format!("tail{i}"),
            Role::Assistant,
            format!("{i}: {}", "q".repeat(4096)),
        ));
    }
    let estimate = (n + 6) * 1024 + 20;
    store
        .prepare(key, 4_000_000, &messages, estimate, None)
        .await;
    let args = json!({"ranges":[{"start":"m00002","end":format!("m{:05}",n+1),"summary":"Folded the historical test results; retain the recent plan and verify the remaining deployment constraints in the next turn."}]});
    let (text, outcome, _) = store.tool(key, 4_000_000, "compress", &args).await;
    assert_eq!(outcome, Some("applied"), "{text}");
    let projection = store
        .prepare(key, 4_000_000, &messages, estimate, None)
        .await;
    assert_eq!(projection.messages.len(), 8);
    messages
}

#[tokio::test]
#[ignore = "release benchmark"]
async fn fixed_window() {
    for n in [2, 2048] {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        let mut messages = folded(&store, "a", n).await;
        let mut conn = SqliteConnection::connect(dir.join("sessions.db").to_str().unwrap())
            .await
            .unwrap();
        sqlx::query("CREATE TABLE written(bytes INTEGER); CREATE TRIGGER audit AFTER UPDATE OF snapshot ON sessions BEGIN INSERT INTO written VALUES(length(NEW.snapshot)); END;").execute(&mut conn).await.unwrap();
        messages.push(Message::text("delta", Role::User, "continue"));
        let start = Instant::now();
        let warm = store
            .prepare("a", 4_000_000, &messages, n * 1024 + 6166, None)
            .await;
        let prepare = start.elapsed();
        assert_eq!(warm.messages.len(), 9);
        let start = Instant::now();
        store.record_usage("a", None, usage()).await;
        let elapsed = start.elapsed();
        let written: Vec<i64> = sqlx::query_scalar("SELECT bytes FROM written")
            .fetch_all(&mut conn)
            .await
            .unwrap();
        eprintln!(
            "{n} folded, prepare={prepare:?}, usage={elapsed:?}, snapshot bytes={written:?}"
        );
        conn.close().await.unwrap();
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
