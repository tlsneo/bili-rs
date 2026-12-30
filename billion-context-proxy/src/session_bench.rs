//! Run explicitly: cargo test --release -p billion-context-proxy session_bench -- --ignored --nocapture --test-threads=1
use crate::{session_store::Store, usage::Usage};
use billion_context::{Message, Role};
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Barrier, task::JoinSet};

const LIMIT: u32 = 100_000_000;
const WARMUP: usize = 4;
const SAMPLES: usize = 32;

async fn folded(store: &Store, key: &str, n: u32, bytes: usize) -> Vec<Message> {
    let mut messages = vec![Message::text("opening", Role::User, "Work on the plan")];
    let padding = "x".repeat(bytes - 8);
    for i in 0..n {
        messages.push(Message::text(
            format!("h{i}"),
            Role::Assistant,
            format!("{i:08}{padding}"),
        ));
    }
    // Keep the recent-token protection window entirely outside the fold.
    for i in 0..6 {
        messages.push(Message::text(
            format!("tail{i}"),
            Role::Assistant,
            format!("{i}: {}", "q".repeat(4096)),
        ));
    }
    let estimate = n * (bytes as u32 / 4) + 6164;
    let start = Instant::now();
    store.prepare(key, LIMIT, &messages, estimate, None).await;
    let created = start.elapsed();
    let args = json!({"ranges":[{
        "start":"m00002", "end":format!("m{:05}",n+1),
        "summary":"Folded the historical test results; retain the recent plan and verify the remaining deployment constraints in the next turn."
    }]});
    let start = Instant::now();
    let (text, outcome, _) = store.tool(key, LIMIT, "compress", &args).await;
    assert_eq!(outcome, Some("applied"), "{text}");
    if key == "cold" {
        eprintln!(
            "{n} x {bytes} B, prepare={created:?}, fold={:?}",
            start.elapsed()
        );
    }
    messages
}

fn check_window(messages: &[Message], added: usize) {
    assert_eq!(messages.len(), 8 + added);
    assert_eq!(messages[0].id.as_str(), "opening");
    assert!(messages[1].summary_of_block.is_some());
    for (i, message) in messages[2..8].iter().enumerate() {
        assert_eq!(message.id.as_str(), format!("tail{i}"));
    }
}

#[tokio::test]
#[ignore = "release benchmark"]
async fn fixed_window() {
    for n in [2, 2048] {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        let mut messages = folded(&store, "a", n, 4096).await;
        let projection = store
            .prepare("a", LIMIT, &messages, n * 1024 + 6164, None)
            .await;
        check_window(&projection.messages, 0);
        messages.push(Message::text("delta", Role::User, "continue"));
        let start = Instant::now();
        let warm = store
            .prepare("a", LIMIT, &messages, n * 1024 + 6166, None)
            .await;
        let prepare = start.elapsed();
        check_window(&warm.messages, 1);
        assert_eq!(warm.messages[8].id.as_str(), "delta");
        let usage = Usage {
            input: 10,
            cached: 3,
            output: 1,
            context: 10,
        };
        let start = Instant::now();
        store
            .record_usage("a", None, usage, Some("bill"))
            .await
            .unwrap();
        eprintln!(
            "{n} folded x 4096 B, full resend={prepare:?}, usage={:?}",
            start.elapsed()
        );
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
#[ignore = "release benchmark"]
async fn cold_restart() {
    let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = Store::with_dir(dir.clone()).await;
    let history = folded(&store, "cold", 100_000, 128).await;
    drop(store);
    let start = Instant::now();
    let store = Store::with_dir(dir.clone()).await;
    let startup = start.elapsed();
    let delta = [Message::text("new", Role::User, "continue")];
    let start = Instant::now();
    let (_, view) = store.append("cold", 2, "tail5", "a", &delta).await.unwrap();
    let cold = start.elapsed();
    check_window(&view.unwrap().messages, 1);
    let cache = store.storage_json().await["estimatedCacheBytes"]
        .as_u64()
        .unwrap();
    let start = Instant::now();
    let (_, outcome, _) = store
        .tool("cold", LIMIT, "decompress", &json!({"blockId":"b1"}))
        .await;
    let restore = start.elapsed();
    assert_eq!(outcome, Some("success"));
    let (_, view) = store
        .append(
            "cold",
            4,
            "new",
            "b",
            &[Message::text("last", Role::User, "done")],
        )
        .await
        .unwrap();
    assert_eq!(view.unwrap().messages.len(), history.len() + 2);
    eprintln!(
        "open={startup:?}, cold append={cold:?}, estimated cache={cache} B, restore={restore:?}"
    );
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

fn p95(samples: &[(Instant, Instant)]) -> Duration {
    let mut times: Vec<_> = samples.iter().map(|&(start, end)| end - start).collect();
    times.sort_unstable();
    times[(times.len() * 95).div_ceil(100) - 1]
}

// Unlike append(), the Pi path also commits the replayable view of the entire window.
#[cfg(unix)]
#[tokio::test]
#[ignore = "release benchmark"]
async fn pi_import() {
    use redb::{ReadableTableMetadata, TableHandle};
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::MetadataExt;

    const CODE: &[u8] = include_bytes!("d1b_runner.rs");
    for (sessions, count, size) in [(24, 200, 8192), (1, 10_000, 128)] {
        let mut requests = Vec::new();
        for s in 0..sessions {
            let mut messages = Vec::new();
            for i in 0..count {
                let n = s * count + i;
                let hash = Sha256::digest((n as u64).to_le_bytes());
                let id = format!("{i}:0:{}", hex::encode(&hash[..12]));
                messages.push(if i % 2 == 0 {
                    Message::text(id, Role::User, format!("Review source excerpt {n}"))
                } else {
                    let start = n * 4093 % (CODE.len() - size);
                    let code = String::from_utf8_lossy(&CODE[start..start + size]);
                    Message::text(id, Role::Assistant, format!("Excerpt {n}: {code}"))
                });
            }
            requests.push(
                serde_json::to_vec(&json!({
                    "conversationId": format!("19bcdef0-53a0-4999-87a3-{s:012}"),
                    "operationId": "first", "contextLimit": 1_000_000,
                    "model": "local", "messages": messages,
                }))
                .unwrap(),
            );
        }
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut expected = Vec::new();
        for (label, store) in [
            ("no DB", Store::new()),
            ("durable", Store::with_dir(dir.clone()).await),
        ] {
            let mut samples = Vec::new();
            let mut views = Vec::new();
            for request in &requests {
                let start = Instant::now();
                let turn = serde_json::from_slice(request).unwrap();
                views.push(store.pi_turn(turn).await.unwrap().unwrap());
                samples.push((start, Instant::now()));
            }
            let total = samples.last().unwrap().1 - samples[0].0;
            let rate = (sessions * count) as f64 / total.as_secs_f64();
            eprintln!("Pi {sessions} x {count}, {label}: total={total:?}, {rate:.0} messages/s");
            if sessions > 1 {
                eprintln!("per session P95={:?}", p95(&samples));
            }
            if expected.is_empty() {
                expected = views;
            } else {
                assert!(views == expected, "persistence changed a Pi reply");
            }
        }
        let path = dir.join("sessions.redb");
        let allocated = path.metadata().unwrap().blocks() * 512;
        {
            let db = redb::Database::open(&path).unwrap();
            let tx = db.begin_read().unwrap();
            let handle = tx
                .list_tables()
                .unwrap()
                .find(|t| t.name() == "records")
                .unwrap();
            let table = tx.open_untyped_table(handle).unwrap();
            let stats = table.stats().unwrap();
            eprintln!(
                "allocated={allocated} B, records={}, leaves={}, fragmentation={} B",
                table.len().unwrap(),
                stats.leaf_pages(),
                stats.fragmented_bytes()
            );
            // Records can contain many rows. Compare leaves to logical messages,
            // not to physical records, so one record per message still fails.
            assert!(
                stats.leaf_pages() * 2 < (sessions * count) as u64,
                "Pi records are not sharing pages"
            );
        }
        let store = Store::with_dir(dir.clone()).await;
        for (request, view) in requests.iter().zip(expected) {
            let turn = serde_json::from_slice(request).unwrap();
            assert!(
                store.pi_turn(turn).await.unwrap().unwrap() == view,
                "replay changed a Pi reply"
            );
        }
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release benchmark"]
async fn durable_append() {
    for (n, sessions) in [(200, 1), (50_000, 1), (100_000, 1), (100_000, 64)] {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        let barrier = Arc::new(Barrier::new(sessions));
        let mut tasks = JoinSet::new();
        for index in 0..sessions {
            let key = format!("session-{index}");
            let history = if index == 0 { n } else { 200 };
            let raw = folded(&store, &key, history, 128).await;
            let mut previous = raw.last().unwrap().id.as_str().to_owned();
            drop(raw);
            let store = store.clone();
            let barrier = barrier.clone();
            tasks.spawn(async move {
                let mut version = 2; // Initial history and fold.
                let mut samples = Vec::with_capacity(SAMPLES);
                for i in 0..WARMUP + SAMPLES {
                    let id = format!("delta-{i:02}");
                    let op = format!("append-{i:02}");
                    let delta = [Message::text(&id, Role::User, format!("continue {i:02}"))];
                    if i == WARMUP {
                        barrier.wait().await;
                    }
                    let start = Instant::now();
                    let (ack, projection) = store
                        .append(&key, version, &previous, &op, &delta)
                        .await
                        .unwrap();
                    version = ack;
                    let projection = projection.unwrap();
                    let end = Instant::now();
                    if i >= WARMUP {
                        samples.push((start, end));
                    }
                    if sessions > 1 {
                        assert_eq!(store.context_limit_of(&key).await, Some(LIMIT));
                    }
                    check_window(&projection.messages, i + 1);
                    assert_eq!(projection.messages.last().unwrap().id, delta[0].id);
                    previous = id;
                }
                (index, samples)
            });
        }
        let mut primary = Vec::new();
        let mut small = Vec::new();
        while let Some(result) = tasks.join_next().await {
            let (index, samples) = result.unwrap();
            if index == 0 {
                primary = samples;
            } else {
                small.extend(samples);
            }
        }
        let all = primary.iter().chain(&small);
        let start = all.clone().map(|s| s.0).min().unwrap();
        let end = all.map(|s| s.1).max().unwrap();
        let rate = (sessions * SAMPLES) as f64 / (end - start).as_secs_f64();
        let main_p95 = p95(&primary);
        eprintln!(
            "{sessions} sessions, {WARMUP} warmup + {SAMPLES} samples each, {n} folded x 128 B P95={main_p95:?}, total={rate:.1} appends/s"
        );
        let storage = store.storage_json().await;
        eprintln!(
            "cache={} B, redb={} B",
            storage["estimatedCacheBytes"], storage["bytes"]
        );
        if sessions > 1 {
            let last_large = primary.last().unwrap().1;
            let progress = small.iter().filter(|s| s.1 <= last_large).count();
            let small_p95 = p95(&small);
            eprintln!(
                "63 small (200 folded) P95={small_p95:?}, committed by last large append={progress}/{}",
                small.len()
            );
        }
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
