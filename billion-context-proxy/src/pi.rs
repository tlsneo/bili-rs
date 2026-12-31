//! Local Pi transport. The extension, not the proxy, owns provider traffic.
use super::*;
use axum::Json;
use serde::Deserialize;
use session_store::Store;

pub fn router() -> io::Result<Router> {
    use std::os::unix::fs::DirBuilderExt;

    let dir = sessions_dir().join("pi");
    // The database and tool archives contain private conversation text.
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)?;
    let sessions = Store::open(&dir, prune::PrunePolicy::from_env())
        .map_err(io::Error::other)?
        .with_compress_settings(&startup_compress_settings());
    Ok(Router::new()
        .route("/__bili/plugin/manifest", get(manifest))
        .route("/__bili/plugin/turn", post(turn))
        .route("/__bili/plugin/preflight", post(preflight))
        .route("/__bili/plugin/tool", post(plugin_tool_handler))
        .route("/__bili/plugin/status", get(plugin_status_handler))
        .route("/__bili/plugin/usage", post(usage))
        .with_state(sessions))
}

async fn turn(
    State(store): State<Store>,
    Json(turn): Json<session_store::pi_turn::Turn>,
) -> Response {
    if turn.conversation_id.trim().is_empty()
        || turn.operation_id.is_empty()
        || turn.context_limit == 0
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"missing session, operation or context limit"})),
        )
            .into_response();
    }
    match store.pi_turn(turn).await {
        Ok(Some(bytes)) => ([(header::CONTENT_TYPE, "application/json")], bytes).into_response(),
        Ok(None) => Json(json!({"resync":true})).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error":error})),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Preview {
    conversation_id: String,
    version: u64,
}

async fn preflight(State(store): State<Store>, Json(request): Json<Preview>) -> Response {
    match store
        .pi_preflight(&request.conversation_id, request.version)
        .await
    {
        Ok(plan) => Json(plan).into_response(),
        Err(error) => (StatusCode::CONFLICT, Json(json!({"error": error}))).into_response(),
    }
}

async fn manifest(
    State(store): State<Store>,
    Query(query): Query<HashMap<String, String>>,
) -> Json<Value> {
    let mut tools = advertised_tools(true);
    // A fresh window must be a Pi tree operation, not a reset behind Pi's back.
    tools.retain(|tool| tool["name"] != "reset_window");
    for tool in &mut tools {
        match tool["name"].as_str().unwrap() {
            "decompress" => {
                tool["description"] = json!(
                    "Unfold a block in the next model context. For a bounded read without unfolding, use retrieve_raw instead."
                );
                tool["input_schema"]["properties"] =
                    json!({"blockId": {"type":"string", "description":"Block ID, e.g. b5"}});
            }
            "search_context" => {
                tool["description"] = json!("Search active compressed summaries by keyword.")
            }
            "acp_status" | "acp_cache" => {
                tool["description"] = if tool["name"] == "acp_cache" {
                    json!("Show cumulative input, cache reads and output for this Pi session.")
                } else {
                    json!("Show context usage, active folds and recommended compression ranges.")
                };
                tool["input_schema"]["properties"] = json!({});
            }
            "compress" => tool["input_schema"]["required"] = json!(["content"]),
            _ => {}
        }
    }
    let mut reply = json!({"tools": {"anthropic": tools}});
    if let Some(key) = query.get("conversationId") {
        reply["footer"] = json!(store.pi_footer(key).await.unwrap_or_default());
    }
    Json(reply)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Report {
    conversation_id: String,
    request_id: String,
    model: String,
    usage: usage::Usage,
}

async fn usage(State(store): State<Store>, Json(report): Json<Report>) -> Response {
    match store
        .record_usage(
            &report.conversation_id,
            Some(&report.model),
            report.usage,
            Some(&report.request_id),
        )
        .await
    {
        Ok(()) => Json(json!({"ok": true})).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error":error})),
        )
            .into_response(),
    }
}
