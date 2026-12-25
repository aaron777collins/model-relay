use std::collections::HashMap;
use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::Value;
use futures::{SinkExt, StreamExt};
use relay::app::{build_router, AppState, Config};
use relay::owners::Registry;
use relay::protocol::{BENCHMARK_TOKENS, CHUNK_SIZE, PROTOCOL, ServerFrame, WorkerFrame};
use relay::scheduling::RelayCore;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::{connect_async, tungstenite::Message};

fn temp_path(tag: &str) -> std::path::PathBuf {
    let mut path = std::env::temp_dir();
    path.push(format!("model-relay-e2e-{tag}-{}.json", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

fn temp_releases_dir(tag: &str) -> std::path::PathBuf {
    let mut dir = std::env::temp_dir();
    dir.push(format!("model-relay-e2e-releases-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Write a release file and backdate it past the release store's settle
/// window, the way a finished copy looks to the relay.
fn publish_release(dir: &std::path::Path, name: &str, bytes: &[u8]) {
    let path = dir.join(name);
    std::fs::write(&path, bytes).unwrap();
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
    std::fs::File::options().write(true).open(&path).unwrap().set_modified(old).unwrap();
}

struct Server {
    port: u16,
    path: std::path::PathBuf,
    releases: std::path::PathBuf,
    ledger: Arc<relay::ledger::LedgerStore>,
    exchange: Arc<relay::exchange::ExchangeStore>,
    core: Arc<RelayCore>,
    comms: Arc<relay::comms::CommsStore>,
}

/// Log in to the dashboard and return the session cookie value.
async fn dashboard_cookie(port: u16) -> String {
    let client = reqwest::Client::new();
    let response = client
        .post(format!("http://127.0.0.1:{port}/api/login"))
        .json(&serde_json::json!({"password": "dashboard-password-123"}))
        .send().await.unwrap();
    response.headers().get("set-cookie").and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .unwrap_or("").to_string()
}

/// Machine credential for an owner: log in (email + password), create an
/// API key, return the key string. Owner passwords are no longer accepted
/// as bearer tokens (Doug, Dec 16: "the login token thing is a disaster"),
/// so every test that talks to /v1 or /worker uses a real relay-... key.
async fn owner_api_key(port: u16, name: &str, password: &str) -> String {
    let client = reqwest::Client::new();
    let cookie = owner_cookie(port, name, password).await;
    let response = client
        .post(format!("http://127.0.0.1:{port}/api/keys"))
        .header("Cookie", &cookie)
        .json(&serde_json::json!({"label": format!("{name}-test-key"), "owner": name}))
        .send().await.unwrap();
    assert_eq!(response.status(), 200, "owner must be able to create an API key");
    let key: serde_json::Value = response.json().await.unwrap();
    key["secret"].as_str().unwrap_or("").to_string()
}

async fn start_server(tag: &str, owners: &[(&str, &str)]) -> Server {
    start_server_with_admins(tag, owners, &[]).await
}

/// Same as `start_server`, but with RELAY_ADMIN_OWNERS set (admin-owner
/// sessions: role "admin", full control, see owner_scoped_worker_pause).
async fn start_server_with_admins(tag: &str, owners: &[(&str, &str)],
                                  admin_owners: &[&str]) -> Server {
    let path = temp_path(tag);
    let registry = Arc::new(Registry::open(&path).unwrap());
    for (name, password) in owners {
        // Test accounts are created THROUGH the signup flow (email + password,
        // then verified) so the e2e tests exercise the same path real users
        // take. The owner name stays the email local part.
        let (owner, token, _code) = registry.signup(&format!("{name}@example.com"), password).unwrap();
        assert_eq!(owner.name, *name);
        registry.verify_email(&token).unwrap();
    }
    let keys = Arc::new(relay::keys::KeyRegistry::open(temp_path(&format!("{tag}-keys"))).unwrap());
    let usage = Arc::new(relay::usage::UsageStore::open(temp_path(&format!("{tag}-usage"))).unwrap());
    let ledger = Arc::new(relay::ledger::LedgerStore::open(temp_path(&format!("{tag}-ledger"))).unwrap());
    let exchange = Arc::new(relay::exchange::ExchangeStore::open(temp_path(&format!("{tag}-exchange"))).unwrap());
    let availability = Arc::new(relay::availability::AvailabilityStore::open(temp_path(&format!("{tag}-availability"))).unwrap());
    let abuse = Arc::new(relay::abuse::AbuseMonitor::open(temp_path(&format!("{tag}-abuse"))).unwrap());
    let server_ledger = ledger.clone();
    let server_exchange = exchange.clone();
    let releases_dir = temp_releases_dir(tag);
    let releases = Arc::new(relay::releases::ReleaseStore::open(&releases_dir).unwrap());
    // Comms capture is always on in tests (bounded ring, temp file) so the
    // failover/comms assertions can read it; the drain task mirrors relayd.
    let comms = Arc::new(relay::comms::CommsStore::new(
        500, 8192, Some(temp_path(&format!("{tag}-comms")))));
    let (comms_tx, mut comms_rx) = mpsc::unbounded_channel::<relay::comms::CommsEntry>();
    let comms_drain = comms.clone();
    tokio::spawn(async move {
        while let Some(entry) = comms_rx.recv().await {
            comms_drain.record(entry);
        }
    });
    let core = RelayCore::new(usage.clone(), ledger.clone(), exchange, availability, abuse,
                              Arc::new(relay::worker_state::WorkerStateStore::in_memory()), comms_tx, 2);
    let state = AppState::new(
        core.clone(),
        registry,
        keys,
        usage,
        ledger,
        releases,
        comms.clone(),
        Config { dashboard_password: "dashboard-password-123".to_string(), api_token: None,
            admin_owners: admin_owners.iter().map(|s| s.to_string()).collect(),
            public_url: "http://127.0.0.1".to_string() },
        None,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, build_router(state)).await.unwrap();
    });
    Server { port, path, releases: releases_dir, ledger: server_ledger,
             exchange: server_exchange, core, comms }
}

/// `ready` fires on registration, but the relay then sends each new worker a
/// benchmark and vision probes that briefly occupy its slots. Wait for those
/// probes, so routing assertions do not race them. A stalling worker never
/// answers its benchmark, so "a free slot" is the condition, not "idle".
async fn wait_for_free_workers(server: &Server, expected: usize) {
    for _ in 0..200 {
        let status = server.core.status();
        let workers = status["workers"].as_array().unwrap();
        let settled = workers.len() == expected && workers.iter().all(|w| {
            w["busy"].as_u64() < w["slots"].as_u64()
                && w["vision"].as_array().unwrap().iter().all(|v| v["vision"].is_boolean())
        });
        if settled { return; }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("workers never became free: {}", server.core.status()["workers"]);
}

/// Wait until exactly `expected` requests are parked waiting for a slot.
async fn wait_for_waiting(server: &Server, expected: u64) {
    for _ in 0..200 {
        if server.core.status()["waiting"].as_u64() == Some(expected) { return; }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!("never saw {expected} waiting requests: {}", server.core.status()["waiting"]);
}

#[allow(clippy::too_many_arguments)]
async fn fake_worker(url: String, bearer: String, owner: String, name: String,
                     models: Vec<String>, contexts: HashMap<String, u64>, content: String,
                     ready: mpsc::Sender<()>) {
    fake_worker_vision(url, bearer, owner, name, models, contexts, HashMap::new(), content, ready)
        .await
}

#[allow(clippy::too_many_arguments)]
async fn fake_worker_vision(url: String, bearer: String, owner: String, name: String,
                     models: Vec<String>, contexts: HashMap<String, u64>,
                     vision: HashMap<String, bool>, content: String,
                     ready: mpsc::Sender<()>) {
    let mut request = url.into_client_request().unwrap();
    request.headers_mut().insert("Authorization",
        HeaderValue::from_str(&format!("Bearer {bearer}")).unwrap());
    let Ok((mut ws, _response)) = connect_async(request).await else { return };

    let register = WorkerFrame::Register { protocol: PROTOCOL, owner, name, slots: 2, models,
                                           contexts, vision: vision.clone(),
                                           version: Some("0.7.0-test".to_string()) };
    if ws.send(Message::text(serde_json::to_string(&register).unwrap())).await.is_err() {
        return;
    }
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                if let Ok(ServerFrame::Registered { .. }) = serde_json::from_str::<ServerFrame>(&text) {
                    break;
                }
            }
            Some(Ok(Message::Close(_))) | None => return,
            _ => {}
        }
    }
    let _ = ready.send(()).await;

    loop {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                let Ok(ServerFrame::Job { id, body }) = serde_json::from_str::<ServerFrame>(&text) else {
                    continue;
                };
                // Vision probe detection: image_url content part => answer with
                // an error (text-only backend) or a normal completion (vision).
                let is_probe = body.get("messages").and_then(Value::as_array).is_some_and(|msgs| {
                    msgs.iter().any(|m| match m.get("content") {
                        Some(Value::Array(parts)) => parts.iter().any(|p| {
                            p.get("type").and_then(Value::as_str) == Some("image_url")
                        }),
                        _ => false,
                    })
                });
                // Probes carry max_tokens: 8; real image requests do not.
                let is_probe = is_probe && body.get("max_tokens").and_then(Value::as_u64) == Some(8);
                if is_probe {
                    let capable = vision.get(body.get("model").and_then(Value::as_str).unwrap_or(""))
                        .copied().unwrap_or(false);
                    let (status, payload) = if capable {
                        (200, serde_json::json!({
                            "id": format!("chatcmpl-{id}"), "model": body.get("model"),
                            "choices": [{ "index": 0, "message": { "role": "assistant", "content": "ok" },
                                          "finish_reason": "stop" }],
                            "usage": { "prompt_tokens": 10, "completion_tokens": 1, "total_tokens": 11 },
                        }))
                    } else {
                        (400, serde_json::json!({
                            "error": { "message": "model does not support image inputs", "type": "invalid_request_error" }
                        }))
                    };
                    let frames = [
                        WorkerFrame::Headers { id: id.clone(), status,
                            content_type: "application/json".to_string() },
                        WorkerFrame::Chunk { id: id.clone(),
                            data: STANDARD.encode(serde_json::to_string(&payload).unwrap().as_bytes()) },
                        WorkerFrame::End { id: id.clone() },
                    ];
                    for frame in frames {
                        if ws.send(Message::text(serde_json::to_string(&frame).unwrap())).await.is_err() {
                            return;
                        }
                    }
                    continue;
                }
                // Echo the last user message so tests can trace which worker
                // served a request (prefix routing assertions).
                let last_user = body.get("messages").and_then(Value::as_array)
                    .and_then(|msgs| msgs.iter().rev()
                        .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))
                        .and_then(|m| m.get("content").and_then(Value::as_str)))
                    .unwrap_or("");
                let reply = if content.starts_with("echo:") {
                    format!("{} {}", content.trim_start_matches("echo:"), last_user)
                } else if let Some(rest) = content.strip_prefix("cache:") {
                    // "cache:N" => report N cached prefill tokens per job so
                    // tests can exercise the dashboard's cache statistics.
                    rest.to_string()
                } else if let Some(rest) = content.strip_prefix("ttft:") {
                    // "ttft:N" => report N seconds of time-to-first-token per
                    // job so tests can exercise the prefill-speed measurement.
                    rest.to_string()
                } else {
                    content.clone()
                };
                let cached_report: Option<u64> = content.strip_prefix("cache:")
                    .and_then(|rest| rest.parse().ok());
                // "slow:MS" => hold the job MS milliseconds before answering
                // and report that real elapsed time as the backend job
                // seconds (ttft = a third of it). Exercises the relay-side
                // lifecycle reconciliation with a realistic A >= B split.
                let slow_ms: Option<u64> = content.strip_prefix("slow:")
                    .and_then(|rest| rest.parse().ok());
                if let Some(ms) = slow_ms {
                    tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                }
                let seconds_report = match slow_ms {
                    Some(ms) => ms as f64 / 1000.0,
                    None => 1.0,
                };
                let ttft_report: Option<f64> = content.strip_prefix("ttft:")
                    .and_then(|rest| rest.parse().ok())
                    .or_else(|| slow_ms.map(|ms| ms as f64 / 3000.0));
                let completion = serde_json::json!({
                    "id": format!("chatcmpl-{id}"),
                    "model": body.get("model").cloned().unwrap_or(serde_json::Value::Null),
                    "choices": [{ "index": 0, "message": { "role": "assistant", "content": reply },
                                  "finish_reason": "stop" }],
                    "usage": { "prompt_tokens": 5, "completion_tokens": 10, "total_tokens": 15 },
                });
                let payload = serde_json::to_string(&completion).unwrap();
                let frames = [
                    WorkerFrame::Headers { id: id.clone(), status: 200,
                        content_type: "application/json".to_string() },
                    WorkerFrame::Chunk { id: id.clone(), data: STANDARD.encode(payload.as_bytes()) },
                    WorkerFrame::Stats { id: id.clone(), tokens: 10, seconds: seconds_report,
                                         prompt_tokens: Some(5), cached_tokens: cached_report,
                                         ttft_secs: ttft_report },
                    WorkerFrame::End { id: id.clone() },
                ];
                for frame in frames {
                    if ws.send(Message::text(serde_json::to_string(&frame).unwrap())).await.is_err() {
                        return;
                    }
                }
            }
            Some(Ok(Message::Ping(payload))) => {
                if ws.send(Message::Pong(payload)).await.is_err() {
                    return;
                }
            }
            Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
            Some(Ok(_)) => {}
        }
    }
}

#[tokio::test]
async fn routes_chat_to_owner_worker() {
    let server = start_server("chat", &[("alice", "alice-password-123")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-123").await;
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        key.clone(), "alice".to_string(), "w1".to_string(),
        vec!["test-model".to_string()], HashMap::new(), "hello from w1".to_string(), ready_tx,
    ));
    ready_rx.recv().await.unwrap();

    let client = reqwest::Client::new();
    let response = client
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .json(&serde_json::json!({
            "model": "test-model",
            "messages": [{ "role": "user", "content": "hi" }],
            "stream": false,
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 200);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], "hello from w1");

    worker.abort();
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn body_limit_accepts_multi_megabyte_requests_and_rejects_over_16_mib() {
    let server = start_server("bodylimit", &[("alice", "alice-password-123")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-123").await;
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        key.clone(), "alice".to_string(), "w1".to_string(),
        vec!["test-model".to_string()], HashMap::new(), "ok".to_string(), ready_tx,
    ));
    ready_rx.recv().await.unwrap();
    let client = reqwest::Client::new();

    // 3 MiB prompt — over the old 2 MiB cap, under the new 16 MiB limit.
    let big = "x".repeat(3 * 1024 * 1024);
    let response = client
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .json(&serde_json::json!({
            "model": "test-model",
            "messages": [{ "role": "user", "content": big }],
            "stream": false,
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 200, "3 MiB body must be accepted");

    // Anything over 16 MiB is still refused up front with 413.
    let huge = "x".repeat(16 * 1024 * 1024 + 4096);
    let response = client
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .json(&serde_json::json!({
            "model": "test-model",
            "messages": [{ "role": "user", "content": huge }],
            "stream": false,
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 413);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], "payload_too_large");

    worker.abort();
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn vision_discovered_by_probe_then_routes_to_capable_worker() {
    let server = start_server("vision", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (t_tx, mut t_rx) = mpsc::channel::<()>(1);
    let (v_tx, mut v_rx) = mpsc::channel::<()>(1);
    // Both workers serve the same model. The text-only worker registers first;
    // neither declares vision up front — the relay must discover it by probing.
    let w_text = tokio::spawn(fake_worker_vision(
        format!("ws://127.0.0.1:{}/worker", server.port),
        key.clone(), "alice".to_string(), "text-w".to_string(),
        vec!["vis-model".to_string()], HashMap::new(), HashMap::new(),
        "text-only reply".to_string(), t_tx));
    let mut vision_map = HashMap::new();
    vision_map.insert("vis-model".to_string(), true);
    let w_vision = tokio::spawn(fake_worker_vision(
        format!("ws://127.0.0.1:{}/worker", server.port),
        key.clone(), "alice".to_string(), "vision-w".to_string(),
        vec!["vis-model".to_string()], HashMap::new(), vision_map,
        "vision reply".to_string(), v_tx));
    t_rx.recv().await.unwrap();
    v_rx.recv().await.unwrap();

    let client = reqwest::Client::new();
    let cookie = dashboard_cookie(server.port).await;
    let base = format!("http://127.0.0.1:{}", server.port);

    // Wait for background probes to finish: both workers should settle on a
    // definite vision answer for vis-model (true on vision-w, false on text-w).
    let mut settled = false;
    for _ in 0..50 {
        let status: serde_json::Value = client.get(format!("{base}/api/status"))
            .header("cookie", &cookie).send().await.unwrap().json().await.unwrap();
        let workers = status["workers"].as_array().unwrap();
        let answers: Vec<(String, Option<bool>)> = workers.iter().flat_map(|w| {
            w["vision"].as_array().unwrap().iter().map(|v| {
                (w["name"].as_str().unwrap_or("").to_string(),
                 v["vision"].as_bool())
            })
        }).collect();
        if answers.iter().filter(|(_, v)| v.is_some()).count() == 2 {
            let text_answer = answers.iter().find(|(n, _)| n == "text-w").unwrap().1;
            let vision_answer = answers.iter().find(|(n, _)| n == "vision-w").unwrap().1;
            assert_eq!(text_answer, Some(false), "text worker probed as text-only");
            assert_eq!(vision_answer, Some(true), "vision worker probed as vision");
            settled = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(settled, "probes never settled");

    // Image request: must land on the discovered vision worker only.
    let response = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(&key)
        .json(&serde_json::json!({
            "model": "vis-model",
            "messages": [{ "role": "user", "content": [
                { "type": "text", "text": "what is this?" },
                { "type": "image_url", "image_url": { "url": "data:image/png;base64,AAA" } },
            ] }],
            "stream": false,
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 200);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], "vision reply");

    // A vision request for a model no worker supports => 503 no_vision_worker.
    let (x_tx, mut x_rx) = mpsc::channel::<()>(1);
    let w_other = tokio::spawn(fake_worker_vision(
        format!("ws://127.0.0.1:{}/worker", server.port),
        key.clone(), "alice".to_string(), "other-w".to_string(),
        vec!["other-model".to_string()], HashMap::new(), HashMap::new(),
        "x".to_string(), x_tx));
    x_rx.recv().await.unwrap();
    // Let its probe settle as text-only first.
    for _ in 0..50 {
        let status: serde_json::Value = client.get(format!("{base}/api/status"))
            .header("cookie", &cookie).send().await.unwrap().json().await.unwrap();
        let found = status["workers"].as_array().unwrap().iter()
            .any(|w| w["name"].as_str() == Some("other-w")
                && w["vision"].as_array().unwrap().iter().any(|v| v["vision"].is_boolean()));
        if found { break; }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let response = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(&key)
        .json(&serde_json::json!({
            "model": "other-model",
            "messages": [{ "role": "user", "content": [
                { "type": "image_url", "image_url": { "url": "data:image/png;base64,AAA" } },
            ] }],
            "stream": false,
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 503);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], "no_vision_worker");

    w_text.abort();
    w_vision.abort();
    w_other.abort();
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn owner_requests_use_own_worker() {
    let server = start_server("priority",
        &[("alice", "alice-password-1"), ("bob", "bob-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    server.ledger.credit_owner_for_test("bob", 100_000.0);
    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let bob_key = owner_api_key(server.port, "bob", "bob-password-1").await;
    let (a_tx, mut a_rx) = mpsc::channel::<()>(1);
    let (b_tx, mut b_rx) = mpsc::channel::<()>(1);
    let w_alice = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        alice_key.clone(), "alice".to_string(), "alice-w".to_string(),
        vec!["shared-model".to_string()], HashMap::new(), "alice-machine".to_string(), a_tx));
    let w_bob = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        bob_key.clone(), "bob".to_string(), "bob-w".to_string(),
        vec!["shared-model".to_string()], HashMap::new(), "bob-machine".to_string(), b_tx));
    a_rx.recv().await.unwrap();
    b_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 2).await;

    let alice_body = chat_completion(server.port, &alice_key, "shared-model").await;
    assert_eq!(alice_body["choices"][0]["message"]["content"], "alice-machine");
    let bob_body = chat_completion(server.port, &bob_key, "shared-model").await;
    assert_eq!(bob_body["choices"][0]["message"]["content"], "bob-machine");

    w_alice.abort();
    w_bob.abort();
    let _ = std::fs::remove_file(&server.path);
}

async fn chat_completion(port: u16, bearer: &str, model: &str) -> serde_json::Value {
    reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .bearer_auth(bearer)
        .json(&serde_json::json!({
            "model": model,
            "messages": [{ "role": "user", "content": "hi" }],
            "stream": false,
        }))
        .send().await.unwrap()
        .json().await.unwrap()
}

#[tokio::test]
async fn prefix_routing_keeps_conversations_on_the_warm_worker() {
    let server = start_server("prefix", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (a_tx, mut a_rx) = mpsc::channel::<()>(1);
    let (b_tx, mut b_rx) = mpsc::channel::<()>(1);
    // Two workers, same model. "echo:" makes each reply with the last user
    // message so the test can see which worker served each turn.
    let w_a = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        key.clone(), "alice".to_string(), "worker-a".to_string(),
        vec!["prefix-model".to_string()], HashMap::new(), "echo:A".to_string(), a_tx));
    let w_b = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        key.clone(), "alice".to_string(), "worker-b".to_string(),
        vec!["prefix-model".to_string()], HashMap::new(), "echo:B".to_string(), b_tx));
    a_rx.recv().await.unwrap();
    b_rx.recv().await.unwrap();

    let client = reqwest::Client::new();
    let post = |messages: Vec<serde_json::Value>| {
        let client = client.clone();
        let port = server.port;
        let key = key.clone();
        async move {
            client.post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
                .bearer_auth(&key)
                .json(&serde_json::json!({"model": "prefix-model", "messages": messages, "stream": false}))
                .send().await.unwrap().json::<serde_json::Value>().await.unwrap()
        }
    };
    let content = |body: serde_json::Value| {
        body["choices"][0]["message"]["content"].as_str().unwrap_or("").to_string()
    };

    // Conversation 1 opens on worker A (first request; tie-break decides).
    let turn1 = post(vec![serde_json::json!({"role": "user", "content": "conv-one question"})]).await;
    let first = content(turn1);
    assert!(first.starts_with("A ") || first.starts_with("B "), "unexpected reply: {first}");
    let warm = if first.starts_with('A') { "A" } else { "B" };

    // Turn 2 appends the assistant reply + a follow-up: the warm worker's
    // record now matches 2+ messages, the cold one matches 0 => must stay warm.
    let reply_text = first.trim_start_matches(&format!("{warm} ")).to_string();
    let turn2 = post(vec![
        serde_json::json!({"role": "user", "content": "conv-one question"}),
        serde_json::json!({"role": "assistant", "content": reply_text}),
        serde_json::json!({"role": "user", "content": "conv-one follow-up"}),
    ]).await;
    assert_eq!(content(turn2), format!("{warm} conv-one follow-up"),
        "turn 2 must stay on the warm worker {warm}");

    // A different conversation (different opening) may land anywhere, but a
    // THIRD turn of it must also stay on whichever worker took it.
    let other1 = post(vec![serde_json::json!({"role": "user", "content": "conv-two question"})]).await;
    let other_first = content(other1);
    let other_warm = if other_first.starts_with('A') { "A" } else { "B" };
    let other_reply = other_first.trim_start_matches(&format!("{other_warm} ")).to_string();
    let other2 = post(vec![
        serde_json::json!({"role": "user", "content": "conv-two question"}),
        serde_json::json!({"role": "assistant", "content": other_reply}),
        serde_json::json!({"role": "user", "content": "conv-two follow-up"}),
    ]).await;
    assert_eq!(content(other2), format!("{other_warm} conv-two follow-up"),
        "second conversation must stay on its own worker {other_warm}");

    w_a.abort();
    w_b.abort();
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn tier_routes_enforce_context_floor() {
    let server = start_server("tiers", &[("alice", "alice-password-123")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-123").await;
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let mut contexts = HashMap::new();
    contexts.insert("big-model".to_string(), 262144u64);
    let worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        key.clone(), "alice".to_string(), "w1".to_string(),
        vec!["big-model".to_string()], contexts, "tiered reply".to_string(), ready_tx,
    ));
    ready_rx.recv().await.unwrap();

    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", server.port);
    let body = serde_json::json!({
        "model": "big-model",
        "messages": [{ "role": "user", "content": "hi" }],
        "stream": false,
    });

    for prefix in ["256k", "fast/256k", "256k/fast", "slow/256k"] {
        let response = client.post(format!("{base}/{prefix}/v1/chat/completions"))
            .bearer_auth(&key).json(&body).send().await.unwrap();
        assert_eq!(response.status(), 200, "prefix {prefix}");
    }

    let response = client.post(format!("{base}/1m/v1/chat/completions"))
        .bearer_auth(&key).json(&body).send().await.unwrap();
    assert_eq!(response.status(), 503);

    let response = client.post(format!("{base}/foo/v1/chat/completions"))
        .bearer_auth(&key).json(&body).send().await.unwrap();
    assert_eq!(response.status(), 404);
    let response = client.post(format!("{base}/a/b/c/v1/chat/completions"))
        .bearer_auth(&key).json(&body).send().await.unwrap();
    assert_eq!(response.status(), 404);

    let listed: serde_json::Value = client.get(format!("{base}/v1/models"))
        .bearer_auth(&key).send().await.unwrap().json().await.unwrap();
    assert_eq!(listed["data"][0]["id"], "big-model");
    assert_eq!(listed["data"][0]["min_context"], 262144);
    let tiered: serde_json::Value = client.get(format!("{base}/256k/v1/models"))
        .bearer_auth(&key).send().await.unwrap().json().await.unwrap();
    assert_eq!(tiered["data"].as_array().unwrap().len(), 1);
    let excluded: serde_json::Value = client.get(format!("{base}/1m/v1/models"))
        .bearer_auth(&key).send().await.unwrap().json().await.unwrap();
    assert_eq!(excluded["data"].as_array().unwrap().len(), 0);

    let response = client.get(format!("{base}/v1/models")).send().await.unwrap();
    assert_eq!(response.status(), 401);
    let response = client.get(format!("{base}/256k/v1/models")).send().await.unwrap();
    assert_eq!(response.status(), 401);

    worker.abort();
    let _ = std::fs::remove_file(&server.path);
}
#[tokio::test]
async fn docs_endpoints_serve_embedded_readme() {
    let server = start_server("docs", &[]).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", server.port);
    for (path, needle) in [
        ("/README.md", "model-relay"),
        ("/docs/HOW-TO-ADD-A-WORKER.md", "How to add a worker"),
        ("/docs/HOW-TO-SETUP-A-SERVER.md", "How to set up a server"),
        ("/docs/HOW-TOKENS-ARE-EARNED-AND-EXCHANGED.md", "How Tokens Are Earned and Exchanged"),
        ("/docs/AGENT-ONBOARDING.md", ""),
        ("/docs/STRATA-NODE-SETUP-GUIDE.md", ""),
        ("/docs/ADVANCED.md", "x-relay-preference"),
    ] {
        let response = client.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(response.status(), 200, "{path}");
        // text/plain, not text/markdown: Chrome and Safari download a
        // text/markdown page instead of showing it.
        assert_eq!(response.headers()[reqwest::header::CONTENT_TYPE], "text/plain; charset=utf-8", "{path}");
        let body = response.text().await.unwrap();
        assert!(body.contains(needle), "{path} missing {needle:?}");
    }
    let _ = std::fs::remove_file(&server.path);
}


const EXPLAINER_MP4: &[u8] = include_bytes!("../static/img/token-swap-explainer.mp4");

/// Safari and iOS only play a <video> whose server answers byte ranges, and
/// every browser needs them to seek before the whole file has arrived.
#[tokio::test]
async fn explainer_video_answers_byte_ranges() {
    let server = start_server("video-range", &[]).await;
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{}/static/img/token-swap-explainer.mp4?v=19h", server.port);
    let total = EXPLAINER_MP4.len();

    let whole = client.get(&url).send().await.unwrap();
    assert_eq!(whole.status(), 200);
    assert_eq!(whole.headers()["accept-ranges"], "bytes");
    assert_eq!(whole.headers()["content-type"], "video/mp4");
    assert_eq!(whole.bytes().await.unwrap().len(), total);

    for (range, start, end) in [
        ("bytes=0-99".to_string(), 0, 99),
        ("bytes=0-1".to_string(), 0, 1),
        (format!("bytes={}-", total - 10), total - 10, total - 1),
        ("bytes=-5".to_string(), total - 5, total - 1),
        // An end past the file is cut to the last byte.
        (format!("bytes=100-{}", total + 1000), 100, total - 1),
    ] {
        let part = client.get(&url).header("Range", &range).send().await.unwrap();
        assert_eq!(part.status(), 206, "{range}");
        assert_eq!(part.headers()["accept-ranges"], "bytes", "{range}");
        assert_eq!(part.headers()["content-range"],
                   format!("bytes {start}-{end}/{total}").as_str(), "{range}");
        assert_eq!(part.headers()["content-type"], "video/mp4", "{range}");
        assert_eq!(part.headers()["cache-control"], "public, max-age=86400", "{range}");
        assert_eq!(&part.bytes().await.unwrap()[..], &EXPLAINER_MP4[start..=end], "{range}");
    }

    // A range that starts past the end cannot be served.
    let past = client.get(&url).header("Range", format!("bytes={total}-")).send().await.unwrap();
    assert_eq!(past.status(), 416);
    assert_eq!(past.headers()["content-range"], format!("bytes */{total}").as_str());

    // An If-Range that names some other version of the file: whole file.
    let stale = client.get(&url).header("Range", "bytes=0-99")
        .header("If-Range", "\"some-etag\"").send().await.unwrap();
    assert_eq!(stale.status(), 200);
    assert_eq!(stale.bytes().await.unwrap().len(), total);

    // Anything the hub does not parse gets the whole file, as RFC 9110 allows.
    for range in ["bytes=0-1,5-9", "items=0-9", "bytes=9-2", "bytes=abc"] {
        let full = client.get(&url).header("Range", range).send().await.unwrap();
        assert_eq!(full.status(), 200, "{range}");
        assert_eq!(full.bytes().await.unwrap().len(), total, "{range}");
    }
    let _ = std::fs::remove_file(&server.path);
}

/// Images and the video carry a ?v= cache buster, so browsers may keep them
/// for a day. The page's CSS and JS change with every deploy and must be
/// checked each load.
#[tokio::test]
async fn static_assets_send_cache_control() {
    let server = start_server("asset-cache", &[]).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", server.port);
    for (path, expected) in [
        ("/static/img/token-swap-explainer.mp4", "public, max-age=86400"),
        ("/static/img/swap-your-tokens.webp", "public, max-age=86400"),
        ("/static/img/logo-light.png", "public, max-age=86400"),
        ("/static/img/logo-dark.png", "public, max-age=86400"),
        ("/favicon.ico", "public, max-age=86400"),
        ("/static/relay.js", "no-cache"),
        ("/static/relay.css", "no-cache"),
    ] {
        let response = client.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(response.status(), 200, "{path}");
        let cache = response.headers().get("cache-control")
            .unwrap_or_else(|| panic!("{path} has no Cache-Control"));
        assert_eq!(cache, expected, "{path}");
    }
    let _ = std::fs::remove_file(&server.path);
}

/// T9: every public page and asset answers 200 with its own content type
/// and the embedded file, byte for byte. Each URL that llms.txt hands to
/// agents is served too, and the chat window sends a signed-out visitor to
/// the sign-in page.
#[tokio::test]
async fn static_routes_serve_200_with_expected_content_types() {
    let server = start_server("static-routes", &[]).await;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none()).build().unwrap();
    let base = format!("http://127.0.0.1:{}", server.port);
    let html = "text/html; charset=utf-8";
    let routes: [(&str, &str, &[u8]); 13] = [
        ("/", html, include_bytes!("../static/index.html")),
        ("/download", html, include_bytes!("../static/downloads.html")),
        ("/download.html", html, include_bytes!("../static/downloads.html")),
        ("/reset-password", html, include_bytes!("../static/reset.html")),
        ("/static/relay.js", "text/javascript; charset=utf-8", include_bytes!("../static/relay.js")),
        ("/static/relay.css", "text/css; charset=utf-8", include_bytes!("../static/relay.css")),
        ("/static/img/swap-your-tokens.webp", "image/webp",
         include_bytes!("../static/img/swap-your-tokens.webp")),
        ("/static/img/token-swap-explainer.mp4", "video/mp4", EXPLAINER_MP4),
        ("/static/img/logo-light.png", "image/png", include_bytes!("../static/img/logo-light.png")),
        ("/static/img/logo-dark.png", "image/png", include_bytes!("../static/img/logo-dark.png")),
        ("/favicon.ico", "image/x-icon", include_bytes!("../static/favicon.ico")),
        ("/README.md", "text/plain; charset=utf-8", include_bytes!("../README.md")),
        ("/docs/ADVANCED.md", "text/plain; charset=utf-8", include_bytes!("../docs/ADVANCED.md")),
    ];
    for (path, kind, body) in routes {
        let response = client.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(response.status(), 200, "{path}");
        assert_eq!(response.headers()[reqwest::header::CONTENT_TYPE], kind, "{path}");
        assert!(response.bytes().await.unwrap() == body, "{path} is not the embedded file");
    }

    let health = client.get(format!("{base}/healthz")).send().await.unwrap();
    assert_eq!(health.status(), 200);
    assert_eq!(health.headers()[reqwest::header::CONTENT_TYPE], "application/json");
    let health: Value = health.json().await.unwrap();
    assert_eq!(health["status"], "ok", "{health}");

    let manifest = client.get(format!("{base}/api/worker-release")).send().await.unwrap();
    assert_eq!(manifest.status(), 200);
    assert_eq!(manifest.headers()[reqwest::header::CONTENT_TYPE], "application/json");

    let llms = client.get(format!("{base}/llms.txt")).send().await.unwrap();
    assert_eq!(llms.status(), 200);
    assert_eq!(llms.headers()[reqwest::header::CONTENT_TYPE], "text/plain; charset=utf-8");
    let llms = llms.text().await.unwrap();
    let linked: Vec<&str> = llms.split_whitespace()
        .filter_map(|word| word.strip_prefix("https://openmytoken.com"))
        // /v1 is the API base URL, not a page.
        .filter(|path| path.starts_with('/') && *path != "/v1")
        .collect();
    assert!(linked.len() >= 10, "llms.txt lists the docs and API: {linked:?}");
    for path in linked {
        let response = client.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(response.status(), 200, "llms.txt links {path}, which must be served");
    }

    let chat = client.get(format!("{base}/chat.html")).send().await.unwrap();
    assert!(chat.status().is_redirection(), "{}", chat.status());
    assert_eq!(chat.headers()[reqwest::header::LOCATION], "/");
    let _ = std::fs::remove_file(&server.path);
}

/// Every embedded asset carries an ETag, so a browser that already has it
/// gets a body-less 304 instead of the file again. That matters most for
/// relay.css and relay.js, which are no-cache and checked on every load.
#[tokio::test]
async fn static_assets_send_etags_and_answer_304() {
    let server = start_server("asset-etag", &[]).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", server.port);
    let mut seen = Vec::new();
    for path in [
        "/static/img/token-swap-explainer.mp4",
        "/static/img/swap-your-tokens.webp",
        "/static/img/logo-light.png",
        "/static/img/logo-dark.png",
        "/favicon.ico",
        "/static/relay.js",
        "/static/relay.css",
    ] {
        let url = format!("{base}{path}");
        let first = client.get(&url).send().await.unwrap();
        assert_eq!(first.status(), 200, "{path}");
        let etag = first.headers().get("etag")
            .unwrap_or_else(|| panic!("{path} has no ETag")).to_str().unwrap().to_string();
        assert!(etag.starts_with('"') && etag.ends_with('"') && etag.len() > 2, "{path}: {etag}");
        let cache = first.headers()["cache-control"].clone();
        assert!(!seen.contains(&etag), "{path} shares an ETag with another asset");
        seen.push(etag.clone());

        // The same ETag back, alone, weak, in a list or as "*": not modified.
        for sent in [etag.clone(), format!("W/{etag}"), format!("\"other\", {etag}"), "*".to_string()] {
            let again = client.get(&url).header("If-None-Match", &sent).send().await.unwrap();
            assert_eq!(again.status(), 304, "{path} If-None-Match: {sent}");
            assert_eq!(again.headers()["etag"], etag.as_str(), "{path}");
            assert_eq!(again.headers()["cache-control"], cache, "{path}");
            assert!(again.bytes().await.unwrap().is_empty(), "{path}");
        }

        // Another ETag means the browser's copy is out of date.
        let changed = client.get(&url).header("If-None-Match", "\"other\"").send().await.unwrap();
        assert_eq!(changed.status(), 200, "{path}");
        assert!(!changed.bytes().await.unwrap().is_empty(), "{path}");
    }

    // A range resumed against the current ETag is still a range.
    let url = format!("{base}/static/img/token-swap-explainer.mp4");
    let etag = client.get(&url).send().await.unwrap().headers()["etag"].clone();
    let resumed = client.get(&url).header("Range", "bytes=0-1")
        .header("If-Range", etag.clone()).send().await.unwrap();
    assert_eq!(resumed.status(), 206);
    assert_eq!(resumed.headers()["content-range"],
               format!("bytes 0-1/{}", EXPLAINER_MP4.len()).as_str());
    assert_eq!(&resumed.bytes().await.unwrap()[..], &EXPLAINER_MP4[..2]);
    // A weak validator never matches If-Range: the whole file.
    let weak = client.get(&url).header("Range", "bytes=0-1")
        .header("If-Range", format!("W/{}", etag.to_str().unwrap())).send().await.unwrap();
    assert_eq!(weak.status(), 200);
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn suspension_backoff_ladder_and_reset() {
    use relay::protocol::ServerFrame;
    use relay::scheduling::{WorkerState, BAD_STRIKES, SUSPEND_MAX_SECS, SUSPEND_SECS};
    let (cmd_tx, _cmd_rx) = tokio::sync::mpsc::unbounded_channel::<ServerFrame>();
    let worker = Arc::new(WorkerState::new(
        "flaky".to_string(), "alice".to_string(), 1,
        vec!["m".to_string()], HashMap::new(), HashMap::new(), cmd_tx));
    let core = RelayCore::new(
        Arc::new(relay::usage::UsageStore::open(temp_path("backoff")).unwrap()),
        Arc::new(relay::ledger::LedgerStore::open(temp_path("backoff-ledger")).unwrap()),
        Arc::new(relay::exchange::ExchangeStore::open(temp_path("backoff-exchange")).unwrap()),
        Arc::new(relay::availability::AvailabilityStore::open(temp_path("backoff-avail")).unwrap()),
        Arc::new(relay::abuse::AbuseMonitor::open(temp_path("backoff-abuse")).unwrap()),
        Arc::new(relay::worker_state::WorkerStateStore::in_memory()),
        mpsc::unbounded_channel().0, 2);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();

    // First suspension: base SUSPEND_SECS, rung 1.
    for _ in 0..BAD_STRIKES {
        core.note_failure(&worker, "test");
    }
    let until = worker.suspended_until.load(std::sync::atomic::Ordering::Relaxed);
    assert!(until >= now + SUSPEND_SECS && until <= now + SUSPEND_SECS + 2,
        "first suspension is {SUSPEND_SECS}s");
    assert_eq!(worker.suspensions.load(std::sync::atomic::Ordering::Relaxed), 1);

    // Decay, then fail again: ladder grows (x3).
    worker.suspended_until.store(0, std::sync::atomic::Ordering::Relaxed);
    worker.failures.store(BAD_STRIKES - 1, std::sync::atomic::Ordering::Relaxed);
    core.note_failure(&worker, "test");
    let until = worker.suspended_until.load(std::sync::atomic::Ordering::Relaxed);
    assert!(until >= now + SUSPEND_SECS * 3 && until <= now + SUSPEND_SECS * 3 + 2,
        "second suspension backs off x3");
    assert_eq!(worker.suspensions.load(std::sync::atomic::Ordering::Relaxed), 2);

    // Cap: even after many rungs the span never exceeds SUSPEND_MAX_SECS.
    worker.suspensions.store(20, std::sync::atomic::Ordering::Relaxed);
    worker.suspended_until.store(0, std::sync::atomic::Ordering::Relaxed);
    worker.failures.store(BAD_STRIKES - 1, std::sync::atomic::Ordering::Relaxed);
    core.note_failure(&worker, "test");
    let until = worker.suspended_until.load(std::sync::atomic::Ordering::Relaxed);
    assert!(until <= now + SUSPEND_MAX_SECS + 2, "backoff caps at {SUSPEND_MAX_SECS}s");

    // A healthy job resets the whole ladder.
    core.note_success(&worker);
    assert_eq!(worker.suspensions.load(std::sync::atomic::Ordering::Relaxed), 0);
    assert_eq!(worker.failures.load(std::sync::atomic::Ordering::Relaxed), 0);
    assert_eq!(worker.suspended_until.load(std::sync::atomic::Ordering::Relaxed), 0);

    // Dashboard un-pause resets strikes + suspension + ladder too.
    // toggle_pause works off the core's worker registry, so attach first.
    let attached = core.attach(WorkerState::new(
        "steady".to_string(), "alice".to_string(), 1,
        vec!["m".to_string()], HashMap::new(), HashMap::new(),
        tokio::sync::mpsc::unbounded_channel::<ServerFrame>().0)).unwrap();
    attached.paused.store(true, std::sync::atomic::Ordering::Relaxed);
    attached.failures.store(2, std::sync::atomic::Ordering::Relaxed);
    attached.suspended_until.store(now + 100, std::sync::atomic::Ordering::Relaxed);
    attached.suspensions.store(4, std::sync::atomic::Ordering::Relaxed);
    core.toggle_pause(&attached.id).unwrap();
    assert!(!attached.paused.load(std::sync::atomic::Ordering::Relaxed));
    assert_eq!(attached.failures.load(std::sync::atomic::Ordering::Relaxed), 0);
    assert_eq!(attached.suspended_until.load(std::sync::atomic::Ordering::Relaxed), 0);
    assert_eq!(attached.suspensions.load(std::sync::atomic::Ordering::Relaxed), 0);
    // worker_owner: the registry lookup the dashboard uses to scope
    // pause/unpause to a non-admin owner's OWN machines (Dec 23 2026).
    assert_eq!(core.worker_owner(&attached.id).as_deref(), Some("alice"),
        "worker_owner returns the registered owner");
    assert_eq!(core.worker_owner("no-such-worker"), None,
        "worker_owner is None for an unknown id");
    let _ = std::fs::remove_file(temp_path("backoff"));
}

#[tokio::test]
async fn cache_stats_track_hits_and_pinned_chat() {
    let server = start_server("cache-stats", &[("alice", "alice-password-123")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-123").await;
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    // Worker reports 4 cached tokens per 5-token prompt (80% hit rate).
    let _w = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        key.clone(), "alice".to_string(), "cache-worker".to_string(),
        vec!["cached-model".to_string()], HashMap::new(), "cache:4".to_string(), ready_tx));
    ready_rx.recv().await.unwrap();

    let client = reqwest::Client::new();
    let post = |messages: Vec<Value>, worker_header: Option<String>| {
        let client = client.clone();
        let port = server.port;
        let key = key.clone();
        async move {
            let mut request = client
                .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
                .bearer_auth(&key)
                .json(&serde_json::json!({"model": "cached-model", "messages": messages, "stream": false}));
            if let Some(worker) = worker_header {
                request = request.header("X-Relay-Worker", worker);
            }
            request.send().await.unwrap()
        }
    };

    // Two plain turns: both hit the single worker.
    let turn1 = post(vec![serde_json::json!({"role": "user", "content": "q1"})], None::<String>).await;
    assert_eq!(turn1.status(), 200);
    let turn2 = post(vec![serde_json::json!({"role": "user", "content": "q2"})], None::<String>).await;
    assert_eq!(turn2.status(), 200);

    // Dashboard status must carry cache stats.
    let cookie = dashboard_cookie(server.port).await;
    let status: Value = client.get(format!("http://127.0.0.1:{}/api/status", server.port))
        .header("Cookie", &cookie).send().await.unwrap().json().await.unwrap();
    let worker = status["workers"][0].clone();
    let worker_id = worker["id"].as_str().unwrap().to_string();
    let cache = &worker["cache"];
    assert_eq!(cache["jobs"], 2, "two chat jobs recorded");
    assert_eq!(cache["backend_hits"], 2, "both jobs reported cached tokens");
    assert_eq!(cache["consecutive_hits"], 2, "streak of 2");
    assert_eq!(cache["best_streak"], 2);
    assert_eq!(cache["prompt_tokens"], 10);
    assert_eq!(cache["cached_tokens"], 8);
    let rate = cache["hit_rate"].as_f64().unwrap();
    assert!((rate - 0.8).abs() < 0.001, "token-weighted hit rate 80%, got {rate}");
    assert_eq!(cache["routed_warm"], 0, "first-turn requests were cold");

    // Pinned chat: X-Relay-Worker routes to that exact worker and the
    // prefix-match router then counts warm routing on turn 2.
    let pinned1 = post(vec![serde_json::json!({"role": "user", "content": "pinned q"})],
                       Some(worker_id.clone())).await;
    assert_eq!(pinned1.status(), 200);
    let reply = pinned1.json::<Value>().await.unwrap();
    let reply_text = reply["choices"][0]["message"]["content"].as_str().unwrap().to_string();
    let pinned2 = post(vec![
        serde_json::json!({"role": "user", "content": "pinned q"}),
        serde_json::json!({"role": "assistant", "content": reply_text}),
        serde_json::json!({"role": "user", "content": "pinned follow-up"}),
    ], Some(worker_id.clone())).await;
    assert_eq!(pinned2.status(), 200);

    let status: Value = client.get(format!("http://127.0.0.1:{}/api/status", server.port))
        .header("Cookie", &cookie).send().await.unwrap().json().await.unwrap();
    let cache = &status["workers"][0]["cache"];
    assert_eq!(cache["jobs"], 4, "pinned turns counted too");
    assert_eq!(cache["routed_warm"], 1, "the appended follow-up arrived warm");
    assert_eq!(cache["consecutive_hits"], 4);

    // Pinning to a worker that does not exist fails cleanly (no silent spill).
    let bogus = post(vec![serde_json::json!({"role": "user", "content": "x"})],
                     Some("no-such-worker".to_string())).await;
    assert_eq!(bogus.status(), 404);

    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn prefill_and_effective_speeds_reported_per_worker() {
    let server = start_server("speeds", &[("alice", "alice-password-123")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-123").await;
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    // Worker reports 0.25s time-to-first-token per job (5-token prompt).
    let _w = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        key.clone(), "alice".to_string(), "speed-worker".to_string(),
        vec!["speed-model".to_string()], HashMap::new(), "ttft:0.25".to_string(), ready_tx));
    ready_rx.recv().await.unwrap();

    let client = reqwest::Client::new();
    let turn = client
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .json(&serde_json::json!({"model": "speed-model",
            "messages": [{"role": "user", "content": "q"}], "stream": false}))
        .send().await.unwrap();
    assert_eq!(turn.status(), 200);

    let cookie = dashboard_cookie(server.port).await;
    let status: Value = client.get(format!("http://127.0.0.1:{}/api/status", server.port))
        .header("Cookie", &cookie).send().await.unwrap().json().await.unwrap();
    let worker = &status["workers"][0];
    // Raw: true decode speed = 10 completion tokens / (1.0s wall − 0.25s TTFT)
    // = 10 / 0.75 = 13.333 tok/s. Prefill: 5 prompt tokens / 0.25s TTFT = 20.
    let raw = worker["raw_avg"].as_f64().unwrap();
    assert!((raw - 10.0 / 0.75).abs() < 0.01, "raw_avg={raw}");
    let prefill = worker["prefill_avg"].as_f64().unwrap();
    assert!((prefill - 20.0).abs() < 0.01, "prefill_avg={prefill}");
    // Ledger bar after this one job is FULL WORK TIME (Doug, Dec 19): the
    // job produced 10 tokens over 1.0s of backend work (prefill + cache +
    // inference), so the bar = 10 / 1.0 = 10 tok/s — TTFT is not subtracted;
    // full query work time supersedes the earlier generation-only approach.
    // Raw 10 clamped to [10, bar*3=30] stays 10, so effective still equals
    // raw here.
    let bar = worker["bar"].as_f64().unwrap();
    assert!((bar - 10.0).abs() < 0.01, "bar={bar}");
    let effective = worker["effective_avg"].as_f64().unwrap();
    assert!((effective - 10.0).abs() < 0.01, "effective_avg={effective}");
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn owner_time_allocation_reported_per_owner_and_per_worker() {
    let server = start_server("timealloc",
        &[("alice", "alice-password-123"), ("bob", "bob-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let alice_key = owner_api_key(server.port, "alice", "alice-password-123").await;
    let bob_key = owner_api_key(server.port, "bob", "bob-password-1").await;
    // Alice's worker reports 0.25s time-to-first-token per job (5 prompt
    // tokens, 10 completion tokens, 1.0s wall clock => 25% prefill / 75%
    // generation).
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let _alice_worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        alice_key.clone(), "alice".to_string(), "alice-gpu".to_string(),
        vec!["timealloc-model".to_string()], HashMap::new(), "ttft:0.25".to_string(), ready_tx));
    ready_rx.recv().await.unwrap();
    // Bob's worker connects too, so scoping can be asserted.
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let _bob_worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        bob_key.clone(), "bob".to_string(), "bob-gpu".to_string(),
        vec!["timealloc-model".to_string()], HashMap::new(), "ttft:0.5".to_string(), ready_tx));
    ready_rx.recv().await.unwrap();

    let client = reqwest::Client::new();
    let turn = client
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&alice_key)
        .json(&serde_json::json!({"model": "timealloc-model",
            "messages": [{"role": "user", "content": "q"}], "stream": false}))
        .send().await.unwrap();
    assert_eq!(turn.status(), 200);

    // Alice's scoped dashboard carries her time allocation: one measured job,
    // 0.25s prefill + 0.75s generation.
    let cookie = owner_cookie(server.port, "alice", "alice-password-123").await;
    let status: Value = client.get(format!("http://127.0.0.1:{}/api/status", server.port))
        .header("Cookie", &cookie).send().await.unwrap().json().await.unwrap();
    let alloc = &status["time_allocation"];
    assert_eq!(alloc["jobs"], 1);
    assert!((alloc["prefill_secs"].as_f64().unwrap() - 0.25).abs() < 1e-6);
    assert!((alloc["generation_secs"].as_f64().unwrap() - 0.75).abs() < 1e-6);
    assert!((alloc["prefill_pct"].as_f64().unwrap() - 0.25).abs() < 1e-6);
    assert!((alloc["generation_pct"].as_f64().unwrap() - 0.75).abs() < 1e-6);
    // 5 prompt tokens / 0.25s prefill; 10 completion tokens / 0.75s generation.
    assert!((alloc["prefill_tok_s"].as_f64().unwrap() - 20.0).abs() < 1e-6);
    assert!((alloc["generation_tok_s"].as_f64().unwrap() - 10.0 / 0.75).abs() < 1e-6);
    // Scoping: bob's worker is NOT in alice's breakdown.
    let rows = alloc["workers"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["name"], "alice-gpu");
    // Per-worker timing is on the worker entry too (admin/owner worker list).
    let worker = status["workers"].as_array().unwrap().iter()
        .find(|w| w["name"] == "alice-gpu").expect("alice's worker listed");
    assert!((worker["timing"]["prefill_pct"].as_f64().unwrap() - 0.25).abs() < 1e-6);
    assert!((worker["timing"]["generation_pct"].as_f64().unwrap() - 0.75).abs() < 1e-6);

    // Bob's view has his own worker but zero measured jobs: nulls, not NaN,
    // and no alice data leaking in.
    let bob_cookie = owner_cookie(server.port, "bob", "bob-password-1").await;
    let bob_status: Value = client.get(format!("http://127.0.0.1:{}/api/status", server.port))
        .header("Cookie", &bob_cookie).send().await.unwrap().json().await.unwrap();
    assert_eq!(bob_status["time_allocation"]["jobs"], 0);
    assert!(bob_status["time_allocation"]["prefill_pct"].is_null());
    assert!(bob_status["time_allocation"]["generation_pct"].is_null());
    let bob_rows = bob_status["time_allocation"]["workers"].as_array().unwrap();
    assert_eq!(bob_rows.len(), 1);
    assert_eq!(bob_rows[0]["name"], "bob-gpu");

    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn lifecycle_reconciliation_reports_work_vs_overhead() {
    let server = start_server("lifecycle", &[("alice", "alice-password-123")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let alice_key = owner_api_key(server.port, "alice", "alice-password-123").await;
    // The worker holds each job 150ms and reports that real elapsed time as
    // the backend job seconds (ttft = 50ms of it). The relay-side full
    // request time must therefore contain the backend job plus the relay's
    // own allocation/connection/transfer overhead — measured, not guessed.
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let _alice_worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        alice_key.clone(), "alice".to_string(), "alice-gpu".to_string(),
        vec!["lifecycle-model".to_string()], HashMap::new(), "slow:150".to_string(), ready_tx));
    ready_rx.recv().await.unwrap();

    let client = reqwest::Client::new();
    let turn = client
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&alice_key)
        .json(&serde_json::json!({"model": "lifecycle-model",
            "messages": [{"role": "user", "content": "q"}], "stream": false}))
        .send().await.unwrap();
    assert_eq!(turn.status(), 200);
    let body: Value = turn.json().await.unwrap();
    assert!(body.get("choices").is_some(), "response delivered end-to-end");

    // The reconciliation lands when the lease completes cleanly, which races
    // the client observing the response end: poll briefly for it.
    let cookie = owner_cookie(server.port, "alice", "alice-password-123").await;
    let mut status: Value = Value::Null;
    for _ in 0..50 {
        status = client.get(format!("http://127.0.0.1:{}/api/status", server.port))
            .header("Cookie", &cookie).send().await.unwrap().json().await.unwrap();
        if status["time_allocation"]["relay_jobs"].as_u64().unwrap_or(0) >= 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let alloc = &status["time_allocation"];
    assert_eq!(alloc["relay_jobs"], 1, "the completed job reconciled");
    let backend = alloc["backend_secs"].as_f64().unwrap();
    let relay = alloc["relay_secs"].as_f64().unwrap();
    let overhead = alloc["overhead_secs"].as_f64().unwrap();
    assert!((backend - 0.15).abs() < 1e-6, "backend_secs={backend}");
    assert!(relay >= backend, "the full request time must contain the backend job");
    assert!((overhead - (relay - backend)).abs() < 1e-9, "overhead = relay - backend");
    assert!(overhead > 0.0, "relay-side overhead between request and worker is real");
    // The breakdown adds up: work + overhead = 100% of request time.
    let work_pct = alloc["work_pct"].as_f64().unwrap();
    let overhead_pct = alloc["overhead_pct"].as_f64().unwrap();
    assert!((work_pct + overhead_pct - 1.0).abs() < 1e-9);
    assert!(work_pct > 0.0 && overhead_pct > 0.0);
    // Averages per reconciled request.
    assert!((alloc["avg_overhead_secs"].as_f64().unwrap() - overhead).abs() < 1e-9);
    assert!((alloc["avg_relay_secs"].as_f64().unwrap() - relay).abs() < 1e-9);
    // The per-worker block carries the same reconciliation.
    let worker = status["workers"].as_array().unwrap().iter()
        .find(|w| w["name"] == "alice-gpu").expect("worker listed");
    assert_eq!(worker["timing"]["relay_jobs"], 1);
    assert!((worker["timing"]["overhead_secs"].as_f64().unwrap() - overhead).abs() < 1e-9);

    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn cookie_authenticates_openai_endpoints_without_bearer() {
    let server = start_server("cookie-auth", &[("alice", "alice-password-123")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let alice_key = owner_api_key(server.port, "alice", "alice-password-123").await;
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let _w = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        alice_key.clone(), "alice".to_string(), "cookie-worker".to_string(),
        vec!["cookie-model".to_string()], HashMap::new(), "echo:ok".to_string(), ready_tx));
    ready_rx.recv().await.unwrap();
    let cookie = dashboard_cookie(server.port).await;
    let client = reqwest::Client::new();

    // No credentials at all => 401.
    let response = client.post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .json(&serde_json::json!({"model": "cookie-model",
            "messages": [{"role": "user", "content": "hi"}], "stream": false}))
        .send().await.unwrap();
    assert_eq!(response.status(), 401);

    // Dashboard session cookie => works, no bearer needed (chat popups).
    let response = client.post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .header("Cookie", &cookie)
        .json(&serde_json::json!({"model": "cookie-model",
            "messages": [{"role": "user", "content": "hi"}], "stream": false}))
        .send().await.unwrap();
    assert_eq!(response.status(), 200, "cookie auth must authorize chat completions");
    let body: Value = response.json().await.unwrap();
    assert!(body["choices"][0]["message"]["content"].as_str().unwrap().starts_with("ok"));

    // GET /v1/models with the cookie too.
    let response = client.get(format!("http://127.0.0.1:{}/v1/models", server.port))
        .header("Cookie", &cookie).send().await.unwrap();
    assert_eq!(response.status(), 200);

    // A bogus cookie is not a session.
    let response = client.get(format!("http://127.0.0.1:{}/v1/models", server.port))
        .header("Cookie", "relay_session=deadbeef").send().await.unwrap();
    assert_eq!(response.status(), 401);
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn chat_window_requires_dashboard_session() {
    let server = start_server("chat-window", &[("alice", "alice-password-123")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let client = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none())
        .build().unwrap();
    // No cookie => redirect to sign-in.
    let response = client.get(format!("http://127.0.0.1:{}/chat.html", server.port))
        .send().await.unwrap();
    assert_eq!(response.status(), 303); // axum Redirect::to => See Other
    // With the dashboard cookie => the chat page.
    let cookie = dashboard_cookie(server.port).await;
    let response = client.get(format!("http://127.0.0.1:{}/chat.html", server.port))
        .header("Cookie", &cookie).send().await.unwrap();
    assert_eq!(response.status(), 200);
    let body = response.text().await.unwrap();
    assert!(body.contains("Relay chat"), "chat window page served");
    let _ = std::fs::remove_file(&server.path);
}

// --- Surplus-access gate (spec v1) ---

async fn chat_status(port: u16, bearer: &str, model: &str) -> (u16, serde_json::Value) {
    chat_status_with_content(port, bearer, model, "hi").await
}

async fn chat_status_with_content(port: u16, bearer: &str, model: &str, content: &str)
    -> (u16, serde_json::Value) {
    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .bearer_auth(bearer)
        .json(&serde_json::json!({
            "model": model,
            "messages": [{ "role": "user", "content": content }],
            "stream": false,
        }))
        .send().await.unwrap();
    let status = response.status().as_u16();
    let body: serde_json::Value = response.json().await.unwrap();
    (status, body)
}

/// Wire frames for one plain non-streaming completion payload.
fn completion_frames(id: &str, content: &str) -> Vec<WorkerFrame> {
    let completion = serde_json::json!({
        "id": format!("chatcmpl-{id}"),
        "model": "test-model",
        "choices": [{ "index": 0,
            "message": { "role": "assistant", "content": content },
            "finish_reason": "stop" }],
        "usage": { "prompt_tokens": 5, "completion_tokens": 10, "total_tokens": 15 },
    });
    let payload = serde_json::to_string(&completion).unwrap();
    vec![
        WorkerFrame::Headers { id: id.to_string(), status: 200,
            content_type: "application/json".to_string() },
        WorkerFrame::Chunk { id: id.to_string(), data: STANDARD.encode(payload.as_bytes()) },
        WorkerFrame::End { id: id.to_string() },
    ]
}

/// Fake worker (slots configurable) that serves jobs CONCURRENTLY and honors
/// Cancel frames: a job whose last user message is "hold" stays in-flight
/// until the relay cancels it (the worker then acknowledges with a Cancelled
/// frame and never responds); any other job gets an immediate completion.
/// Used to exercise earned-credit bumping over real HTTP + WS. `seen` gets
/// every job id the worker receives, so tests can synchronize on "the job is
/// in flight at the relay".
#[allow(clippy::too_many_arguments)]
async fn bumpable_worker(url: String, bearer: String, owner: String, name: String,
                         slots: u32, model: String, ready: mpsc::Sender<()>,
                         seen: mpsc::UnboundedSender<String>) {
    use std::collections::HashMap;
    use tokio::sync::oneshot;

    let mut request = url.into_client_request().unwrap();
    request.headers_mut().insert("Authorization",
        HeaderValue::from_str(&format!("Bearer {bearer}")).unwrap());
    let Ok((ws, _response)) = connect_async(request).await else { return };
    let (mut sink, mut stream) = ws.split();
    // Single writer task: all frames (register, responses, Cancelled) leave
    // through one sink so concurrent job tasks never race on the socket.
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<WorkerFrame>();
    let writer = tokio::spawn(async move {
        while let Some(frame) = out_rx.recv().await {
            if sink.send(Message::text(serde_json::to_string(&frame).unwrap())).await.is_err() {
                break;
            }
        }
    });

    let register = WorkerFrame::Register {
        protocol: PROTOCOL, owner, name, slots, models: vec![model],
        contexts: HashMap::new(), vision: HashMap::new(),
        version: Some("0.8.2-test".to_string()),
    };
    let _ = out_tx.send(register);
    loop {
        match stream.next().await {
            Some(Ok(Message::Text(text))) => {
                if let Ok(ServerFrame::Registered { .. }) = serde_json::from_str::<ServerFrame>(&text) {
                    break;
                }
            }
            Some(Ok(Message::Close(_))) | None => return,
            _ => {}
        }
    }
    let _ = ready.send(()).await;

    // Held jobs: the oneshot sender lives here; dropping it (on Cancel) ends
    // the job task, which never sends a response.
    let mut held: HashMap<String, oneshot::Sender<()>> = HashMap::new();
    loop {
        match stream.next().await {
            Some(Ok(Message::Text(text))) => {
                let Ok(frame) = serde_json::from_str::<ServerFrame>(&text) else { continue };
                match frame {
                    ServerFrame::Job { id, body } => {
                        // Synthetic traffic is answered immediately and is
                        // never reported through `seen`: vision probes (1x1
                        // image part + max_tokens: 8) get a text-only error,
                        // speed benchmarks (max_tokens: BENCHMARK_TOKENS)
                        // get a plain completion.
                        let max_tokens = body.get("max_tokens").and_then(Value::as_u64);
                        let is_probe = max_tokens == Some(8)
                            && body.get("messages").and_then(Value::as_array)
                                .is_some_and(|msgs| msgs.iter().any(|m| match m.get("content") {
                                    Some(Value::Array(parts)) => parts.iter().any(|p| {
                                        p.get("type").and_then(Value::as_str) == Some("image_url")
                                    }),
                                    _ => false,
                                }));
                        if is_probe {
                            let out = out_tx.clone();
                            tokio::spawn(async move {
                                let payload = serde_json::json!({
                                    "error": { "message": "model does not support image inputs",
                                               "type": "invalid_request_error" }
                                });
                                let _ = out.send(WorkerFrame::Headers { id: id.clone(), status: 400,
                                    content_type: "application/json".to_string() });
                                let _ = out.send(WorkerFrame::Chunk { id: id.clone(),
                                    data: STANDARD.encode(serde_json::to_string(&payload).unwrap().as_bytes()) });
                                let _ = out.send(WorkerFrame::End { id });
                            });
                            continue;
                        }
                        if max_tokens == Some(BENCHMARK_TOKENS as u64) {
                            let out = out_tx.clone();
                            tokio::spawn(async move {
                                for frame in completion_frames(&id, "ok") {
                                    let _ = out.send(frame);
                                }
                            });
                            continue;
                        }
                        let hold = body.get("messages").and_then(Value::as_array)
                            .and_then(|msgs| msgs.iter().rev()
                                .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))
                                .and_then(|m| m.get("content").and_then(Value::as_str)))
                            .map(|content| content == "hold").unwrap_or(false);
                        let _ = seen.send(id.clone());
                        if hold {
                            let (tx, rx) = oneshot::channel::<()>();
                            held.insert(id.clone(), tx);
                            tokio::spawn(async move { let _ = rx.await; });
                        } else {
                            let out = out_tx.clone();
                            tokio::spawn(async move {
                                for frame in completion_frames(&id, "served by bumpable") {
                                    let _ = out.send(frame);
                                }
                            });
                        }
                    }
                    ServerFrame::Cancel { id } => {
                        // Dropping the hold sender ends the held job task.
                        held.remove(&id);
                        let _ = out_tx.send(WorkerFrame::Cancelled { id });
                    }
                    _ => {}
                }
            }
            Some(Ok(Message::Close(_))) | None => break,
            _ => {}
        }
    }
    writer.abort();
}

#[tokio::test]
async fn zero_credit_new_owner_with_own_worker_is_never_gated() {
    // Doug, Dec 16: "You should always be able to access your own servers."
    // A fresh owner with zero credits but their OWN worker online is served
    // immediately — the surplus gate only governs drawing on OTHER people's
    // capacity, never your own machines.
    let server = start_server("surplus-own-online", &[("alice", "alice-password-1")]).await;
    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        alice_key.clone(), "alice".to_string(), "w1".to_string(),
        vec!["test-model".to_string()], HashMap::new(), "hello".to_string(), ready_tx,
    ));
    ready_rx.recv().await.unwrap();

    let (status, body) = chat_status(server.port, &alice_key, "test-model").await;
    assert_eq!(status, 200, "own-server usage is never gated");
    assert_eq!(body["choices"][0]["message"]["content"], "hello");

    worker.abort();
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn zero_credit_new_owner_without_own_worker_is_rejected() {
    // With NO own worker online, a fresh owner drawing on the network hits the
    // contribution gate (spec Dec 18 2026 §13): no verified contributing node
    // and no positive exchange balance => rejected with the distinct code
    // no_contribution_access ("connect a node or earn credits").
    let server = start_server("surplus-new", &[("alice", "alice-password-1")]).await;
    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    // No worker of alice's is connected; the request has nowhere to go but
    // the gate (which rejects before routing).
    let (status, body) = chat_status(server.port, &alice_key, "test-model").await;
    assert_eq!(status, 403);
    assert_eq!(body["error"]["code"], "no_contribution_access");
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn credit_holding_owner_bypasses_surplus_gate() {
    let server = start_server("surplus-tier1", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 5_000.0);
    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        alice_key.clone(), "alice".to_string(), "w1".to_string(),
        vec!["test-model".to_string()], HashMap::new(), "hello from w1".to_string(), ready_tx,
    ));
    ready_rx.recv().await.unwrap();

    let (status, body) = chat_status(server.port, &alice_key, "test-model").await;
    assert_eq!(status, 200);
    assert_eq!(body["choices"][0]["message"]["content"], "hello from w1");

    worker.abort();
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn credit_earners_never_hit_the_surplus_gate() {
    // record_job grants credits to the contributor, so an owner with
    // contribution history is Tier 1: the request proceeds regardless of
    // utilization. Documents the tier boundary — only ZERO-credit owners
    // are subject to the surplus gate.
    let server = start_server("surplus-tier-boundary", &[("alice", "alice-password-1")]).await;
    server.ledger.record_job("alice", 1000, 20.0, 50.0, None);
    server.ledger.record_consumption("alice", 3000);
    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        alice_key.clone(), "alice".to_string(), "w1".to_string(),
        vec!["test-model".to_string()], HashMap::new(), "hello".to_string(), ready_tx,
    ));
    ready_rx.recv().await.unwrap();
    let (status, _body) = chat_status(server.port, &alice_key, "test-model").await;
    assert_eq!(status, 200, "credit earners never hit the surplus gate");
    worker.abort();
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn exchange_recorded_matched_pair_for_cross_owner_service() {
    // Spec Dec 18 2026 §4: when one member's node performs verified work for
    // another, the exchange ledger records a matched pair — provider
    // +credits, requester -credits — busy or idle, deduped by lease id.
    // Self-service work earns no net reward.
    let server = start_server("exchange-pair", &[
        ("alice", "alice-password-1"),
        ("bob", "bob-password-1"),
    ]).await;
    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        alice_key.clone(), "alice".to_string(), "w1".to_string(),
        vec!["test-model".to_string()], HashMap::new(),
        "hello from alice".to_string(), ready_tx,
    ));
    ready_rx.recv().await.unwrap();
    // Seed bob with a positive exchange balance so the contribution gate lets
    // him draw on network capacity without his own node (bob supplies, alice
    // consumes: bob +1000, alice -1000).
    server.exchange.record_exchange("bob", "alice", 1_000.0, "seed-bob");
    assert!(server.exchange.balance("bob") > 999.0);
    assert!(server.exchange.balance("alice") < -999.0);

    let bob_key = owner_api_key(server.port, "bob", "bob-password-1").await;
    let (status, body) = chat_status(server.port, &bob_key, "test-model").await;
    assert_eq!(status, 200, "bob's request is served on alice's node");
    assert_eq!(body["choices"][0]["message"]["content"], "hello from alice");

    // The served job appears as a matched pair (fake worker reports 10
    // completion tokens in 1.0s): the exchange ledger stores a
    // provider-side + requester-side entry sharing one exchange_id (same
    // fields on both sides; balance math dedupes per side by exchange_id).
    let rows: Vec<_> = server.exchange
        .recent("alice", 10)
        .into_iter()
        .filter(|e| e.provider == "alice" && e.requester == "bob"
            && e.exchange_id != "seed-bob")
        .collect();
    let mut ids: Vec<&str> = rows.iter().map(|e| e.exchange_id.as_str()).collect();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 1, "exactly one exchange for the served job");
    assert_eq!(rows.len(), 2, "matched pair stored as two side entries");
    let credits = rows[0].credits;
    assert!(credits > 0.0, "serving work earns the provider");
    // Matched: bob consumed exactly what alice earned; balances move by the
    // same amount in opposite directions.
    assert!((server.exchange.consumed_total("bob") - credits).abs() < 1e-6,
        "requester consumed the same amount the provider earned");
    assert!((server.exchange.balance("bob") - (1_000.0 - credits)).abs() < 1e-6);
    assert!((server.exchange.balance("alice") - (-1_000.0 + credits)).abs() < 1e-6);

    // Self-service earns nothing: alice's own request is served by her own
    // node and must not move balances.
    let alice_balance_before = server.exchange.balance("alice");
    let (status, _body) = chat_status(server.port, &alice_key, "test-model").await;
    assert_eq!(status, 200);
    assert!((server.exchange.balance("alice") - alice_balance_before).abs() < 1e-9,
        "self-service must not earn net credits");

    worker.abort();
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn surplus_gate_freshness_expires_before_allowance_matters() {
    // Freshness is checked before allowance: once the window passes, the
    // legacy surplus rights expire. Unit-level check through the ledger API
    // (e2e server shares one store). The one-second window is passed to
    // this ledger only: setting RELAY_SURPLUS_FRESHNESS_SECS would shorten
    // the window of every server the other tests start meanwhile.
    let path = temp_path("surplus-fresh");
    let config = relay::ledger::LedgerConfig {
        freshness_secs: 1.0,
        ..relay::ledger::LedgerConfig::default()
    };
    let ledger = relay::ledger::LedgerStore::open_with(&path, config).unwrap();
    ledger.record_job("alice", 1000, 20.0, 50.0, None);
    ledger.record_consumption("alice", 3000);
    assert!(ledger.is_fresh("alice"));
    assert!(ledger.surplus_allowance("alice") > 0.0);
    std::thread::sleep(std::time::Duration::from_millis(1200));
    let verdict = ledger.surplus_eligibility("alice");
    assert!(!verdict.fresh, "rights expire after the freshness window");
    let _ = std::fs::remove_file(&path);
}


// --- Per-user dashboard isolation (Doug, Dec 16) ---

/// Log in as a specific owner and return their session cookie.
async fn owner_cookie(port: u16, name: &str, password: &str) -> String {
    let client = reqwest::Client::new();
    let response = client
        .post(format!("http://127.0.0.1:{port}/api/login-owner"))
        .json(&serde_json::json!({"email": format!("{name}@example.com"), "password": password}))
        .send().await.unwrap();
    assert_eq!(response.status(), 200, "owner login must succeed");
    response.headers().get("set-cookie").and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .unwrap_or("").to_string()
}

/// UI-15: each device keeps its own dashboard session. Signing in on a
/// second device used to replace the first device's session, so the first
/// was bounced to the landing page on its next poll. Logging out on one
/// device must leave the other signed in.
#[tokio::test]
async fn owner_sessions_on_two_devices() {
    let server = start_server("two-devices", &[("alice", "alice-password-1")]).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", server.port);
    let laptop = owner_cookie(server.port, "alice", "alice-password-1").await;
    let phone = owner_cookie(server.port, "alice", "alice-password-1").await;
    for (device, cookie) in [("laptop", &laptop), ("phone", &phone)] {
        let response = client.get(format!("{base}/api/status"))
            .header("Cookie", cookie).send().await.unwrap();
        assert_eq!(response.status(), 200, "the {device} stays signed in");
    }

    let response = client.post(format!("{base}/api/logout"))
        .header("Cookie", &phone).send().await.unwrap();
    assert_eq!(response.status(), 200);
    let response = client.get(format!("{base}/api/status"))
        .header("Cookie", &phone).send().await.unwrap();
    assert_eq!(response.status(), 401, "the phone logged out");
    let response = client.get(format!("{base}/api/status"))
        .header("Cookie", &laptop).send().await.unwrap();
    assert_eq!(response.status(), 200, "logging out the phone leaves the laptop signed in");

    let _ = std::fs::remove_file(&server.path);
}

/// UI-15: sign-in is by email, so an owner added from the admin Owners form
/// needs one. The form sends it; the old body without an email still
/// creates the owner, and "Reset password" can add the missing email so
/// such an owner can sign in at last.
#[tokio::test]
async fn admin_created_owner_can_sign_in() {
    let server = start_server("admin-owner-email", &[("bob", "bob-password-1")]).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", server.port);
    let master = dashboard_cookie(server.port).await;
    let login = |email: &'static str, password: &'static str| {
        let client = client.clone();
        let base = base.clone();
        async move {
            client.post(format!("{base}/api/login-owner"))
                .json(&serde_json::json!({"email": email, "password": password}))
                .send().await.unwrap().status()
        }
    };

    let response = client.post(format!("{base}/api/owners")).header("Cookie", &master)
        .json(&serde_json::json!({"name": "alice", "email": "Alice@Example.com",
                                  "password": "alice-password-1"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 200);
    let created: Value = response.json().await.unwrap();
    assert_eq!(created["email"], "alice@example.com");
    assert_eq!(login("alice@example.com", "alice-password-1").await, 200,
        "an owner added with an email signs in with it");

    // Emails stay unique, so a sign-in finds one account.
    let response = client.post(format!("{base}/api/owners")).header("Cookie", &master)
        .json(&serde_json::json!({"name": "bobby", "email": "bob@example.com",
                                  "password": "bobby-password-1"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 409, "an email already in use is refused");
    let response = client.post(format!("{base}/api/owners")).header("Cookie", &master)
        .json(&serde_json::json!({"name": "carl", "email": "not-an-email",
                                  "password": "carl-password-1"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 400, "a malformed email is refused");

    // The old body (no email) still works, and the owner list says who has none.
    let response = client.post(format!("{base}/api/owners")).header("Cookie", &master)
        .json(&serde_json::json!({"name": "dana", "password": "dana-password-1"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 200);
    let status: Value = client.get(format!("{base}/api/status")).header("Cookie", &master)
        .send().await.unwrap().json().await.unwrap();
    let owners = status["owners"].as_array().unwrap();
    let email_of = |name: &str| owners.iter().find(|o| o["name"] == name).unwrap()["email"].clone();
    assert_eq!(email_of("alice"), "alice@example.com");
    assert!(email_of("dana").is_null());

    // Reset password with an email gives dana a way in.
    let response = client.post(format!("{base}/api/owners/dana/password")).header("Cookie", &master)
        .json(&serde_json::json!({"password": "dana-password-2", "email": "dana@example.com"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(login("dana@example.com", "dana-password-2").await, 200);
    // A reset without an email keeps the one on file.
    let response = client.post(format!("{base}/api/owners/dana/password")).header("Cookie", &master)
        .json(&serde_json::json!({"password": "dana-password-3"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(login("dana@example.com", "dana-password-3").await, 200);
    // Another owner's email is refused here too, and the password is kept.
    let response = client.post(format!("{base}/api/owners/dana/password")).header("Cookie", &master)
        .json(&serde_json::json!({"password": "dana-password-4", "email": "bob@example.com"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 409);
    assert_eq!(login("dana@example.com", "dana-password-3").await, 200);

    let _ = std::fs::remove_file(&server.path);
}

/// ST-13: a sign-in hashes the password, which takes tens of milliseconds
/// or more. The hash must run off the async threads, or every other request
/// on the hub waits behind it. The test runtime has one thread, like a busy
/// hub whose threads are all taken.
#[tokio::test]
async fn a_sign_in_does_not_stall_other_requests() {
    let server = start_server("login-off-runtime", &[("mia", "mia-password-1")]).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", server.port);
    let login = {
        let (client, base) = (client.clone(), base.clone());
        move || {
            let (client, base) = (client.clone(), base.clone());
            async move {
                client.post(format!("{base}/api/login-owner"))
                    .json(&serde_json::json!({"email": "mia@example.com", "password": "mia-password-1"}))
                    .send().await.unwrap().status()
            }
        }
    };
    // A health check over loopback takes about a millisecond, so hundreds
    // fit in three sign-ins. A sign-in that hashes on the async thread lets
    // only a few through, one per sign-in at best.
    let sign_ins = tokio::spawn(async move {
        for _ in 0..3 {
            assert_eq!(login().await, 200);
        }
    });
    let mut checks = 0;
    while !sign_ins.is_finished() {
        let response = client.get(format!("{base}/healthz")).send().await.unwrap();
        assert_eq!(response.status(), 200);
        checks += 1;
    }
    sign_ins.await.unwrap();
    assert!(checks >= 30, "only {checks} health checks got through during three sign-ins");
}

#[tokio::test]
async fn owner_login_and_scoped_status() {
    let server = start_server("user-dash", &[
        ("alice", "alice-password-1"),
        ("bob", "bob-password-1"),
    ]).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", server.port);

    // Bad password rejected.
    let response = client.post(format!("{base}/api/login-owner"))
        .json(&serde_json::json!({"email": "alice@example.com", "password": "wrong"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 401);

    // Alice logs in: role user, own name.
    let cookie = owner_cookie(server.port, "alice", "alice-password-1").await;
    let me: Value = client.get(format!("{base}/api/me"))
        .header("Cookie", &cookie).send().await.unwrap().json().await.unwrap();
    assert_eq!(me["role"], "user");
    assert_eq!(me["owner"], "alice");

    // Alice's status: her keys only, no owners list, no full ledger.
    let status: Value = client.get(format!("{base}/api/status"))
        .header("Cookie", &cookie).send().await.unwrap().json().await.unwrap();
    assert!(status.get("owners").and_then(Value::as_array).map(|a| a.is_empty()).unwrap_or(false),
        "scoped users never see the owner list");
    assert!(status["ledger"].is_null(), "scoped users never see the full ledger");
    assert!(status["my_stats"]["owner"].as_str() == Some("alice"));
    let keys = status["keys"].as_array().cloned().unwrap_or_default();
    assert!(keys.iter().all(|k| k["owner"] == "alice"),
        "scoped users only see their own keys");

    // Capacity estimate block (Dec 19 2026): scoped owners get the network's
    // live capacity plus their own proportional estimate. With no workers
    // connected and no availability history yet, the share and estimates are
    // zero — but the shape must be present and correctly typed.
    let capacity = status["capacity"].as_object().expect("scoped status carries capacity");
    let network = capacity["network"].as_object().expect("capacity.network block");
    for field in ["workers_online", "workers_available", "total_slots", "busy_slots", "available_slots"] {
        assert!(network[field].is_u64(), "capacity.network.{field} is a count");
    }
    assert!(network["total_tok_s"].is_number(), "capacity.network.total_tok_s is numeric");
    assert!(network["available_tok_s"].is_number(), "capacity.network.available_tok_s is numeric");
    let owner_cap = capacity["owner"].as_object().expect("capacity.owner estimate block");
    assert!(owner_cap["availability_score"].is_number());
    assert!(owner_cap["network_availability_total"].is_number());
    let share = owner_cap["share"].as_f64().expect("share is numeric");
    assert!((0.0..=1.0).contains(&share), "share stays within [0, 1]");
    assert_eq!(share, 0.0, "no availability history yet -> zero share");
    // Right-now share (Dec 22 2026): with nobody else requesting, the whole
    // idle capacity is available — 100% even before any score exists.
    let share_now = owner_cap["share_now"].as_f64().expect("share_now is numeric");
    assert_eq!(share_now, 1.0, "no active requesters -> full idle capacity");
    assert_eq!(owner_cap["active_requesters"].as_u64(), Some(0));
    assert_eq!(owner_cap["estimated_available_tok_s"].as_f64(), Some(0.0));
    assert_eq!(owner_cap["estimated_workers_available"].as_f64(), Some(0.0));
    assert_eq!(owner_cap["estimated_available_slots"].as_f64(), Some(0.0));

    // Network-right-now idle shares (Dec 20 2026): both percentages ride on
    // the network block. No workers/speed here => 0.
    assert_eq!(network["idle_tok_s_pct"].as_f64(), Some(0.0));
    assert_eq!(network["idle_slots_pct"].as_f64(), Some(0.0));

    // Uptime (Dec 20 2026): total eligible time vs the tenure-capped possible
    // time + percentage. No history yet => zeros, never missing or NaN.
    let uptime = status["contribution"]["uptime"].as_object().expect("contribution.uptime block");
    assert_eq!(uptime["up_secs"].as_f64(), Some(0.0));
    assert_eq!(uptime["possible_secs"].as_f64(), Some(0.0));
    assert_eq!(uptime["pct"].as_f64(), Some(0.0));

    // Alice cannot create a key for bob: scoped owners are blocked from
    // creating keys for anyone but themselves (Doug, Dec 16).
    let response = client.post(format!("{base}/api/keys"))
        .header("Cookie", &cookie)
        .json(&serde_json::json!({"owner": "bob", "label": "sneaky"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 403, "scoped owner cannot create keys for others");

    // Alice creates her own key (no owner field = self): allowed.
    let response = client.post(format!("{base}/api/keys"))
        .header("Cookie", &cookie)
        .json(&serde_json::json!({"label": "mys own"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 200);
    let key: Value = response.json().await.unwrap();
    assert_eq!(key["owner"], "alice", "scoped owner keys are created for self");

    // Alice cannot create a key for bob via a second attempt with empty owner
    // (still forced to self) — and bob sees no alice keys.
    let bob_cookie = owner_cookie(server.port, "bob", "bob-password-1").await;
    let bob_status: Value = client.get(format!("{base}/api/status"))
        .header("Cookie", &bob_cookie).send().await.unwrap().json().await.unwrap();
    let bob_keys = bob_status["keys"].as_array().cloned().unwrap_or_default();
    assert!(bob_keys.iter().all(|k| k["owner"] == "bob"),
        "bob sees only bob keys");

    // Alice cannot revoke bob's keys (none exist, but the gate must 403 on
    // any key not hers). Create a bob key as master first.
    let master = dashboard_cookie(server.port).await;
    let response = client.post(format!("{base}/api/keys"))
        .header("Cookie", &master)
        .json(&serde_json::json!({"owner": "bob", "label": "bobs-key"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 200);
    let bob_key: Value = response.json().await.unwrap();
    let bob_key_id = bob_key["key_id"].as_str().unwrap();
    let response = client.delete(format!("{base}/api/keys/{bob_key_id}"))
        .header("Cookie", &cookie).send().await.unwrap();
    assert_eq!(response.status(), 403, "alice cannot revoke bob's key");
    // ...but bob can revoke his own.
    let response = client.delete(format!("{base}/api/keys/{bob_key_id}"))
        .header("Cookie", &bob_cookie).send().await.unwrap();
    assert_eq!(response.status(), 200, "bob revokes his own key");

    // Scoped users cannot manage owners or workers.
    let response = client.post(format!("{base}/api/owners"))
        .header("Cookie", &cookie)
        .json(&serde_json::json!({"name": "mallory", "password": "mallory-password-1"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 401, "scoped users cannot create owners");
    let response = client.get(format!("{base}/api/status"))
        .header("Cookie", &cookie).send().await.unwrap();
    assert_eq!(response.status(), 200);

    // Master session still sees everything.
    let master_status: Value = client.get(format!("{base}/api/status"))
        .header("Cookie", &master).send().await.unwrap().json().await.unwrap();
    let owners = master_status["owners"].as_array().cloned().unwrap_or_default();
    assert_eq!(owners.len(), 2, "master sees all owners");
    assert!(!master_status["ledger"].is_null(), "master sees the ledger");

    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn owner_scoped_worker_pause() {
    // Dec 23 2026: non-admin owners can pause/unpause their OWN workers via
    // the dashboard toggle. Other owners' machines are 403 (and untouched),
    // unknown ids 404, no session 401 — and master sessions keep full
    // control of every worker.
    let server = start_server("owner-pause", &[
        ("alice", "alice-password-1"),
        ("bob", "bob-password-1"),
    ]).await;
    let base = format!("http://127.0.0.1:{}", server.port);
    let client = reqwest::Client::new();

    // One worker each for alice and bob, registered through the real WS
    // handshake so the core has live registry entries.
    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let bob_key = owner_api_key(server.port, "bob", "bob-password-1").await;
    let (a_tx, mut a_rx) = mpsc::channel::<()>(1);
    let (b_tx, mut b_rx) = mpsc::channel::<()>(1);
    tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        alice_key.clone(), "alice".to_string(), "alice-gpu".to_string(),
        vec!["pause-model".to_string()], HashMap::new(),
        "alice reply".to_string(), a_tx));
    tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        bob_key.clone(), "bob".to_string(), "bob-gpu".to_string(),
        vec!["pause-model".to_string()], HashMap::new(),
        "bob reply".to_string(), b_tx));
    a_rx.recv().await.unwrap();
    b_rx.recv().await.unwrap();

    let alice_cookie = owner_cookie(server.port, "alice", "alice-password-1").await;

    // Worker ids from alice's scoped status: her machine in own_workers,
    // bob's in other_workers.
    let status: Value = client.get(format!("{base}/api/status"))
        .header("Cookie", &alice_cookie).send().await.unwrap().json().await.unwrap();
    let find = |list: &str, name: &str| -> String {
        status[list].as_array().unwrap().iter()
            .find(|w| w["name"] == name).expect("worker listed in scoped status")
            ["id"].as_str().unwrap().to_string()
    };
    let alice_worker = find("own_workers", "alice-gpu");
    let bob_worker = find("other_workers", "bob-gpu");

    // Alice pauses her own worker.
    let response = client.post(format!("{base}/api/workers/{alice_worker}/toggle"))
        .header("Cookie", &alice_cookie).send().await.unwrap();
    assert_eq!(response.status(), 200, "owner pauses her own worker");
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["ok"], true);
    assert_eq!(body["paused"], true, "first toggle pauses");

    // The paused state is visible in her scoped status.
    let status: Value = client.get(format!("{base}/api/status"))
        .header("Cookie", &alice_cookie).send().await.unwrap().json().await.unwrap();
    let row = status["own_workers"].as_array().unwrap().iter()
        .find(|w| w["id"] == alice_worker.as_str()).unwrap();
    assert_eq!(row["paused"], true, "paused state visible to the owner");

    // Alice cannot pause bob's worker — 403, and the state must not flip
    // (the toggle endpoint flips a boolean, so a leaky gate would take
    // bob's machine offline, not just fail the request).
    let response = client.post(format!("{base}/api/workers/{bob_worker}/toggle"))
        .header("Cookie", &alice_cookie).send().await.unwrap();
    assert_eq!(response.status(), 403, "cross-owner pause is forbidden");
    let status: Value = client.get(format!("{base}/api/status"))
        .header("Cookie", &alice_cookie).send().await.unwrap().json().await.unwrap();
    let row = status["other_workers"].as_array().unwrap().iter()
        .find(|w| w["id"] == bob_worker.as_str()).unwrap();
    assert_eq!(row["paused"], false, "forbidden toggle must not change any state");

    // No session => 401; unknown worker id => 404 (both roles).
    let response = client.post(format!("{base}/api/workers/{alice_worker}/toggle"))
        .send().await.unwrap();
    assert_eq!(response.status(), 401, "unauthenticated toggle is rejected");
    let response = client.post(format!("{base}/api/workers/no-such-worker/toggle"))
        .header("Cookie", &alice_cookie).send().await.unwrap();
    assert_eq!(response.status(), 404, "unknown worker id 404s for scoped owners");

    // Alice un-pauses: second toggle flips back (and resets the ladder).
    let response = client.post(format!("{base}/api/workers/{alice_worker}/toggle"))
        .header("Cookie", &alice_cookie).send().await.unwrap();
    assert_eq!(response.status(), 200);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["paused"], false, "second toggle un-pauses");

    // Master session keeps full control of anyone's worker.
    let master = dashboard_cookie(server.port).await;
    let response = client.post(format!("{base}/api/workers/{bob_worker}/toggle"))
        .header("Cookie", &master).send().await.unwrap();
    assert_eq!(response.status(), 200, "master toggles any worker");
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["paused"], true);
    let response = client.post(format!("{base}/api/workers/{bob_worker}/toggle"))
        .header("Cookie", &master).send().await.unwrap();
    assert_eq!(response.status(), 200, "master restores bob's worker");
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["paused"], false);

    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn admin_owner_controls_all_workers() {
    // Dec 23 2026: owners listed in RELAY_ADMIN_OWNERS keep full pause
    // control over every worker — same power as master sessions, only a
    // scoped owner (role "user") is limited to her own machines.
    let server = start_server_with_admins("admin-owner-pause",
        &[("alice", "alice-password-1"), ("carol", "carol-password-1")],
        &["carol"]).await;
    let base = format!("http://127.0.0.1:{}", server.port);
    let client = reqwest::Client::new();

    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (a_tx, mut a_rx) = mpsc::channel::<()>(1);
    tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port),
        alice_key.clone(), "alice".to_string(), "alice-gpu".to_string(),
        vec!["pause-model".to_string()], HashMap::new(),
        "alice reply".to_string(), a_tx));
    a_rx.recv().await.unwrap();

    // Carol is an admin owner: her session reports role "admin".
    let carol_cookie = owner_cookie(server.port, "carol", "carol-password-1").await;
    let me: Value = client.get(format!("{base}/api/me"))
        .header("Cookie", &carol_cookie).send().await.unwrap().json().await.unwrap();
    assert_eq!(me["role"], "admin", "RELAY_ADMIN_OWNERS member logs in as admin");

    // She can pause and restore alice's worker.
    let status: Value = client.get(format!("{base}/api/status"))
        .header("Cookie", &carol_cookie).send().await.unwrap().json().await.unwrap();
    let alice_worker = status["workers"].as_array().unwrap().iter()
        .find(|w| w["name"] == "alice-gpu").expect("worker listed")
        ["id"].as_str().unwrap().to_string();
    let response = client.post(format!("{base}/api/workers/{alice_worker}/toggle"))
        .header("Cookie", &carol_cookie).send().await.unwrap();
    assert_eq!(response.status(), 200, "admin owner toggles any worker");
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["paused"], true);
    let response = client.post(format!("{base}/api/workers/{alice_worker}/toggle"))
        .header("Cookie", &carol_cookie).send().await.unwrap();
    assert_eq!(response.status(), 200);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["paused"], false);

    let _ = std::fs::remove_file(&server.path);
}

/// T9: resetting a worker's stats and setting the cooldown are admin
/// actions. Signed out, or signed in as a plain owner, both are refused
/// with 401 and change nothing; an admin session resets the stats, sets
/// the cooldown, and gets a 404 for an unknown worker and a 400 for a
/// cooldown out of range, which also leaves the setting alone.
#[tokio::test]
async fn worker_reset_stats_and_cooldown_are_admin_actions() {
    let server = start_server("reset-and-cooldown", &[("alice", "alice-password-1")]).await;
    let base = format!("http://127.0.0.1:{}", server.port);
    let client = reqwest::Client::new();
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (ready_tx, mut ready_rx) = mpsc::channel(1);
    let worker = tokio::spawn(fake_worker(format!("ws://127.0.0.1:{}/worker", server.port),
        key.clone(), "alice".to_string(), "alice-stats".to_string(),
        vec!["stats-model".to_string()], HashMap::new(), "ok".to_string(), ready_tx));
    ready_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;
    assert_eq!(chat_completion(server.port, &key, "stats-model").await["choices"][0]
        ["message"]["content"], "ok");
    let id = worker_id(&server, "alice-stats");
    let jobs = || worker_status(&server, "alice-stats")["cache"]["jobs"].as_u64().unwrap();
    assert_eq!(jobs(), 1, "the chat job is counted");

    let reset = |cookie: Option<String>| {
        let mut request = client.post(format!("{base}/api/workers/{id}/reset-stats"));
        if let Some(cookie) = cookie { request = request.header("Cookie", cookie); }
        request.send()
    };
    let cooldown = |cookie: Option<String>, body: Value| {
        let mut request = client.post(format!("{base}/api/settings/cooldown")).json(&body);
        if let Some(cookie) = cookie { request = request.header("Cookie", cookie); }
        request.send()
    };
    let minutes = || server.core.status()["cooldown_minutes"].as_u64().unwrap();
    let default_minutes = minutes();
    assert_ne!(default_minutes, 30, "the test sets a value that is not the default");

    let owner = owner_cookie(server.port, "alice", "alice-password-1").await;
    for (who, cookie) in [("signed out", None), ("a plain owner", Some(owner))] {
        assert_eq!(reset(cookie.clone()).await.unwrap().status(), 401, "{who}: reset-stats");
        assert_eq!(cooldown(cookie, serde_json::json!({ "minutes": 30 })).await.unwrap().status(),
            401, "{who}: cooldown");
        assert_eq!(jobs(), 1, "{who}: the stats are untouched");
        assert_eq!(minutes(), default_minutes, "{who}: the cooldown is untouched");
    }

    let admin = Some(dashboard_cookie(server.port).await);
    assert_eq!(reset(admin.clone()).await.unwrap().status(), 200);
    assert_eq!(jobs(), 0, "an admin reset clears the stats");
    let unknown = client.post(format!("{base}/api/workers/no-such-worker/reset-stats"))
        .header("Cookie", admin.clone().unwrap()).send().await.unwrap();
    assert_eq!(unknown.status(), 404);

    let set = cooldown(admin.clone(), serde_json::json!({ "minutes": 30 })).await.unwrap();
    assert_eq!(set.status(), 200);
    assert_eq!(set.json::<Value>().await.unwrap()["cooldown_minutes"], 30);
    assert_eq!(minutes(), 30);
    for body in [serde_json::json!({ "minutes": 1441 }), serde_json::json!({ "minutes": -1 }),
                 serde_json::json!({})] {
        let refused = cooldown(admin.clone(), body.clone()).await.unwrap();
        assert_eq!(refused.status(), 400, "{body}");
        assert_eq!(minutes(), 30, "{body} leaves the cooldown alone");
    }

    worker.abort();
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn master_password_works_from_owner_login_form() {
    // Dec 20 2026: the "Master password" tab was removed from the login
    // screen. The shared dashboard password must log in through the normal
    // email+password form with ANY email, as a full admin session (Doug).
    let server = start_server("master-form", &[("alice", "alice-password-1")]).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", server.port);

    // Unregistered email + dashboard password => admin session.
    let response = client.post(format!("{base}/api/login-owner"))
        .json(&serde_json::json!({
            "email": "whoever@nowhere.test",
            "password": "dashboard-password-123",
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 200, "dashboard password logs in via owner form");
    let cookie = response.headers().get("set-cookie").and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .unwrap_or("").to_string();
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["role"], "admin");
    let me: Value = client.get(format!("{base}/api/me"))
        .header("Cookie", &cookie).send().await.unwrap().json().await.unwrap();
    assert_eq!(me["role"], "admin");
    assert_eq!(me["session"], "master");

    // The admin cookie gets the full admin view (owner list + ledger).
    let status: Value = client.get(format!("{base}/api/status"))
        .header("Cookie", &cookie).send().await.unwrap().json().await.unwrap();
    assert_eq!(status["owners"].as_array().map(|a| a.len()), Some(1));
    assert!(!status["ledger"].is_null());

    // Wrong password still fails even with a known email.
    let response = client.post(format!("{base}/api/login-owner"))
        .json(&serde_json::json!({
            "email": "alice@example.com",
            "password": "wrong-password",
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 401);

    // Alice's own password still logs her in as a scoped user.
    let alice_cookie = owner_cookie(server.port, "alice", "alice-password-1").await;
    let me: Value = client.get(format!("{base}/api/me"))
        .header("Cookie", &alice_cookie).send().await.unwrap().json().await.unwrap();
    assert_eq!(me["role"], "user");

    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn unverified_login_and_resend_errors_use_the_standard_error_shape() {
    // The dashboard reads error.message. These answers used to send a bare
    // string in "error", so the page showed "Request failed (403)." instead
    // of the reason.
    let server = start_server("unverified-login", &[]).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", server.port);
    let response = client.post(format!("{base}/api/signup"))
        .json(&serde_json::json!({"email": "new@example.com", "password": "new-password-123"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 200);

    // Signing in before the email is verified.
    let response = client.post(format!("{base}/api/login-owner"))
        .json(&serde_json::json!({"email": "new@example.com", "password": "new-password-123"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 403);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], "email_not_verified");
    assert!(body["error"]["message"].as_str().unwrap_or("").starts_with("Please verify your email first"),
        "403 carries the reason in error.message: {body}");

    // This test hub has no mail set up, so a resend cannot be sent.
    let response = client.post(format!("{base}/api/resend-verification"))
        .json(&serde_json::json!({"email": "new@example.com"}))
        .send().await.unwrap();
    assert_eq!(response.status(), 503);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], "mail_not_configured");
    assert_eq!(body["error"]["message"], "Email sending is not configured on this server.");

    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn admin_owner_sees_network_but_user_does_not() {
    // alice is an admin owner (RELAY_ADMIN_OWNERS), bob is a plain user.
    let path = temp_path("admin-owners");
    let registry = Arc::new(Registry::open(&path).unwrap());
    // Signup flow (email + verify) so email-based login works, matching
    // start_server's setup.
    for (name, password) in [("alice", "alice-password-1"), ("bob", "bob-password-1")] {
        let (owner, token, _code) = registry.signup(&format!("{name}@example.com"), password).unwrap();
        assert_eq!(owner.name, name);
        registry.verify_email(&token).unwrap();
    }
    let keys = Arc::new(relay::keys::KeyRegistry::open(temp_path("admin-keys")).unwrap());
    let usage = Arc::new(relay::usage::UsageStore::open(temp_path("admin-usage")).unwrap());
    let ledger = Arc::new(relay::ledger::LedgerStore::open(temp_path("admin-ledger")).unwrap());
    let exchange = Arc::new(relay::exchange::ExchangeStore::open(temp_path("admin-exchange")).unwrap());
    let availability = Arc::new(relay::availability::AvailabilityStore::open(temp_path("admin-availability")).unwrap());
    let abuse = Arc::new(relay::abuse::AbuseMonitor::open(temp_path("admin-abuse")).unwrap());
    let state = AppState::new(
        RelayCore::new(usage.clone(), ledger.clone(), exchange, availability, abuse,
                       Arc::new(relay::worker_state::WorkerStateStore::in_memory()), mpsc::unbounded_channel().0, 2),
        registry, keys, usage, ledger,
        Arc::new(relay::releases::ReleaseStore::open(temp_releases_dir("admin")).unwrap()),
        Arc::new(relay::comms::CommsStore::new(500, 8192, None)),
        Config {
            dashboard_password: "dashboard-password-123".to_string(),
            api_token: None,
            admin_owners: vec!["alice".to_string()],
            public_url: "http://127.0.0.1".to_string(),
        },
        None,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, build_router(state)).await.unwrap();
    });
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");

    let alice_cookie = owner_cookie(port, "alice", "alice-password-1").await;
    let bob_cookie = owner_cookie(port, "bob", "bob-password-1").await;

    // alice: admin role, sees owners + ledger.
    let me: Value = client.get(format!("{base}/api/me"))
        .header("Cookie", &alice_cookie).send().await.unwrap().json().await.unwrap();
    assert_eq!(me["role"], "admin");
    let status: Value = client.get(format!("{base}/api/status"))
        .header("Cookie", &alice_cookie).send().await.unwrap().json().await.unwrap();
    assert!(!status["ledger"].is_null(), "admin owners see the ledger");
    assert_eq!(status["owners"].as_array().map(|a| a.len()), Some(2));

    // bob: user role, no owners, no ledger, but has my_stats.
    let me: Value = client.get(format!("{base}/api/me"))
        .header("Cookie", &bob_cookie).send().await.unwrap().json().await.unwrap();
    assert_eq!(me["role"], "user");
    let status: Value = client.get(format!("{base}/api/status"))
        .header("Cookie", &bob_cookie).send().await.unwrap().json().await.unwrap();
    assert!(status["ledger"].is_null());
    assert!(status["my_stats"]["owner"].as_str() == Some("bob"));

    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn worker_release_manifest_and_binary_serving() {
    let server = start_server("releases", &[]).await;
    let base = format!("http://127.0.0.1:{}", server.port);
    let client = reqwest::Client::new();

    // Empty releases directory: valid manifest with no targets.
    let manifest: Value = client.get(format!("{base}/api/worker-release"))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(manifest["targets"].as_array().map(|a| a.len()), Some(0));
    assert_eq!(manifest["schema"], 1);
    assert_eq!(manifest["protocol"], PROTOCOL);

    // Operator publishes a binary by dropping a file into the directory.
    let payload = b"\x7fELF fake relay-worker binary payload for release tests".to_vec();
    let name = "relay-worker-9.9.9-linux-x86_64";
    publish_release(&server.releases, name, &payload);
    publish_release(&server.releases, "relay-worker-9.9.9-windows-x86_64.exe", b"win-payload");
    publish_release(&server.releases, "notes.txt", b"not a release");
    // A file written a moment ago may still be mid-copy: it is neither
    // advertised nor served until it settles.
    std::fs::write(server.releases.join("relay-worker-10.0.0-linux-x86_64"), b"half").unwrap();

    let response = client.get(format!("{base}/api/worker-release")).send().await.unwrap();
    assert_eq!(response.status(), 200);
    let manifest: Value = response.json().await.unwrap();
    assert_eq!(manifest["latest"], "9.9.9");
    assert_eq!(manifest["protocol"], PROTOCOL);
    let targets = manifest["targets"].as_array().unwrap();
    assert_eq!(targets.len(), 2);
    let linux = targets.iter().find(|t| t["platform"] == "linux-x86_64").expect("linux target");
    assert_eq!(linux["version"], "9.9.9");
    assert_eq!(linux["sha256"], relay::releases::sha256_hex(&payload));
    assert_eq!(linux["url"], format!("/releases/{name}"));
    assert_eq!(linux["min_protocol"], PROTOCOL);
    let windows = targets.iter().find(|t| t["platform"] == "windows-x86_64").expect("windows target");
    assert_eq!(windows["url"], "/releases/relay-worker-9.9.9-windows-x86_64.exe");

    // Binary download returns the exact bytes with an octet-stream type.
    let response = client.get(format!("{base}/releases/{name}")).send().await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.headers().get(reqwest::header::CONTENT_TYPE).unwrap().to_str().unwrap(),
        "application/octet-stream"
    );
    assert_eq!(response.bytes().await.unwrap().as_ref(), payload.as_slice());

    // Files outside the release set are not servable (allowlist, not a
    // directory listing): unknown names, non-release files, traversal.
    for bad in ["nope", "notes.txt", "relay-worker-0.0.1-linux-x86_64", "relay-worker-10.0.0-linux-x86_64"] {
        let response = client.get(format!("{base}/releases/{bad}")).send().await.unwrap();
        assert_eq!(response.status(), 404, "{bad}");
    }
    let response = client.get(format!("{base}/releases/..%2Fnotes.txt")).send().await.unwrap();
    assert_eq!(response.status(), 404);
    let body = response.text().await.unwrap();
    assert!(!body.contains("not a release"));

    let _ = std::fs::remove_dir_all(&server.releases);
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn worker_version_reported_in_status() {
    let server = start_server("workerver", &[("alice", "alice-password-123")]).await;
    let key = owner_api_key(server.port, "alice", "alice-password-123").await;
    let (ready_tx, mut ready_rx) = mpsc::channel(1);
    let url = format!("ws://127.0.0.1:{}/worker", server.port);
    tokio::spawn(fake_worker(
        url, key, "alice".to_string(), "alice-node".to_string(),
        vec!["test-model".to_string()], HashMap::new(), "ok".to_string(), ready_tx,
    ));
    ready_rx.recv().await.unwrap();

    let cookie = dashboard_cookie(server.port).await;
    let client = reqwest::Client::new();
    let status: Value = client
        .get(format!("http://127.0.0.1:{}/api/status", server.port))
        .header("Cookie", &cookie)
        .send().await.unwrap().json().await.unwrap();
    let worker = status["workers"].as_array().unwrap().iter()
        .find(|w| w["name"] == "alice-node").expect("worker listed in status");
    assert_eq!(worker["version"], "0.7.0-test");

    let _ = std::fs::remove_file(&server.path);
}

// --- Earned-credit priority (design Dec 21 2026 §7) ----------------------

#[tokio::test]
async fn gate_passes_with_exchange_only_earned_credits() {
    // alice has NO own worker and no availability history: her only positive
    // store is the exchange balance. The unified gate (§5.4) passes via
    // earned_credits > 0 and she is served on bob's node.
    let server = start_server("gate-exchange", &[
        ("alice", "alice-password-1"), ("bob", "bob-password-1"),
    ]).await;
    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let bob_key = owner_api_key(server.port, "bob", "bob-password-1").await;
    let (ready_tx, mut ready_rx) = mpsc::channel(1);
    let worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), bob_key.clone(),
        "bob".to_string(), "bob-node".to_string(),
        vec!["test-model".to_string()], HashMap::new(), "from bob".to_string(), ready_tx,
    ));
    ready_rx.recv().await.unwrap();

    // Both stores zero, offline => 403 (the pinned rejection case).
    let (status, body) = chat_status(server.port, &alice_key, "test-model").await;
    assert_eq!(status, 403);
    assert_eq!(body["error"]["code"], "no_contribution_access");

    // Positive exchange balance alone satisfies the gate.
    server.exchange.record_exchange("alice", "bob", 1_000.0, "seed-alice");
    assert_eq!(server.ledger.owner("alice").map(|o| o.spendable()), None);
    let (status, body) = chat_status(server.port, &alice_key, "test-model").await;
    assert_eq!(status, 200, "exchange balance alone satisfies the gate");
    assert_eq!(body["choices"][0]["message"]["content"], "from bob");

    worker.abort();
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn gate_passes_with_contribution_only_earned_credits() {
    // alice's only positive store is contribution spendable (ledger); the
    // exchange balance stays zero. The unified gate passes via earned_credits.
    let server = start_server("gate-contribution", &[
        ("alice", "alice-password-1"), ("bob", "bob-password-1"),
    ]).await;
    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let bob_key = owner_api_key(server.port, "bob", "bob-password-1").await;
    let (ready_tx, mut ready_rx) = mpsc::channel(1);
    let worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), bob_key.clone(),
        "bob".to_string(), "bob-node".to_string(),
        vec!["test-model".to_string()], HashMap::new(), "from bob".to_string(), ready_tx,
    ));
    ready_rx.recv().await.unwrap();
    server.ledger.credit_owner_for_test("alice", 5_000.0);
    assert!(server.exchange.balance("alice").abs() < 1e-9, "exchange store is zero");

    let (status, body) = chat_status(server.port, &alice_key, "test-model").await;
    assert_eq!(status, 200, "contribution spendable alone satisfies the gate");
    assert_eq!(body["choices"][0]["message"]["content"], "from bob");

    worker.abort();
    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn contribution_json_collapses_to_single_earned_credits_number() {
    // Pinned §6.1 contract: owner_status.contribution = earned_credits +
    // earned_breakdown{exchange,contribution} + availability_score + online
    // (+ the Dec 20 uptime block); the old exchange{} object and
    // legacy_spendable are gone from the owner view. Admin contribution rows
    // carry ONE earned_credits field (+ breakdown) instead of the separate
    // exchange_balance / legacy_spendable fields.
    let server = start_server("earned-json", &[("alice", "alice-password-1")]).await;
    server.exchange.record_exchange("alice", "bob", 300.0, "seed-x");
    server.ledger.credit_owner_for_test("alice", 500.0);
    let contribution = server.ledger.owner("alice").unwrap().spendable();
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", server.port);

    let cookie = owner_cookie(server.port, "alice", "alice-password-1").await;
    let status: Value = client.get(format!("{base}/api/status"))
        .header("Cookie", &cookie).send().await.unwrap().json().await.unwrap();
    let card = status["contribution"].as_object().expect("owner contribution object");
    assert!(card.contains_key("earned_credits"), "earned_credits present");
    assert!(card.contains_key("earned_breakdown"), "earned_breakdown present");
    assert!(card.contains_key("availability_score"), "availability_score present");
    assert!(card.contains_key("online"), "online present");
    assert!(!card.contains_key("exchange"), "old exchange object dropped from owner view");
    assert!(!card.contains_key("legacy_spendable"), "legacy_spendable dropped from owner view");
    let earned = card["earned_credits"].as_f64().expect("earned_credits numeric");
    assert!((earned - (300.0 + contribution)).abs() < 1e-6, "earned={earned}");
    assert!((card["earned_breakdown"]["exchange"].as_f64().unwrap() - 300.0).abs() < 1e-9);
    assert!((card["earned_breakdown"]["contribution"].as_f64().unwrap() - contribution).abs() < 1e-9);
    // Dec 20 uptime fields and capacity panel stay intact.
    assert!(card["uptime"]["up_secs"].is_number());
    assert!(card["uptime"]["possible_secs"].is_number());
    assert!(card["uptime"]["pct"].is_number());
    assert!(status["capacity"]["network"]["idle_slots_pct"].is_number());

    // Admin view: contribution overview rows have ONE earned_credits column.
    let master = dashboard_cookie(server.port).await;
    let admin: Value = client.get(format!("{base}/api/status"))
        .header("Cookie", &master).send().await.unwrap().json().await.unwrap();
    let rows = admin["contribution"]["owners"].as_array().expect("admin contribution owners");
    let row = rows.iter().find(|row| row["owner"] == "alice").expect("alice row");
    assert!(row.get("exchange_balance").is_none(), "exchange_balance column dropped");
    assert!(row.get("legacy_spendable").is_none(), "legacy_spendable column dropped");
    let admin_earned = row["earned_credits"].as_f64().expect("earned_credits numeric");
    assert!((admin_earned - (300.0 + contribution)).abs() < 1e-6);
    assert!((row["earned_breakdown"]["exchange"].as_f64().unwrap() - 300.0).abs() < 1e-9);
    assert!((row["earned_breakdown"]["contribution"].as_f64().unwrap() - contribution).abs() < 1e-9);
    assert!(row["uptime_pct"].is_number(), "Dec 20 uptime column stays");
    assert!(admin["capacity"]["available_slots"].is_u64(), "capacity panel stays");

    let _ = std::fs::remove_file(&server.path);
}

#[tokio::test]
async fn earned_credit_holder_bumps_general_job_end_to_end() {
    // §5.2 over real HTTP + WS: bob's 1-slot node is busy with alice's
    // in-flight general request; carol (earned credits) arrives, the general
    // job is bumped (alice gets 503 "preempted"), and carol is served.
    let server = start_server("priority-bump", &[
        ("alice", "alice-password-1"),
        ("bob", "bob-password-1"),
        ("carol", "carol-password-1"),
    ]).await;
    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let bob_key = owner_api_key(server.port, "bob", "bob-password-1").await;
    let carol_key = owner_api_key(server.port, "carol", "carol-password-1").await;

    // bob's network node (1 slot) serves test-model. alice has a connected
    // node for a different model only: that exempts her from the access gate
    // while leaving her request to route onto bob's node. carol holds earned
    // credits (positive exchange balance).
    let (ready_tx, mut ready_rx) = mpsc::channel(1);
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel::<String>();
    tokio::spawn(bumpable_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), bob_key.clone(),
        "bob".to_string(), "bob-node".to_string(), 1, "test-model".to_string(),
        ready_tx, seen_tx,
    ));
    ready_rx.recv().await.unwrap();
    let (a_ready_tx, mut a_ready_rx) = mpsc::channel(1);
    let alice_worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), alice_key.clone(),
        "alice".to_string(), "alice-other".to_string(),
        vec!["other-model".to_string()], HashMap::new(), "ok".to_string(), a_ready_tx,
    ));
    a_ready_rx.recv().await.unwrap();
    server.exchange.record_exchange("carol", "bob", 5_000.0, "seed-carol");
    assert!(server.exchange.balance("carol") > 4_999.0);

    // alice (general class) starts a request that stays in flight on bob's node.
    let port = server.port;
    let alice_key_task = alice_key.clone();
    let held = tokio::spawn(async move {
        chat_status_with_content(port, &alice_key_task, "test-model", "hold").await
    });
    let job_id = tokio::time::timeout(std::time::Duration::from_secs(2), seen_rx.recv())
        .await.expect("job reaches worker").expect("job id");
    assert!(!job_id.is_empty());

    // carol (earned-credit holder) arrives: all slots busy with general work,
    // so the in-flight general job is bumped and carol is served.
    let (status, body) = chat_status_with_content(server.port, &carol_key, "test-model", "hi").await;
    assert_eq!(status, 200, "credit holder's request is served");
    assert_eq!(body["choices"][0]["message"]["content"], "served by bumpable");

    let (alice_status, alice_body) = tokio::time::timeout(
        std::time::Duration::from_secs(3), held,
    ).await.expect("bumped request returns").expect("join");
    assert_eq!(alice_status, 503, "the bumped general caller gets a retryable 503");
    assert_eq!(alice_body["error"]["code"], "preempted");

    alice_worker.abort();
    let _ = std::fs::remove_file(&server.path);
}

// --- Failover / headers-hold / comms capture (Dec 22 2026) ---------------

/// Fake worker whose REAL chat jobs always fail with WorkerFrame::Error
/// {reason: "stall"} — either immediately, or after sending a 200 Headers
/// frame but no chunk (`stall_after_headers`, the streaming prefill-death
/// case). Synthetic traffic is answered normally so registration-time
/// benchmarks and vision probes settle: probes get the text-only 400 (like
/// fake_worker), benchmarks get a plain completion. Cancel frames are
/// acknowledged with Cancelled so failover's slot release resolves.
#[allow(clippy::too_many_arguments)]
async fn stalling_worker(url: String, bearer: String, owner: String, name: String,
                         model: String, stall_after_headers: bool,
                         ready: mpsc::Sender<()>) {
    let mut request = url.into_client_request().unwrap();
    request.headers_mut().insert("Authorization",
        HeaderValue::from_str(&format!("Bearer {bearer}")).unwrap());
    let Ok((mut ws, _response)) = connect_async(request).await else { return };

    let register = WorkerFrame::Register {
        protocol: PROTOCOL, owner, name, slots: 2, models: vec![model],
        contexts: HashMap::new(), vision: HashMap::new(),
        version: Some("0.8.3-test".to_string()),
    };
    if ws.send(Message::text(serde_json::to_string(&register).unwrap())).await.is_err() {
        return;
    }
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                if let Ok(ServerFrame::Registered { .. }) = serde_json::from_str::<ServerFrame>(&text) {
                    break;
                }
            }
            Some(Ok(Message::Close(_))) | None => return,
            _ => {}
        }
    }
    let _ = ready.send(()).await;

    loop {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                let Ok(frame) = serde_json::from_str::<ServerFrame>(&text) else { continue };
                match frame {
                    ServerFrame::Job { id, body } => {
                        // Vision probe: image part + max_tokens 8 => text-only
                        // 400, same as the plain fake worker.
                        let max_tokens = body.get("max_tokens").and_then(Value::as_u64);
                        let is_probe = max_tokens == Some(8)
                            && body.get("messages").and_then(Value::as_array)
                                .is_some_and(|msgs| msgs.iter().any(|m| match m.get("content") {
                                    Some(Value::Array(parts)) => parts.iter().any(|p| {
                                        p.get("type").and_then(Value::as_str) == Some("image_url")
                                    }),
                                    _ => false,
                                }));
                        if is_probe {
                            let payload = serde_json::json!({
                                "error": { "message": "model does not support image inputs",
                                           "type": "invalid_request_error" }
                            });
                            let frames = [
                                WorkerFrame::Headers { id: id.clone(), status: 400,
                                    content_type: "application/json".to_string() },
                                WorkerFrame::Chunk { id: id.clone(),
                                    data: STANDARD.encode(payload.to_string().as_bytes()) },
                                WorkerFrame::End { id },
                            ];
                            for frame in frames {
                                if ws.send(Message::text(serde_json::to_string(&frame).unwrap()))
                                    .await.is_err() { return; }
                            }
                            continue;
                        }
                        // Benchmark probe (max_tokens: BENCHMARK_TOKENS): answer
                        // normally so registration-time traffic settles.
                        if max_tokens == Some(BENCHMARK_TOKENS as u64) {
                            for frame in completion_frames(&id, "ok") {
                                if ws.send(Message::text(serde_json::to_string(&frame).unwrap()))
                                    .await.is_err() { return; }
                            }
                            continue;
                        }
                        // Real chat job: die before any content byte. With
                        // headers-hold, even the Headers-sent variant leaves
                        // response_started false, so the relay can fail over.
                        if stall_after_headers {
                            let headers = WorkerFrame::Headers { id: id.clone(), status: 200,
                                content_type: "text/event-stream".to_string() };
                            if ws.send(Message::text(
                                serde_json::to_string(&headers).unwrap())).await.is_err() {
                                return;
                            }
                        }
                        let error = WorkerFrame::Error { id, reason: Some("stall".to_string()), reply: None };
                        if ws.send(Message::text(serde_json::to_string(&error).unwrap()))
                            .await.is_err() { return; }
                    }
                    ServerFrame::Cancel { id } => {
                        let cancelled = WorkerFrame::Cancelled { id };
                        if ws.send(Message::text(serde_json::to_string(&cancelled).unwrap()))
                            .await.is_err() { return;
                        }
                    }
                    _ => {}
                }
            }
            Some(Ok(Message::Ping(payload))) => {
                if ws.send(Message::Pong(payload)).await.is_err() { return; }
            }
            Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
            Some(Ok(_)) => {}
        }
    }
}

/// (a) A stalled first worker + healthy second worker: the caller gets the
/// full response (seamless failover), one failover consumed, both attempts
/// in the comms log, a hang failure on the stalled worker only, and NO
/// critical failure (the query recovered).
#[tokio::test]
async fn failover_seamless_when_first_worker_stalls() {
    let server = start_server("failover-stall", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (s_tx, mut s_rx) = mpsc::channel::<()>(1);
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    // "w1-stall" sorts before "w2-well" and both start with empty routing
    // records, so the first request deterministically lands on the stalled
    // worker; the healthy worker takes the reissue.
    let w1 = tokio::spawn(stalling_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-stall".to_string(), "failover-model".to_string(),
        false, s_tx));
    let w2 = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w2-well".to_string(),
        vec!["failover-model".to_string()], HashMap::new(),
        "healthy reply from w2".to_string(), h_tx));
    s_rx.recv().await.unwrap();
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 2).await;

    let (status, body) = chat_status(server.port, &key, "failover-model").await;
    assert_eq!(status, 200, "seamless failover: the caller sees a full response");
    assert_eq!(body["choices"][0]["message"]["content"], "healthy reply from w2");

    // Comms log: BOTH attempts, ordinals 1 and 2 — i.e. session.attempts
    // reached exactly 1 — the first dying "stall", the second "ok".
    let mut attempts: Vec<(u32, String)> = Vec::new();
    for _ in 0..100 {
        attempts = server.comms.snapshot(None).into_iter()
            .map(|entry| (entry.attempt, entry.outcome)).collect();
        if attempts.len() >= 2 { break; }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    attempts.sort_by_key(|(ordinal, _)| *ordinal);
    assert_eq!(attempts.len(), 2, "one comms entry per lease attempt: {attempts:?}");
    assert_eq!(attempts[0], (1, "stall".to_string()), "first attempt stalled: {attempts:?}");
    assert_eq!(attempts[1], (2, "ok".to_string()), "second attempt succeeded: {attempts:?}");

    // Hang failures: cumulative counter on the stalled worker only.
    let workers = server.core.status()["workers"].as_array().unwrap().clone();
    let hang = |name: &str| workers.iter().find(|w| w["name"] == name)
        .map(|w| w["hang_failures"].as_u64().unwrap_or(0)).unwrap_or(u64::MAX);
    assert_eq!(hang("w1-stall"), 1, "stalled worker carries one hang failure");
    assert_eq!(hang("w2-well"), 0, "healthy worker carries none");

    // The query recovered on attempt 2: no critical failure.
    let criticals = server.core.critical_payload();
    assert!(criticals.as_array().is_some_and(|list| list.is_empty()),
        "recovered query must not be critical: {criticals}");

    w1.abort();
    w2.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// (b) Both workers error the SAME query: the caller gets the error (502,
/// the last attempt's backend_error), every attempt is logged, and the
/// query becomes a critical failure listing BOTH workers.
#[tokio::test]
async fn both_workers_erroring_same_query_fails_and_becomes_critical() {
    let server = start_server("failover-critical", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (t1, mut r1) = mpsc::channel::<()>(1);
    let (t2, mut r2) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(stalling_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-stall".to_string(), "failover-model".to_string(),
        false, t1));
    let w2 = tokio::spawn(stalling_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w2-stall".to_string(), "failover-model".to_string(),
        false, t2));
    r1.recv().await.unwrap();
    r2.recv().await.unwrap();
    wait_for_free_workers(&server, 2).await;

    // The default budget allows 2 failovers, but each worker gets the
    // request at most once (HF-11): w1, then w2, then nobody untried is
    // left and the final error stands (502 backend_error).
    let (status, body) = chat_status(server.port, &key, "failover-model").await;
    assert_eq!(status, 502, "the caller eventually gets the error, got {status}");
    assert_eq!(body["error"]["code"], "backend_error");

    // Every failed attempt is in the comms log, on both workers.
    for _ in 0..100 {
        if server.comms.snapshot(None).len() >= 2 { break; }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    // Give a stray third attempt time to show up before counting.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let entries = server.comms.snapshot(None);
    assert_eq!(entries.len(), 2, "one attempt per worker: {entries:?}");
    let names: std::collections::HashSet<String> =
        entries.iter().map(|entry| entry.worker.clone()).collect();
    assert!(names.contains("w1-stall") && names.contains("w2-stall"),
        "both workers appear in the attempt log: {entries:?}");

    // The query signature became critical, with both workers in its
    // attempt list.
    let criticals = server.core.critical_payload().as_array().cloned().unwrap_or_default();
    assert_eq!(criticals.len(), 1, "exactly one critical query: {criticals:?}");
    let attempts = criticals[0]["attempts"].as_array().cloned().unwrap_or_default();
    assert!(attempts.len() >= 2, "the query failed on 2+ attempts: {attempts:?}");
    let attempt_workers: std::collections::HashSet<String> = attempts.iter()
        .map(|a| a["worker"].as_str().unwrap_or("").to_string()).collect();
    assert!(attempt_workers.contains("w1-stall") && attempt_workers.contains("w2-stall"),
        "both workers listed in the critical failure: {attempts:?}");

    // Both workers carry hang failures from this query.
    let workers = server.core.status()["workers"].as_array().unwrap().clone();
    let hang = |name: &str| workers.iter().find(|w| w["name"] == name)
        .map(|w| w["hang_failures"].as_u64().unwrap_or(0)).unwrap_or(u64::MAX);
    assert_eq!(hang("w1-stall"), 1, "w1 got the request once, not twice");
    assert_eq!(hang("w2-stall"), 1, "w2 got the request once");
    let strikes = |name: &str| workers.iter().find(|w| w["name"] == name)
        .map(|w| w["failures"].as_u64().unwrap_or(0)).unwrap_or(u64::MAX);
    assert_eq!(strikes("w1-stall"), 1, "one strike on w1 for one client request");

    w1.abort();
    w2.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// (c) Streaming job whose first worker sends Headers and then dies before
/// any chunk: headers-hold kept the response un-started, so the failover
/// still fires and the client gets a 200 with the full body from the second
/// worker.
#[tokio::test]
async fn streaming_stall_before_first_chunk_fails_over() {
    let server = start_server("failover-stream", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (s_tx, mut s_rx) = mpsc::channel::<()>(1);
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(stalling_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-stall".to_string(), "failover-model".to_string(),
        true, s_tx));
    let w2 = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w2-well".to_string(),
        vec!["failover-model".to_string()], HashMap::new(),
        "streamed-ok".to_string(), h_tx));
    s_rx.recv().await.unwrap();
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 2).await;

    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .json(&serde_json::json!({
            "model": "failover-model",
            "messages": [{ "role": "user", "content": "hi" }],
            "stream": true,
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 200, "client still gets 200 + full body");
    let text = response.text().await.unwrap();
    assert!(text.contains("streamed-ok"), "the body came from the second worker: {text}");
    // Content-type from the replacement worker's headers.
    // (The stalled worker's text/event-stream headers were never delivered:
    // headers-hold discarded them with the dead lease.)

    // Both attempts logged; the first stalled even though it had sent 200
    // headers — stashed headers never counted as response-started.
    let mut attempts: Vec<(u32, String)> = Vec::new();
    for _ in 0..100 {
        attempts = server.comms.snapshot(None).into_iter()
            .map(|entry| (entry.attempt, entry.outcome)).collect();
        if attempts.len() >= 2 { break; }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    attempts.sort_by_key(|(ordinal, _)| *ordinal);
    assert_eq!(attempts.len(), 2, "both attempts logged: {attempts:?}");
    assert_eq!(attempts[0], (1, "stall".to_string()));
    assert_eq!(attempts[1], (2, "ok".to_string()));

    w1.abort();
    w2.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// (d) A pinned job (X-Relay-Worker) on a failing worker does NOT fail
/// over: the error is delivered in place, exactly one attempt is logged.
#[tokio::test]
async fn pinned_job_on_failing_worker_errors_in_place() {
    let server = start_server("failover-pinned", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (s_tx, mut s_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(stalling_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-stall".to_string(), "failover-model".to_string(),
        false, s_tx));
    s_rx.recv().await.unwrap();

    // Resolve the worker id through the status API, then pin to it.
    let cookie = dashboard_cookie(server.port).await;
    let status: serde_json::Value = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{}/api/status", server.port))
        .header("Cookie", &cookie).send().await.unwrap().json().await.unwrap();
    let worker_id = status["workers"].as_array().unwrap().iter()
        .find(|w| w["name"] == "w1-stall").expect("stalling worker listed")["id"]
        .as_str().unwrap().to_string();

    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .header("X-Relay-Worker", &worker_id)
        .json(&serde_json::json!({
            "model": "failover-model",
            "messages": [{ "role": "user", "content": "hi" }],
            "stream": false,
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 502, "pinned job fails in place, no failover");
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], "backend_error");

    // Exactly one attempt, one hang failure — no reissue was attempted.
    let mut entries = Vec::new();
    for _ in 0..50 {
        entries = server.comms.snapshot(None);
        if !entries.is_empty() { break; }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(entries.len(), 1, "one attempt only: {entries:?}");
    assert_eq!(entries[0].attempt, 1);
    assert_eq!(entries[0].outcome, "stall");
    assert_eq!(entries[0].worker, "w1-stall");
    let workers = server.core.status()["workers"].as_array().unwrap().clone();
    let hang = workers.iter().find(|w| w["name"] == "w1-stall")
        .map(|w| w["hang_failures"].as_u64().unwrap_or(0)).unwrap_or(u64::MAX);
    assert_eq!(hang, 1, "the pinned failing attempt still counts as a hang");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// Unit: Headers-hold — a Headers frame alone never starts the response;
/// the first valid Chunk releases the stashed Headers immediately before
/// it, in order; the terminal comms entry is emitted exactly once.
#[tokio::test]
async fn headers_hold_stashes_headers_until_first_chunk() {
    use relay::scheduling::{Downstream, JobKind, Session, WorkerState};
    let (comms_tx, mut comms_rx) = mpsc::unbounded_channel::<relay::comms::CommsEntry>();
    let core = RelayCore::new(
        Arc::new(relay::usage::UsageStore::open(temp_path("hh-usage")).unwrap()),
        Arc::new(relay::ledger::LedgerStore::open(temp_path("hh-ledger")).unwrap()),
        Arc::new(relay::exchange::ExchangeStore::open(temp_path("hh-exchange")).unwrap()),
        Arc::new(relay::availability::AvailabilityStore::open(temp_path("hh-avail")).unwrap()),
        Arc::new(relay::abuse::AbuseMonitor::open(temp_path("hh-abuse")).unwrap()),
        Arc::new(relay::worker_state::WorkerStateStore::in_memory()),
        comms_tx, 2);
    let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel::<ServerFrame>();
    let worker = core.attach(WorkerState::new(
        "w1".to_string(), "alice".to_string(), 1,
        vec!["m".to_string()], HashMap::new(), HashMap::new(), cmd_tx)).unwrap();
    let (session, mut rx) = Session::new(
        Some("alice".to_string()), None, 0, "fast".to_string(), None, false,
        "m".to_string(),
        serde_json::json!({"messages": [{"role": "user", "content": "hi"}]}),
        JobKind::Chat);
    let lease = core.reserve(session.clone(), false, std::time::Duration::from_millis(200), None)
        .await.expect("lease granted");

    // Headers alone: stashed, response NOT started, nothing downstream.
    core.route(&worker.id, WorkerFrame::Headers { id: lease.id.clone(), status: 200,
        content_type: "application/json".to_string() }).await;
    assert!(!session.response_started.load(std::sync::atomic::Ordering::Relaxed),
        "a Headers frame alone must not start the response");
    assert!(rx.try_recv().is_err(), "nothing is forwarded while headers are held");
    assert!(lease.has_headers.load(std::sync::atomic::Ordering::Relaxed),
        "has_headers still marks a deliverable terminal End");

    // First chunk: the stashed headers precede it, in order.
    core.route(&worker.id, WorkerFrame::Chunk { id: lease.id.clone(),
        data: STANDARD.encode(b"hello") }).await;
    match rx.recv().await {
        Some(Downstream::Headers { status, content_type }) => {
            assert_eq!(status, 200);
            assert_eq!(content_type, "application/json");
        }
        other => panic!("stashed headers must precede the first chunk, got {other:?}"),
    }
    match rx.recv().await {
        Some(Downstream::Chunk(bytes)) => assert_eq!(bytes, b"hello".to_vec()),
        other => panic!("the chunk must follow the headers, got {other:?}"),
    }
    assert!(session.response_started.load(std::sync::atomic::Ordering::Relaxed),
        "the first content byte starts the response");

    // End completes the lease; exactly one comms entry: attempt 1, "ok".
    core.route(&worker.id, WorkerFrame::End { id: lease.id.clone() }).await;
    assert!(matches!(rx.recv().await, Some(Downstream::End)));
    let entry = tokio::time::timeout(std::time::Duration::from_secs(2), comms_rx.recv()).await
        .expect("comms entry emitted").expect("entry");
    assert_eq!(entry.outcome, "ok");
    assert_eq!(entry.attempt, 1);
    assert_eq!(entry.worker, "w1");
    assert_eq!(entry.worker_id, worker.id);
    assert_eq!(entry.caller.as_deref(), Some("alice"));
    assert!(entry.request.contains("hi"), "request excerpt carries the query");
    assert!(entry.reply.contains("hello"), "reply excerpt carries the response");
    assert!(comms_rx.try_recv().is_err(), "exactly one entry per lease attempt");

    for tag in ["hh-usage", "hh-ledger", "hh-exchange", "hh-avail", "hh-abuse"] {
        let _ = std::fs::remove_file(temp_path(tag));
    }
}

/// Unit: the session signature is stable for identical queries and
/// discriminates on cache key, model, and content.
#[test]
fn session_sig_is_stable_and_discriminates() {
    use relay::scheduling::{JobKind, Session};
    let body = serde_json::json!({"model": "m",
        "messages": [{"role": "user", "content": "same query"}]});
    let make = |cache_key: Option<String>, body: serde_json::Value| {
        let (session, _rx) = Session::new(
            None, None, 0, "fast".to_string(), cache_key, false,
            "m".to_string(), body, JobKind::Chat);
        session
    };
    let make_model = |model: String, body: serde_json::Value| {
        let (session, _rx) = Session::new(
            None, None, 0, "fast".to_string(), None, false,
            model, body, JobKind::Chat);
        session
    };
    let a = make(Some("key1".into()), body.clone());
    let b = make(Some("key1".into()), body.clone());
    assert_eq!(a.sig, b.sig, "identical queries share a signature");
    assert_eq!(a.request_text, b.request_text);
    // A failover reissue carries the SAME session — same sig by construction.
    assert_ne!(make(Some("key2".into()), body.clone()).sig, a.sig,
        "cache key participates");
    // With a cache key, the sig IS the cache key (the relay's stable
    // "Client N" identity — the same conversation appends turns under one
    // key, so the tracker groups them). Content only participates when
    // there is no cache key to anchor on.
    let other = serde_json::json!({"model": "m",
        "messages": [{"role": "user", "content": "different query"}]});
    assert_eq!(make(Some("key1".into()), other.clone()).sig, a.sig,
        "same cache key groups the conversation");
    assert_ne!(make(None, other).sig, make(None, body.clone()).sig,
        "content participates when no cache key is present");
    assert_ne!(make_model("m2".into(), serde_json::json!({
        "messages": [{"role": "user", "content": "same query"}]})).sig,
        make(None, body.clone()).sig, "model participates without a cache key");
}
// --- comms endpoint + critical-payload gating (worktree wip/api; single
// appended block to minimize merge conflict) ---

#[tokio::test]
async fn comms_endpoint_admin_gate_and_no_critical_leakage() {
    let server = start_server("comms-gate", &[("alice", "alice-password-1")]).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", server.port);

    // Master (admin) session: 200 with the {entries, kept} shape.
    let cookie = dashboard_cookie(server.port).await;
    let response = client.get(format!("{base}/api/comms"))
        .header("Cookie", &cookie).send().await.unwrap();
    assert_eq!(response.status(), 200, "admin session reaches /api/comms");
    let body: Value = response.json().await.unwrap();
    assert!(body["entries"].is_array(), "response carries an entries array");
    assert!(body["kept"].is_u64(), "response carries kept");

    // Optional ?worker=<name> filter is accepted.
    let response = client.get(format!("{base}/api/comms?worker=gpu-a"))
        .header("Cookie", &cookie).send().await.unwrap();
    assert_eq!(response.status(), 200);
    let filtered: Value = response.json().await.unwrap();
    assert!(filtered["entries"].is_array());

    // The admin status payload DOES carry the critical field.
    let status: Value = client.get(format!("{base}/api/status"))
        .header("Cookie", &cookie).send().await.unwrap().json().await.unwrap();
    assert!(status.get("critical").is_some(), "admin status carries critical");

    // Non-admin owner session: the SAME admin-gate rejection the other
    // admin endpoints return (401 unauthorized), not a new shape.
    let alice_cookie = owner_cookie(server.port, "alice", "alice-password-1").await;
    let response = client.get(format!("{base}/api/comms"))
        .header("Cookie", &alice_cookie).send().await.unwrap();
    assert_eq!(response.status(), 401, "scoped owner is rejected from /api/comms");
    let rejected: Value = response.json().await.unwrap();
    assert_eq!(rejected["error"]["code"], "unauthorized");

    // Their scoped status payload leaks nothing new: no "critical" key and
    // no comms data anywhere in the serialized payload.
    let response = client.get(format!("{base}/api/status"))
        .header("Cookie", &alice_cookie).send().await.unwrap();
    assert_eq!(response.status(), 200);
    let text = response.text().await.unwrap();
    assert!(!text.contains("\"critical\""), "owner status has no critical field");
    assert!(!text.contains("comms"), "owner status has no comms data");

    let _ = std::fs::remove_file(&server.path);
}

// --- close_worker must terminate the worker's socket (Dec 22 2026) ------

/// Fake worker that registers, then goes link-alive-but-unresponsive: it
/// keeps reading (protocol pings are auto-answered by tungstenite) but never
/// answers Jobs and never acks Cancels — the field shape of the wedged
/// DougieProArt worker that became a connected-but-ignored zombie.
async fn zombie_worker(url: String, bearer: String, owner: String, name: String,
                       ready: mpsc::Sender<()>, closed: mpsc::Sender<()>) {
    let mut request = url.into_client_request().unwrap();
    request.headers_mut().insert("Authorization",
        HeaderValue::from_str(&format!("Bearer {bearer}")).unwrap());
    let Ok((mut ws, _response)) = connect_async(request).await else { return };
    let register = WorkerFrame::Register { protocol: PROTOCOL, owner, name, slots: 1,
        models: vec!["zombie-model".to_string()], contexts: HashMap::new(),
        vision: HashMap::new(), version: Some("0.8.5-test".to_string()) };
    if ws.send(Message::text(serde_json::to_string(&register).unwrap())).await.is_err() {
        return;
    }
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                if let Ok(ServerFrame::Registered { .. }) = serde_json::from_str::<ServerFrame>(&text) {
                    break;
                }
            }
            Some(Ok(Message::Close(_))) | None => return,
            _ => {}
        }
    }
    let _ = ready.send(()).await;
    // Link-alive but unresponsive: read everything, answer nothing.
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(_))) => {}
            Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
            Some(Ok(_)) => {}
        }
    }
    let _ = closed.send(()).await;
}

/// Regression (field incident: DougieProArt-Strata, Dec 22 2026):
/// `close_worker` must TERMINATE the worker's WebSocket, not merely drop
/// it from routing. Before the fix the relay's connection loop kept
/// answering the closed worker's pings forever, so the link never died and
/// the worker never re-registered — a connected-but-ignored zombie for
/// 45+ minutes. The socket must close within the relay's own 25s ping
/// cadence (well under the 75s ping-stall that would mask the bug).
#[tokio::test]
async fn closing_a_worker_terminates_its_socket() {
    let server = start_server("close-zombie", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let (closed_tx, mut closed_rx) = mpsc::channel::<()>(1);
    let w = tokio::spawn(zombie_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "zombie-worker".to_string(), ready_tx, closed_tx));
    ready_rx.recv().await.unwrap();

    let workers = server.core.status()["workers"].as_array().unwrap().clone();
    let id = workers.iter().find(|w| w["name"] == "zombie-worker")
        .map(|w| w["id"].as_str().unwrap().to_string())
        .expect("worker registered");
    assert!(server.core.close_worker_by_id(&id), "worker id found and closed");

    tokio::time::timeout(std::time::Duration::from_secs(35), closed_rx.recv()).await
        .expect("worker socket terminated after close_worker")
        .unwrap();

    let workers = server.core.status()["workers"].as_array().unwrap().clone();
    assert!(workers.iter().all(|w| w["name"] != "zombie-worker"),
        "worker is out of routing after close");
    w.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// Owner affinity (Feature 1) through the real HTTP path: after the machine
/// owner's request uses her own worker, a GUEST request routes to a
/// DIFFERENT worker even though the owner's worker still has a free slot
/// and is the guest's warm choice. A 4-second window on this server only
/// lets the expiry be exercised too.
#[tokio::test]
async fn owner_affinity_routes_guests_off_the_owner_warmed_worker() {
    let server = start_server("owner-affinity", &[
        ("alice", "alice-password-1"),
        ("bob", "bob-password-1"),
        ("carol", "carol-password-1"),
    ]).await;
    server.core.set_owner_affinity_ms(4_000);
    // bob draws on network capacity (seeded credits, no own worker).
    server.exchange.record_exchange("bob", "alice", 5_000.0, "seed-aff-bob");
    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let bob_key = owner_api_key(server.port, "bob", "bob-password-1").await;
    let carol_key = owner_api_key(server.port, "carol", "carol-password-1").await;

    // alice's 2-slot node answers "served by bumpable" and can hold jobs
    // ("hold" content); carol's idle node is the other aff-model worker.
    let (a_tx, mut a_rx) = mpsc::channel(1);
    let (seen_tx, _seen_rx) = mpsc::unbounded_channel::<String>();
    let alice_worker = tokio::spawn(bumpable_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), alice_key.clone(),
        "alice".to_string(), "aff-alice-w".to_string(), 2, "aff-model".to_string(),
        a_tx, seen_tx,
    ));
    a_rx.recv().await.unwrap();
    let (c_tx, mut c_rx) = mpsc::channel(1);
    let carol_worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), carol_key.clone(),
        "carol".to_string(), "aff-carol-w".to_string(),
        vec!["aff-model".to_string()], HashMap::new(), "carol-machine".to_string(), c_tx,
    ));
    c_rx.recv().await.unwrap();

    // Warm-up: bob's conversation lands on alice's node (name tie-break) and
    // its reply record makes alice's node the warm choice for follow-ups.
    let (status, body) = chat_status_with_content(server.port, &bob_key, "aff-model", "hi").await;
    assert_eq!(status, 200);
    assert_eq!(body["choices"][0]["message"]["content"], "served by bumpable");
    let (status, body) = chat_status_with_content(server.port, &bob_key, "aff-model", "hi").await;
    assert_eq!(status, 200);
    assert_eq!(body["choices"][0]["message"]["content"], "served by bumpable",
        "bob's conversation is warm on alice's node");

    // The machine owner starts a job that stays in flight on her node: the
    // affinity window opens (anchored at dispatch) while her second slot
    // stays free. Wait for the job to land (busy=1) and the window to open
    // (owner_last_request becomes non-null in the status JSON).
    let port = server.port;
    let alice_key_task = alice_key.clone();
    let held = tokio::spawn(async move {
        chat_status_with_content(port, &alice_key_task, "aff-model", "hold").await
    });
    let mut landed = false;
    for _ in 0..40 {
        let workers = server.core.status()["workers"].as_array().unwrap().clone();
        let alice_w = workers.iter().find(|w| w["name"] == "aff-alice-w")
            .expect("alice's worker listed");
        if alice_w["busy"].as_u64() == Some(1) && alice_w["owner_last_request"].is_u64() {
            landed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(landed, "owner job lands on her node and opens the affinity window");

    // bob (a guest on alice's node) is affinity-excluded: his request routes
    // to carol's node even though alice's node has a free, warmer slot.
    let (status, body) = chat_status_with_content(server.port, &bob_key, "aff-model", "hi").await;
    assert_eq!(status, 200, "the guest is served elsewhere");
    assert_eq!(body["choices"][0]["message"]["content"], "carol-machine",
        "the owner-warmed worker is affinity-excluded for guests");

    // Window expiry (4 seconds): once it passes, bob's
    // warm record pulls him back onto alice's node.
    tokio::time::sleep(std::time::Duration::from_millis(4300)).await;
    let (status, body) = chat_status_with_content(server.port, &bob_key, "aff-model", "hi").await;
    assert_eq!(status, 200);
    assert_eq!(body["choices"][0]["message"]["content"], "served by bumpable",
        "after the affinity window expires the warm node is eligible again");

    // alice's held job never completes; aborting the client abandons it.
    held.abort();
    alice_worker.abort();
    carol_worker.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// Preemption slot-hold (Feature 2) through the real HTTP path: an owner
/// request preempts a borrowed job on the owner's worker and the freed slot
/// goes to the owner, not to the guests parked waiting for it. Without the
/// hold, the woken waiters steal the slot, the owner pre-empts their jobs
/// in turn, and the freed capacity churns through the queue.
#[tokio::test]
async fn owner_preemption_gives_freed_slot_to_owner_not_waiters() {
    let server = start_server("preempt-hold-e2e", &[
        ("alice", "alice-password-1"),
        ("bob", "bob-password-1"),
        ("carol", "carol-password-1"),
        ("dave", "dave-password-1"),
        ("erin", "erin-password-1"),
    ]).await;
    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let bob_key = owner_api_key(server.port, "bob", "bob-password-1").await;
    let carol_key = owner_api_key(server.port, "carol", "carol-password-1").await;
    let dave_key = owner_api_key(server.port, "dave", "dave-password-1").await;
    let erin_key = owner_api_key(server.port, "erin", "erin-password-1").await;

    // bob's single-slot node is the contested machine.
    let (b_tx, mut b_rx) = mpsc::channel(1);
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel::<String>();
    let bob_worker = tokio::spawn(bumpable_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), bob_key.clone(),
        "bob".to_string(), "ph-bob-w".to_string(), 1, "ph-model".to_string(),
        b_tx, seen_tx,
    ));
    b_rx.recv().await.unwrap();
    // alice and the three guests each own a node on ANOTHER model: that
    // exempts them from the contribution gate without adding ph-model
    // capacity (same pattern as the bump e2e). The guests hold no credits,
    // so nothing but the owner's recall can preempt.
    let mut gate_exempt = Vec::new();
    for (key, owner, name) in [
        (alice_key.clone(), "alice".to_string(), "ph-alice-other".to_string()),
        (carol_key.clone(), "carol".to_string(), "ph-carol-other".to_string()),
        (dave_key.clone(), "dave".to_string(), "ph-dave-other".to_string()),
        (erin_key.clone(), "erin".to_string(), "ph-erin-other".to_string()),
    ] {
        let (tx, mut rx) = mpsc::channel(1);
        gate_exempt.push(tokio::spawn(fake_worker(
            format!("ws://127.0.0.1:{}/worker", server.port), key,
            owner, name, vec!["other-model".to_string()], HashMap::new(),
            "ok".to_string(), tx,
        )));
        rx.recv().await.unwrap();
    }

    // alice's borrowed job holds bob's only slot.
    let port = server.port;
    let alice_key_task = alice_key.clone();
    let held = tokio::spawn(async move {
        chat_status_with_content(port, &alice_key_task, "ph-model", "hold").await
    });
    let job = tokio::time::timeout(std::time::Duration::from_secs(2), seen_rx.recv()).await
        .expect("borrowed job reaches bob's node").expect("job id");
    assert!(!job.is_empty());
    // Three guests park, waiting for a ph-model slot.
    let mut guests = Vec::new();
    for key in [carol_key, dave_key, erin_key] {
        let port = server.port;
        guests.push(tokio::spawn(async move {
            chat_status_with_content(port, &key, "ph-model", "hi").await
        }));
    }
    wait_for_waiting(&server, 3).await;
    // bob (the machine owner) recalls his machine.
    let (status, body) = chat_status_with_content(server.port, &bob_key, "ph-model", "hi").await;
    assert_eq!(status, 200, "the owner's request is served after the recall");
    assert_eq!(body["choices"][0]["message"]["content"], "served by bumpable");
    // The freed slot went to the owner, not the parked guests: the next job
    // bob's node saw after alice's is bob's own.
    let next = tokio::time::timeout(std::time::Duration::from_secs(2), seen_rx.recv()).await
        .expect("bob's job reaches his node").expect("job id");
    assert_eq!(body["id"], format!("chatcmpl-{next}"),
        "a parked guest's job reached bob's node before bob's own");

    // The preempted caller gets the retryable 503 preempted.
    let (alice_status, alice_body) = tokio::time::timeout(
        std::time::Duration::from_secs(5), held,
    ).await.expect("preempted request returns").expect("join");
    assert_eq!(alice_status, 503);
    assert_eq!(alice_body["error"]["code"], "preempted");

    for guest in guests {
        guest.abort();
    }
    // Exactly one preemption (alice's job) — no chain through the guests.
    assert_eq!(server.core.status()["counts"]["preempts"].as_u64(), Some(1),
        "the recall preempted exactly one job");

    bob_worker.abort();
    for worker in gate_exempt {
        worker.abort();
    }
    let _ = std::fs::remove_file(&server.path);
}

/// Fake worker whose backend answers every real chat job with a fixed HTTP
/// error: Headers `status`, the `payload` body (split into CHUNK_SIZE
/// chunks, like relay-worker), then End. This is how relay-worker forwards
/// a backend error such as llama.cpp's "cudaMemGetInfo: out of memory" 400:
/// the status is passed through verbatim and the job ends with End, not
/// Error. Vision probes and the benchmark are answered normally so
/// registration settles. `jobs` counts the real chat jobs received.
#[allow(clippy::too_many_arguments)]
async fn http_error_worker(url: String, bearer: String, owner: String, name: String,
                           model: String, status: u16, payload: String,
                           jobs: Arc<std::sync::atomic::AtomicUsize>,
                           ready: mpsc::Sender<()>) {
    scripted_reply_worker(url, bearer, owner, name, model, status, payload,
        relay::protocol::CHUNK_SIZE, jobs, ready).await
}

/// Same as `http_error_worker`, but the reply body is sent in Chunk frames
/// of `piece` bytes. A `piece` of usize::MAX sends it as exactly one frame,
/// even when the body is empty, which is what relay-worker 0.8.7 and older
/// did for non-streaming replies.
#[allow(clippy::too_many_arguments)]
async fn scripted_reply_worker(url: String, bearer: String, owner: String, name: String,
                               model: String, status: u16, payload: String, piece: usize,
                               jobs: Arc<std::sync::atomic::AtomicUsize>,
                               ready: mpsc::Sender<()>) {
    let mut request = url.into_client_request().unwrap();
    request.headers_mut().insert("Authorization",
        HeaderValue::from_str(&format!("Bearer {bearer}")).unwrap());
    let Ok((mut ws, _response)) = connect_async(request).await else { return };
    let register = WorkerFrame::Register {
        protocol: PROTOCOL, owner, name, slots: 2, models: vec![model],
        contexts: HashMap::new(), vision: HashMap::new(),
        version: Some("0.8.3-test".to_string()),
    };
    if ws.send(Message::text(serde_json::to_string(&register).unwrap())).await.is_err() {
        return;
    }
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                if let Ok(ServerFrame::Registered { .. }) = serde_json::from_str::<ServerFrame>(&text) {
                    break;
                }
            }
            Some(Ok(Message::Close(_))) | None => return,
            _ => {}
        }
    }
    let _ = ready.send(()).await;
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                let Ok(frame) = serde_json::from_str::<ServerFrame>(&text) else { continue };
                let ServerFrame::Job { id, body } = frame else { continue };
                let max_tokens = body.get("max_tokens").and_then(Value::as_u64);
                let frames: Vec<WorkerFrame> = if max_tokens == Some(8) {
                    // Vision probe: text-only answer.
                    let probe = serde_json::json!({ "error": {
                        "message": "model does not support image inputs",
                        "type": "invalid_request_error" } });
                    vec![
                        WorkerFrame::Headers { id: id.clone(), status: 400,
                            content_type: "application/json".to_string() },
                        WorkerFrame::Chunk { id: id.clone(),
                            data: STANDARD.encode(probe.to_string().as_bytes()) },
                        WorkerFrame::End { id },
                    ]
                } else if max_tokens == Some(BENCHMARK_TOKENS as u64) {
                    completion_frames(&id, "ok")
                } else {
                    jobs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let mut frames = vec![WorkerFrame::Headers { id: id.clone(), status,
                        content_type: "application/json".to_string() }];
                    let parts: Vec<&[u8]> = if piece == usize::MAX {
                        vec![payload.as_bytes()]
                    } else {
                        payload.as_bytes().chunks(piece).collect()
                    };
                    for part in parts {
                        frames.push(WorkerFrame::Chunk { id: id.clone(),
                            data: STANDARD.encode(part) });
                    }
                    frames.push(WorkerFrame::End { id });
                    frames
                };
                for frame in frames {
                    if ws.send(Message::text(serde_json::to_string(&frame).unwrap()))
                        .await.is_err() { return; }
                }
            }
            Some(Ok(Message::Ping(payload))) => {
                if ws.send(Message::Pong(payload)).await.is_err() { return; }
            }
            Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
            Some(Ok(_)) => {}
        }
    }
}

/// The body llama.cpp sends when the GPU runs out of memory (live bug, Dec
/// 24 2026): a 400 that looks like a client error but is a broken worker.
const OOM_BODY: &str =
    r#"{"error":{"type":"invalid_request_error","message":"cudaMemGetInfo: out of memory"}}"#;

fn worker_status(server: &Server, name: &str) -> Value {
    server.core.status()["workers"].as_array().unwrap().iter()
        .find(|w| w["name"] == name).cloned()
        .unwrap_or_else(|| panic!("worker {name} not listed"))
}

async fn comms_outcomes(server: &Server, expected: usize) -> Vec<(String, String)> {
    let mut entries = Vec::new();
    for _ in 0..100 {
        entries = server.comms.snapshot(None);
        if entries.len() >= expected { break; }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    entries.into_iter().map(|entry| (entry.worker, entry.outcome)).collect()
}

/// HF-1 and HF-6: a worker whose backend answers every job with the CUDA
/// out-of-memory 400 must not keep the traffic. The first request fails
/// over to the healthy worker (the caller sees a 200) and the OOM worker
/// takes a strike. While it holds that strike it ranks after the healthy
/// worker, so later requests go straight to the healthy one. Before HF-6 a
/// failure cleared its record, it looked never-used and sorted first, and
/// every request paid a failed attempt. Left as the only worker, it keeps
/// failing and is suspended after BAD_STRIKES.
#[tokio::test]
async fn oom_worker_fails_over_and_is_suspended() {
    let server = start_server("http-fault-oom", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let jobs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (o_tx, mut o_rx) = mpsc::channel::<()>(1);
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    // "w1-oom" sorts before "w2-well": the first cold request lands on the
    // OOM worker.
    let w1 = tokio::spawn(http_error_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-oom".to_string(), "oom-model".to_string(),
        400, OOM_BODY.to_string(), jobs.clone(), o_tx));
    let w2 = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w2-well".to_string(),
        vec!["oom-model".to_string()], HashMap::new(),
        "healthy reply from w2".to_string(), h_tx));
    o_rx.recv().await.unwrap();
    h_rx.recv().await.unwrap();

    for round in 0..8 {
        wait_for_free_workers(&server, 2).await;
        // Distinct content per request: no prefix warmth pulls it to w2.
        let (status, body) = chat_status_with_content(
            server.port, &key, "oom-model", &format!("question {round}")).await;
        assert_eq!(status, 200, "round {round}: the caller is served elsewhere: {body}");
        assert_eq!(body["choices"][0]["message"]["content"], "healthy reply from w2");
    }
    assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 1,
        "after one failure the OOM worker ranks after the healthy one");
    let oom = worker_status(&server, "w1-oom");
    assert_eq!(oom["failures"].as_u64(), Some(1), "one strike: {oom}");
    assert_eq!(oom["hang_failures"].as_u64(), Some(1), "the OOM attempt is a hang failure: {oom}");
    let outcomes = comms_outcomes(&server, 1).await;
    assert!(outcomes.iter().any(|(worker, outcome)| worker == "w1-oom" && outcome == "http_400"),
        "the comms log names the worker and the HTTP status: {outcomes:?}");

    // Alone, the OOM worker is still a last resort until BAD_STRIKES
    // suspends it.
    w2.abort();
    wait_for_free_workers(&server, 1).await;
    let now = || std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    for round in 0..6 {
        let (status, body) = chat_status_with_content(
            server.port, &key, "oom-model", &format!("alone {round}")).await;
        assert_ne!(status, 200, "round {round}: nobody healthy is left: {body}");
        if worker_status(&server, "w1-oom")["suspended_until"].as_u64().unwrap_or(0) > now() {
            break;
        }
    }
    let oom = worker_status(&server, "w1-oom");
    assert!(oom["suspended_until"].as_u64().unwrap_or(0) > now(),
        "the OOM worker is suspended: {oom}");
    let served = jobs.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(served, 3, "suspension took BAD_STRIKES attempts: {oom}");

    // Once suspended, the OOM worker gets nothing more.
    let (status, _) = chat_status_with_content(server.port, &key, "oom-model", "after").await;
    assert_ne!(status, 200);
    assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), served,
        "a suspended worker receives no jobs");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-1: a genuine client error (a plain 400 invalid request) is the
/// caller's fault, not the worker's: it passes through unchanged, with no
/// failover and no strike.
#[tokio::test]
async fn client_error_400_passes_through_without_strike() {
    let server = start_server("http-fault-client", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let jobs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let payload = r#"{"error":{"type":"invalid_request_error","message":"'temperature' must be between 0 and 2"}}"#;
    let (b_tx, mut b_rx) = mpsc::channel::<()>(1);
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(http_error_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-strict".to_string(), "strict-model".to_string(),
        400, payload.to_string(), jobs.clone(), b_tx));
    let w2 = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w2-well".to_string(),
        vec!["strict-model".to_string()], HashMap::new(),
        "healthy reply from w2".to_string(), h_tx));
    b_rx.recv().await.unwrap();
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 2).await;

    let (status, body) = chat_status(server.port, &key, "strict-model").await;
    assert_eq!(status, 400, "the client error is delivered as is: {body}");
    assert_eq!(body, serde_json::from_str::<Value>(payload).unwrap());
    assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 1, "no failover");
    let strict = worker_status(&server, "w1-strict");
    assert_eq!(strict["failures"].as_u64(), Some(0), "no strike: {strict}");
    assert_eq!(strict["hang_failures"].as_u64(), Some(0), "no hang failure: {strict}");
    assert_eq!(strict["suspended_until"].as_u64(), Some(0), "not suspended: {strict}");
    let outcomes = comms_outcomes(&server, 1).await;
    assert_eq!(outcomes, vec![("w1-strict".to_string(), "http_400".to_string())]);

    w1.abort();
    w2.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-1: a caller who keeps sending a request that is too long for the
/// context gets the backend's 400 every time, and the worker serving it
/// never takes a strike, so one bad caller cannot take a worker out of
/// routing.
#[tokio::test]
async fn client_400_context_too_long_never_strikes() {
    let server = start_server("http-fault-context", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let jobs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let payload = r#"{"error":{"type":"invalid_request_error","message":"the request exceeds the available context size, try increasing it"}}"#;
    let (b_tx, mut b_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(http_error_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-small".to_string(), "small-model".to_string(),
        400, payload.to_string(), jobs.clone(), b_tx));
    b_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    for round in 0..20 {
        let (status, body) = chat_status_with_content(
            server.port, &key, "small-model", &format!("long question {round}")).await;
        assert_eq!(status, 400, "round {round}: passed through as is: {body}");
        assert_eq!(body, serde_json::from_str::<Value>(payload).unwrap());
    }
    assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 20, "every request reached it");
    let small = worker_status(&server, "w1-small");
    assert_eq!(small["failures"].as_u64(), Some(0), "no strike: {small}");
    assert_eq!(small["hang_failures"].as_u64(), Some(0), "no hang failure: {small}");
    assert_eq!(small["suspended_until"].as_u64(), Some(0), "not suspended: {small}");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-1: a request pinned to an OOM worker cannot fail over, so the
/// worker's own 400 is delivered in place (body intact). It still counts as
/// a strike against that worker.
#[tokio::test]
async fn pinned_request_to_oom_worker_returns_its_400_in_place() {
    let server = start_server("http-fault-pinned", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let jobs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (o_tx, mut o_rx) = mpsc::channel::<()>(1);
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(http_error_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-oom".to_string(), "oom-model".to_string(),
        400, OOM_BODY.to_string(), jobs.clone(), o_tx));
    let w2 = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w2-well".to_string(),
        vec!["oom-model".to_string()], HashMap::new(),
        "healthy reply from w2".to_string(), h_tx));
    o_rx.recv().await.unwrap();
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 2).await;
    let worker_id = worker_status(&server, "w1-oom")["id"].as_str().unwrap().to_string();

    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .header("X-Relay-Worker", &worker_id)
        .json(&serde_json::json!({
            "model": "oom-model",
            "messages": [{ "role": "user", "content": "hi" }],
            "stream": false,
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 400, "pinned: the worker's own answer stands");
    assert_eq!(response.text().await.unwrap(), OOM_BODY);
    assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 1, "no failover");
    let oom = worker_status(&server, "w1-oom");
    assert_eq!(oom["failures"].as_u64(), Some(1), "the OOM answer is a strike: {oom}");

    w1.abort();
    w2.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-1: a 4xx body larger than the error hold cap is released to the
/// client intact once it outgrows the cap (nothing is lost or reordered).
#[tokio::test]
async fn oversized_error_body_is_delivered_intact() {
    let server = start_server("http-fault-big", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let jobs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let detail = "x".repeat(150 * 1024);
    let payload = serde_json::json!({ "error": {
        "type": "invalid_request_error", "message": detail } }).to_string();
    let (b_tx, mut b_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(http_error_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-big".to_string(), "big-model".to_string(),
        422, payload.clone(), jobs.clone(), b_tx));
    b_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let (status, body) = chat_status(server.port, &key, "big-model").await;
    assert_eq!(status, 422);
    assert_eq!(body, serde_json::from_str::<Value>(&payload).unwrap());
    assert_eq!(worker_status(&server, "w1-big")["failures"].as_u64(), Some(0));

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-1: an OOM worker with nobody to fail over to: the caller still gets
/// the worker's own answer (status and body), not a generic 502, and the
/// worker still takes the strike.
#[tokio::test]
async fn lone_oom_worker_returns_its_own_error_when_failover_finds_nobody() {
    let server = start_server("http-fault-lone", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let jobs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (o_tx, mut o_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(http_error_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-oom".to_string(), "oom-model".to_string(),
        400, OOM_BODY.to_string(), jobs.clone(), o_tx));
    o_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .json(&serde_json::json!({
            "model": "oom-model",
            "messages": [{ "role": "user", "content": "hi" }],
            "stream": false,
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 400, "the worker's own answer, not a generic 502");
    assert_eq!(response.text().await.unwrap(), OOM_BODY);
    assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 1);
    let oom = worker_status(&server, "w1-oom");
    assert_eq!(oom["failures"].as_u64(), Some(1), "still a strike: {oom}");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// The 500 llama-server sends for a conversation its chat template
/// refuses. The request is at fault, not the worker.
const TEMPLATE_500: &str = r#"{"error":{"code":500,"message":"Conversation roles must alternate user/assistant/user/assistant/...","type":"server_error"}}"#;

/// A plain 500 used to strike every worker it was tried on, so one client
/// retrying a bad conversation suspended every worker for the model (and
/// three rounds of that auto-paused them). Now, as on main, a plain 500
/// goes straight back to the caller with the backend's own status and
/// message: no strike, no failover, no suspension.
#[tokio::test]
async fn a_plain_500_on_every_worker_reaches_the_caller_and_strikes_nobody() {
    let server = start_server("http-fault-500-all", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let jobs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (a_tx, mut a_rx) = mpsc::channel::<()>(1);
    let (b_tx, mut b_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(http_error_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-t500".to_string(), "t500-model".to_string(),
        500, TEMPLATE_500.to_string(), jobs.clone(), a_tx));
    let w2 = tokio::spawn(http_error_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w2-t500".to_string(), "t500-model".to_string(),
        500, TEMPLATE_500.to_string(), jobs.clone(), b_tx));
    a_rx.recv().await.unwrap();
    b_rx.recv().await.unwrap();

    for round in 0..7 {
        wait_for_free_workers(&server, 2).await;
        let (status, body) = chat_status_with_content(
            server.port, &key, "t500-model", &format!("bad conversation {round}")).await;
        assert_eq!(status, 500, "round {round}: the backend's own answer: {body}");
        assert_eq!(body, serde_json::from_str::<Value>(TEMPLATE_500).unwrap());
    }
    assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 7,
        "each request is tried once and given back, as on main");
    for name in ["w1-t500", "w2-t500"] {
        let worker = worker_status(&server, name);
        assert_eq!(worker["failures"].as_u64(), Some(0), "no strike: {worker}");
        assert_eq!(worker["hang_failures"].as_u64(), Some(0), "no hang failure: {worker}");
        assert_eq!(worker["suspended_until"].as_u64(), Some(0), "not suspended: {worker}");
        assert_eq!(worker["paused"].as_bool(), Some(false), "not paused: {worker}");
    }

    // Another request still finds both workers in routing.
    wait_for_free_workers(&server, 2).await;
    let (status, _) = chat_status_with_content(server.port, &key, "t500-model", "again").await;
    assert_eq!(status, 500, "not 503 workers_unhealthy");

    w1.abort();
    w2.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// A 501 (the backend does not support what was asked) is the caller's:
/// it gets the backend's own status and message and nobody is struck.
#[tokio::test]
async fn a_501_reaches_the_caller_and_strikes_nobody() {
    let server = start_server("http-fault-501", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let jobs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (a_tx, mut a_rx) = mpsc::channel::<()>(1);
    let body_501 = r#"{"error":{"code":501,"message":"This server does not support tools.","type":"not_supported_error"}}"#;
    let w1 = tokio::spawn(http_error_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-501".to_string(), "m501".to_string(),
        501, body_501.to_string(), jobs.clone(), a_tx));
    a_rx.recv().await.unwrap();
    for round in 0..4 {
        wait_for_free_workers(&server, 1).await;
        let (status, body) = chat_status_with_content(
            server.port, &key, "m501", &format!("tools {round}")).await;
        assert_eq!(status, 501, "round {round}: {body}");
        assert_eq!(body, serde_json::from_str::<Value>(body_501).unwrap());
    }
    let worker = worker_status(&server, "w1-501");
    assert_eq!(worker["failures"].as_u64(), Some(0), "no strike: {worker}");
    assert_eq!(worker["suspended_until"].as_u64(), Some(0), "not suspended: {worker}");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// A plain 500 from one worker is not failed over to another: the caller
/// gets it straight back, as on main, and neither worker is struck. The
/// hub cannot tell a bad request from a broken backend by a bare 500, and
/// guessing wrong strikes healthy machines.
#[tokio::test]
async fn a_plain_500_is_not_failed_over_and_strikes_nobody() {
    let server = start_server("http-fault-500-one", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let jobs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (a_tx, mut a_rx) = mpsc::channel::<()>(1);
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    // "w1-broken" sorts before "w2-well": the first cold request lands on it.
    let w1 = tokio::spawn(http_error_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-broken".to_string(), "m500".to_string(),
        500, r#"{"error":{"message":"Internal Server Error"}}"#.to_string(), jobs.clone(), a_tx));
    let w2 = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w2-well".to_string(),
        vec!["m500".to_string()], HashMap::new(),
        "healthy reply from w2".to_string(), h_tx));
    a_rx.recv().await.unwrap();
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 2).await;

    let (status, body) = chat_status_with_content(server.port, &key, "m500", "hello").await;
    assert_eq!(status, 500, "the backend's own answer: {body}");
    assert_eq!(body["error"]["message"], "Internal Server Error");
    assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 1);
    for name in ["w1-broken", "w2-well"] {
        let worker = worker_status(&server, name);
        assert_eq!(worker["failures"].as_u64(), Some(0), "no strike: {worker}");
    }

    w1.abort();
    w2.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-2 helpers: the worker id the hub assigned to a worker name.
fn worker_id(server: &Server, name: &str) -> String {
    worker_status(server, name)["id"].as_str().unwrap().to_string()
}

fn header(response: &reqwest::Response, name: &str) -> Option<String> {
    response.headers().get(name).and_then(|v| v.to_str().ok()).map(str::to_string)
}

async fn post_chat(port: u16, bearer: &str, model: &str, pin: Option<&str>) -> reqwest::Response {
    let mut request = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .bearer_auth(bearer);
    if let Some(pin) = pin {
        request = request.header("X-Relay-Worker", pin);
    }
    request.json(&serde_json::json!({
        "model": model,
        "messages": [{ "role": "user", "content": "hi" }],
        "stream": false,
    })).send().await.unwrap()
}

/// Worker names are machine names, so only the relay's admin owner sees
/// them. An ordinary owner's key (and a guest, which takes the same path)
/// gets the worker id and no name.
#[tokio::test]
async fn non_admin_response_has_no_worker_name() {
    let server = start_server("visibility-noname", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-private".to_string(),
        vec!["named-model".to_string()], HashMap::new(),
        "hello".to_string(), h_tx));
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let response = post_chat(server.port, &key, "named-model", None).await;
    assert_eq!(response.status(), 200);
    assert_eq!(header(&response, "x-relay-worker-name"), None, "no machine name for a non-admin");
    assert!(header(&response, "x-relay-worker").is_some(), "the id is still sent");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// An admin owner's key does get the worker name.
#[tokio::test]
async fn admin_owner_response_has_worker_name() {
    let server = start_server_with_admins("visibility-admin",
        &[("alice", "alice-password-1")], &["alice"]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-private".to_string(),
        vec!["named-model".to_string()], HashMap::new(),
        "hello".to_string(), h_tx));
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let response = post_chat(server.port, &key, "named-model", None).await;
    assert_eq!(response.status(), 200);
    assert_eq!(header(&response, "x-relay-worker-name").as_deref(), Some("w1-private"));

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-2: a successful response says which worker served it, so a bad
/// machine can be found from the response alone. One attempt: no
/// X-Relay-Attempts header.
#[tokio::test]
async fn response_names_the_serving_worker() {
    let server = start_server_with_admins("visibility-ok", &[("alice", "alice-password-1")], &["alice"]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-named".to_string(),
        vec!["named-model".to_string()], HashMap::new(),
        "hello".to_string(), h_tx));
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let response = post_chat(server.port, &key, "named-model", None).await;
    assert_eq!(response.status(), 200);
    assert_eq!(header(&response, "x-relay-worker"), Some(worker_id(&server, "w1-named")));
    assert_eq!(header(&response, "x-relay-worker-name").as_deref(), Some("w1-named"));
    assert_eq!(header(&response, "x-relay-attempts"), None, "first attempt served it");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-2: a worker's own 4xx passed through to the caller still names the
/// worker that produced it.
#[tokio::test]
async fn proxied_400_names_the_worker() {
    let server = start_server_with_admins("visibility-400", &[("alice", "alice-password-1")], &["alice"]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let jobs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let payload = r#"{"error":{"type":"invalid_request_error","message":"'temperature' must be between 0 and 2"}}"#;
    let (b_tx, mut b_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(http_error_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-strict".to_string(), "strict-model".to_string(),
        400, payload.to_string(), jobs.clone(), b_tx));
    b_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let response = post_chat(server.port, &key, "strict-model", None).await;
    assert_eq!(response.status(), 400);
    assert_eq!(header(&response, "x-relay-worker"), Some(worker_id(&server, "w1-strict")));
    assert_eq!(header(&response, "x-relay-worker-name").as_deref(), Some("w1-strict"));
    assert_eq!(response.text().await.unwrap(), payload, "the body is unchanged");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-2: a hub error (the worker failed and could not be replaced) names
/// the worker that failed.
#[tokio::test]
async fn hub_error_names_the_failed_worker() {
    let server = start_server_with_admins("visibility-502", &[("alice", "alice-password-1")], &["alice"]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (s_tx, mut s_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(stalling_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-stall".to_string(), "failover-model".to_string(),
        false, s_tx));
    s_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let id = worker_id(&server, "w1-stall");
    let response = post_chat(server.port, &key, "failover-model", Some(&id)).await;
    assert_eq!(response.status(), 502);
    assert_eq!(header(&response, "x-relay-worker"), Some(id));
    assert_eq!(header(&response, "x-relay-worker-name").as_deref(), Some("w1-stall"));
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], "backend_error", "the error body is unchanged");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-2: after a failover the response and the dashboard activity entry
/// name the REPLACEMENT worker (not the one that failed), the attempt count
/// is reported, and the activity entry is enriched with the replacement's
/// stats.
#[tokio::test]
async fn failover_attributes_the_replacement_worker() {
    let server = start_server_with_admins("visibility-failover", &[("alice", "alice-password-1")], &["alice"]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (s_tx, mut s_rx) = mpsc::channel::<()>(1);
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    // "w1-stall" sorts first, so the request lands there and fails over.
    let w1 = tokio::spawn(stalling_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-stall".to_string(), "failover-model".to_string(),
        true, s_tx));
    let w2 = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w2-well".to_string(),
        vec!["failover-model".to_string()], HashMap::new(),
        "healthy reply from w2".to_string(), h_tx));
    s_rx.recv().await.unwrap();
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 2).await;

    let response = post_chat(server.port, &key, "failover-model", None).await;
    assert_eq!(response.status(), 200);
    let healthy = worker_id(&server, "w2-well");
    assert_eq!(header(&response, "x-relay-worker"), Some(healthy.clone()));
    assert_eq!(header(&response, "x-relay-worker-name").as_deref(), Some("w2-well"));
    assert_eq!(header(&response, "x-relay-attempts").as_deref(), Some("2"));
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], "healthy reply from w2");

    let mut entry = Value::Null;
    for _ in 0..100 {
        entry = server.core.status()["activity"][0].clone();
        if !entry["tokens"].is_null() { break; }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(entry["worker"], healthy, "activity names the worker that served: {entry}");
    assert_eq!(entry["worker_name"], "w2-well",
               "activity carries the serving worker's name, not just its id: {entry}");
    assert_eq!(entry["tokens"], 10, "the replacement's stats enrich the entry: {entry}");

    w1.abort();
    w2.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// T4: the X-Relay-Worker id on a response is the same value a client sends
/// to pin, so it round-trips: sending it back lands on that worker every
/// time, and pinning the other worker lands there instead.
#[tokio::test]
async fn returned_worker_id_pins_the_next_request() {
    let server = start_server_with_admins("visibility-roundtrip", &[("alice", "alice-password-1")], &["alice"]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let url = format!("ws://127.0.0.1:{}/worker", server.port);
    let (a_tx, mut a_rx) = mpsc::channel::<()>(1);
    let (b_tx, mut b_rx) = mpsc::channel::<()>(1);
    let wa = tokio::spawn(fake_worker(url.clone(), key.clone(), "alice".to_string(),
        "pin-a".to_string(), vec!["pin-model".to_string()], HashMap::new(),
        "from pin-a".to_string(), a_tx));
    let wb = tokio::spawn(fake_worker(url, key.clone(), "alice".to_string(),
        "pin-b".to_string(), vec!["pin-model".to_string()], HashMap::new(),
        "from pin-b".to_string(), b_tx));
    a_rx.recv().await.unwrap();
    b_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 2).await;

    let first = post_chat(server.port, &key, "pin-model", None).await;
    assert_eq!(first.status(), 200);
    let id = header(&first, "x-relay-worker").expect("the response names its worker");
    let name = header(&first, "x-relay-worker-name").expect("the response names its worker");
    let body: Value = first.json().await.unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], format!("from {name}"),
               "the headers name the worker that wrote the reply");
    assert_eq!(id, worker_id(&server, &name));

    let other = if name == "pin-a" { "pin-b" } else { "pin-a" };
    let other_id = worker_id(&server, other);
    for (pin, pin_name) in [(&id, name.as_str()), (&other_id, other), (&id, name.as_str())] {
        let response = post_chat(server.port, &key, "pin-model", Some(pin)).await;
        assert_eq!(response.status(), 200, "pinned to {pin_name}");
        assert_eq!(header(&response, "x-relay-worker").as_ref(), Some(pin), "pinned to {pin_name}");
        assert_eq!(header(&response, "x-relay-worker-name").as_deref(), Some(pin_name));
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["choices"][0]["message"]["content"], format!("from {pin_name}"));
    }

    wa.abort();
    wb.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// T4: a worker name with non-ASCII or control characters still gives a
/// valid 200 that names the worker: non-ASCII as its UTF-8 bytes, control
/// characters as '?'.
#[tokio::test]
async fn odd_worker_names_still_give_a_valid_response() {
    let server = start_server_with_admins("visibility-odd-names", &[("alice", "alice-password-1")], &["alice"]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let url = format!("ws://127.0.0.1:{}/worker", server.port);
    let mut workers = Vec::new();
    let cases = [("Gérard's PC", "Gérard's PC"), ("gpu\tbox\u{7}", "gpu?box?")];
    for (name, _) in cases {
        let (tx, mut rx) = mpsc::channel::<()>(1);
        workers.push(tokio::spawn(fake_worker(url.clone(), key.clone(), "alice".to_string(),
            name.to_string(), vec!["odd-model".to_string()], HashMap::new(),
            "hello".to_string(), tx)));
        rx.recv().await.unwrap();
    }
    wait_for_free_workers(&server, cases.len()).await;

    for (name, sent) in cases {
        let id = worker_id(&server, name);
        let response = post_chat(server.port, &key, "odd-model", Some(&id)).await;
        assert_eq!(response.status(), 200, "{name:?}");
        assert_eq!(header(&response, "x-relay-worker"), Some(id), "{name:?}");
        let value = response.headers().get("x-relay-worker-name")
            .unwrap_or_else(|| panic!("{name:?}: no name header"));
        assert_eq!(value.as_bytes(), sent.as_bytes(), "{name:?}");
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["choices"][0]["message"]["content"], "hello", "{name:?}");
    }

    for worker in workers {
        worker.abort();
    }
    let _ = std::fs::remove_file(&server.path);
}

/// How `cancel_counting_worker` treats a real chat job.
#[derive(Clone, Copy)]
enum JobMode {
    /// Send nothing: the backend is still prefilling.
    Hold,
    /// Send streaming Headers and one content chunk, then nothing more:
    /// the backend is mid-generation.
    StreamThenHold,
    /// Send Headers 200 (SSE, or JSON when `sse` is false) and one chunk,
    /// then stop the way `ending` says.
    Partial { sse: bool, ending: Ending },
    /// Send streaming Headers, then `chunks` chunks of CHUNK_SIZE bytes as
    /// fast as the socket takes them, then End: a large answer from a
    /// worker much faster than its client.
    Flood { chunks: usize },
}

/// How a `JobMode::Partial` answer stops after its first chunk.
#[derive(Clone, Copy)]
enum Ending {
    /// A normal End frame: the answer is complete.
    End,
    /// An Error frame: the backend broke mid-answer.
    Error,
    /// Close the websocket: the worker died mid-answer.
    HangUp,
}

/// Fake worker that answers a real chat job as `JobMode` says and counts
/// every Cancel it receives, acknowledging each with Cancelled.
/// Benchmarks and vision probes are answered at once, so they settle.
#[allow(clippy::too_many_arguments)]
async fn cancel_counting_worker(url: String, bearer: String, owner: String, name: String,
                                slots: u32, model: String, mode: JobMode,
                                cancels: Arc<std::sync::atomic::AtomicUsize>,
                                ready: mpsc::Sender<()>) {
    let mut request = url.into_client_request().unwrap();
    request.headers_mut().insert("Authorization",
        HeaderValue::from_str(&format!("Bearer {bearer}")).unwrap());
    let Ok((mut ws, _response)) = connect_async(request).await else { return };
    let register = WorkerFrame::Register {
        protocol: PROTOCOL, owner, name, slots, models: vec![model],
        contexts: HashMap::new(), vision: HashMap::new(),
        version: Some("0.8.3-test".to_string()),
    };
    if ws.send(Message::text(serde_json::to_string(&register).unwrap())).await.is_err() {
        return;
    }
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                if let Ok(ServerFrame::Registered { .. }) = serde_json::from_str::<ServerFrame>(&text) {
                    break;
                }
            }
            Some(Ok(Message::Close(_))) | None => return,
            _ => {}
        }
    }
    let _ = ready.send(()).await;
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(text))) => {
                let Ok(frame) = serde_json::from_str::<ServerFrame>(&text) else { continue };
                let mut hang_up = false;
                let frames: Vec<WorkerFrame> = match frame {
                    ServerFrame::Job { id, body } => {
                        let max_tokens = body.get("max_tokens").and_then(Value::as_u64);
                        if max_tokens == Some(8) {
                            let probe = serde_json::json!({ "error": {
                                "message": "model does not support image inputs",
                                "type": "invalid_request_error" } });
                            vec![
                                WorkerFrame::Headers { id: id.clone(), status: 400,
                                    content_type: "application/json".to_string() },
                                WorkerFrame::Chunk { id: id.clone(),
                                    data: STANDARD.encode(probe.to_string().as_bytes()) },
                                WorkerFrame::End { id },
                            ]
                        } else if max_tokens == Some(BENCHMARK_TOKENS as u64) {
                            completion_frames(&id, "ok")
                        } else {
                            match mode {
                                JobMode::Hold => Vec::new(),
                                JobMode::StreamThenHold => vec![
                                    WorkerFrame::Headers { id: id.clone(), status: 200,
                                        content_type: "text/event-stream".to_string() },
                                    WorkerFrame::Chunk { id, data: STANDARD.encode(
                                        b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n") },
                                ],
                                JobMode::Flood { chunks } => {
                                    let piece = STANDARD.encode(vec![b'x'; CHUNK_SIZE]);
                                    let mut frames = vec![WorkerFrame::Headers { id: id.clone(),
                                        status: 200, content_type: "text/event-stream".to_string() }];
                                    frames.extend((0..chunks).map(|_| WorkerFrame::Chunk {
                                        id: id.clone(), data: piece.clone() }));
                                    frames.push(WorkerFrame::End { id });
                                    frames
                                }
                                JobMode::Partial { sse, ending } => {
                                    let (content_type, chunk): (&str, &[u8]) = if sse {
                                        ("text/event-stream",
                                         b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
                                    } else {
                                        ("application/json", b"{\"choices\":[{\"message\":")
                                    };
                                    let mut frames = vec![
                                        WorkerFrame::Headers { id: id.clone(), status: 200,
                                            content_type: content_type.to_string() },
                                        WorkerFrame::Chunk { id: id.clone(),
                                            data: STANDARD.encode(chunk) },
                                    ];
                                    match ending {
                                        Ending::End => frames.push(WorkerFrame::End { id }),
                                        Ending::Error => frames.push(WorkerFrame::Error {
                                            id, reason: Some("stall".to_string()), reply: None }),
                                        Ending::HangUp => hang_up = true,
                                    }
                                    frames
                                }
                            }
                        }
                    }
                    ServerFrame::Cancel { id } => {
                        cancels.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        vec![WorkerFrame::Cancelled { id }]
                    }
                    _ => Vec::new(),
                };
                for frame in frames {
                    if ws.send(Message::text(serde_json::to_string(&frame).unwrap()))
                        .await.is_err() { return; }
                }
                if hang_up {
                    let _ = ws.flush().await;
                    return;
                }
            }
            Some(Ok(Message::Ping(payload))) => {
                if ws.send(Message::Pong(payload)).await.is_err() { return; }
            }
            Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
            Some(Ok(_)) => {}
        }
    }
}

/// Wait until `name` reports busy 0 and `cancels` reached `expected`, then
/// return (cancels, busy). Gives up after about 3 seconds.
async fn wait_for_cancel(server: &Server, name: &str,
                         cancels: &std::sync::atomic::AtomicUsize, expected: usize)
    -> (usize, u64) {
    let mut seen = (0, u64::MAX);
    for _ in 0..60 {
        seen = (cancels.load(std::sync::atomic::Ordering::SeqCst),
                worker_status(server, name)["busy"].as_u64().unwrap_or(u64::MAX));
        if seen == (expected, 0) { break; }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    seen
}

/// HF-4 (a): a client that gives up while the worker is still prefilling
/// (nothing sent back yet) cancels the job, so the worker does not keep
/// generating an answer nobody will read. A client leaving is not the
/// worker's fault: no strike.
#[tokio::test]
async fn client_disconnect_during_prefill_cancels_the_job() {
    let server = start_server("disconnect-prefill", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let cancels = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(cancel_counting_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-prefill".to_string(), 1, "hold-model".to_string(),
        JobMode::Hold, cancels.clone(), h_tx));
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let result = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .timeout(std::time::Duration::from_millis(500))
        .json(&serde_json::json!({
            "model": "hold-model",
            "messages": [{ "role": "user", "content": "hold" }],
        }))
        .send().await;
    assert!(result.is_err(), "the worker never answers, so the client times out");

    let (sent, busy) = wait_for_cancel(&server, "w1-prefill", &cancels, 1).await;
    assert_eq!(sent, 1, "the worker is told to stop");
    assert_eq!(busy, 0, "the slot is free again");
    assert_eq!(worker_status(&server, "w1-prefill")["failures"], 0,
        "a client leaving does not strike the worker");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-4 (a), streaming: the same as above for a `stream: true` request,
/// the way long-context agents call. Their client gives up during a long
/// prefill and retries; each abandoned attempt must free its slot, or the
/// retries fill the worker with answers nobody reads.
#[tokio::test]
async fn streaming_client_disconnect_during_prefill_cancels_the_job() {
    let server = start_server("disconnect-prefill-sse", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let cancels = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(cancel_counting_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-prefill-sse".to_string(), 2, "hold-model".to_string(),
        JobMode::Hold, cancels.clone(), h_tx));
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let result = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .timeout(std::time::Duration::from_millis(800))
        .json(&serde_json::json!({
            "model": "hold-model",
            "messages": [{ "role": "user", "content": "hold" }],
            "stream": true,
        }))
        .send().await;
    assert!(result.is_err(), "no first byte ever comes, so the client times out");

    let (sent, busy) = wait_for_cancel(&server, "w1-prefill-sse", &cancels, 1).await;
    assert_eq!(sent, 1, "the worker is told to stop");
    assert_eq!(busy, 0, "the slot is free again");
    assert_eq!(worker_status(&server, "w1-prefill-sse")["failures"], 0,
        "a client leaving does not strike the worker");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// Start a streaming chat request, read its first chunk, then drop the
/// connection mid-stream.
async fn read_one_chunk_then_disconnect(port: u16, bearer: &str, model: &str) {
    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .bearer_auth(bearer)
        .json(&serde_json::json!({
            "model": model,
            "messages": [{ "role": "user", "content": "stream please" }],
            "stream": true,
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 200);
    let mut body = response.bytes_stream();
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), body.next()).await
        .expect("the first chunk arrives").expect("the stream is open").unwrap();
    assert!(!first.is_empty());
    drop(body);
}

/// HF-4 (b), control: with no failover, a client that drops the stream
/// mid-answer cancels the job on the worker.
#[tokio::test]
async fn midstream_disconnect_cancels_the_job() {
    let server = start_server("disconnect-midstream", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let cancels = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(cancel_counting_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-stream".to_string(), 2, "stream-model".to_string(),
        JobMode::StreamThenHold, cancels.clone(), h_tx));
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    read_one_chunk_then_disconnect(server.port, &key, "stream-model").await;

    let (sent, busy) = wait_for_cancel(&server, "w1-stream", &cancels, 1).await;
    assert_eq!(sent, 1, "the worker is told to stop exactly once");
    assert_eq!(busy, 0, "the slot is free again");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// SSE-9: a client that stops reading a large answer for a few seconds,
/// then reads again. Before, the hub gave the lease up without telling
/// anyone: the worker was never cancelled and kept its slot, and the
/// client got what was buffered and then waited forever with no end and
/// no error. Now the worker is told to stop, the slot frees, and the
/// client's body ends with an error once it has read what was buffered.
#[tokio::test]
async fn a_client_that_stops_reading_a_large_answer_ends_instead_of_hanging() {
    let server = start_server("slow-reader", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let cancels = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    // About 26 MB: far more than the hub's channel and the sockets buffer.
    let w1 = tokio::spawn(cancel_counting_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-flood".to_string(), 2, "flood-model".to_string(),
        JobMode::Flood { chunks: 400 }, cancels.clone(), h_tx));
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .json(&serde_json::json!({
            "model": "flood-model",
            "messages": [{ "role": "user", "content": "a lot please" }],
            "stream": true,
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 200);
    let mut body = response.bytes_stream();
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), body.next()).await
        .expect("the first chunk arrives").expect("the stream is open").unwrap();
    assert!(!first.is_empty());

    // Stop reading long enough for the hub's channel to fill and the old
    // 2 second wait to run out.
    tokio::time::sleep(std::time::Duration::from_secs(4)).await;
    let mut received = first.len();
    let ending = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            match body.next().await {
                Some(Ok(bytes)) => received += bytes.len(),
                Some(Err(_)) => return "error",
                None => return "eof",
            }
        }
    }).await.expect("the body ends instead of hanging");
    assert_eq!(ending, "error", "a cut-off answer must not look complete");
    assert!(received < 400 * CHUNK_SIZE, "the client got the whole answer after all");

    let (sent, busy) = wait_for_cancel(&server, "w1-flood", &cancels, 1).await;
    assert_eq!(sent, 1, "the worker is told to stop");
    assert_eq!(busy, 0, "the slot is free again");
    assert_eq!(worker_status(&server, "w1-flood")["failures"], 0,
        "a slow client is not the worker's fault");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-4 (b): after a failover, a client that drops the stream mid-answer
/// cancels the job on the REPLACEMENT worker, not just the one that failed.
#[tokio::test]
async fn midstream_disconnect_after_failover_cancels_the_replacement() {
    let server = start_server("disconnect-failover", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let cancels = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (s_tx, mut s_rx) = mpsc::channel::<()>(1);
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    // "w1-stall" sorts first: the request lands there, fails, moves to w2.
    let w1 = tokio::spawn(stalling_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-stall".to_string(), "stream-model".to_string(),
        false, s_tx));
    let w2 = tokio::spawn(cancel_counting_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w2-stream".to_string(), 2, "stream-model".to_string(),
        JobMode::StreamThenHold, cancels.clone(), h_tx));
    s_rx.recv().await.unwrap();
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 2).await;

    read_one_chunk_then_disconnect(server.port, &key, "stream-model").await;

    let (sent, busy) = wait_for_cancel(&server, "w2-stream", &cancels, 1).await;
    assert_eq!(sent, 1, "the replacement worker is told to stop exactly once");
    assert_eq!(busy, 0, "the replacement's slot is free again");

    w1.abort();
    w2.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-4 (a) after a failover: the first worker fails, the replacement is
/// still prefilling when the client gives up. The replacement is told to
/// stop, so it does not generate an answer nobody will read.
#[tokio::test]
async fn client_disconnect_during_prefill_after_failover_cancels_the_replacement() {
    let server = start_server("disconnect-failover-prefill", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let cancels = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (s_tx, mut s_rx) = mpsc::channel::<()>(1);
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    // "w1-stall" sorts first: the request lands there, fails, moves to w2.
    let w1 = tokio::spawn(stalling_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-stall".to_string(), "hold-model".to_string(),
        false, s_tx));
    let w2 = tokio::spawn(cancel_counting_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w2-prefill".to_string(), 1, "hold-model".to_string(),
        JobMode::Hold, cancels.clone(), h_tx));
    s_rx.recv().await.unwrap();
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 2).await;

    let result = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .timeout(std::time::Duration::from_millis(500))
        .json(&serde_json::json!({
            "model": "hold-model",
            "messages": [{ "role": "user", "content": "hold" }],
        }))
        .send().await;
    assert!(result.is_err(), "the replacement never answers, so the client times out");

    let (sent, busy) = wait_for_cancel(&server, "w2-prefill", &cancels, 1).await;
    assert_eq!(sent, 1, "the replacement worker is told to stop exactly once");
    assert_eq!(busy, 0, "the replacement's slot is free again");

    w1.abort();
    w2.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// Start a streaming chat request on a `JobMode::Partial` worker and read
/// the whole body. Returns the bytes that arrived and whether the body
/// ended with a transport error (an aborted response) instead of cleanly.
async fn read_partial_answer(ending: Ending, sse: bool) -> (String, bool) {
    let tag = format!("partial-{}-{}", if sse { "sse" } else { "json" }, match ending {
        Ending::End => "end", Ending::Error => "error", Ending::HangUp => "hangup" });
    let server = start_server(&tag, &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let cancels = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (h_tx, mut h_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(cancel_counting_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-partial".to_string(), 2, "partial-model".to_string(),
        JobMode::Partial { sse, ending }, cancels, h_tx));
    h_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .json(&serde_json::json!({
            "model": "partial-model",
            "messages": [{ "role": "user", "content": "answer please" }],
            "stream": sse,
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 200, "the answer began, so the headers say 200");
    let mut body = response.bytes_stream();
    let mut text = Vec::new();
    let mut aborted = false;
    loop {
        match tokio::time::timeout(std::time::Duration::from_secs(5), body.next()).await
            .expect("the body ends within 5 seconds") {
            Some(Ok(bytes)) => text.extend_from_slice(&bytes),
            Some(Err(_)) => { aborted = true; break; }
            None => break,
        }
    }

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
    (String::from_utf8_lossy(&text).into_owned(), aborted)
}

/// The event stream `sse_worker` sends for every real chat job: a role
/// chunk, three content chunks, a finish chunk, the usage tail a client
/// that set stream_options.include_usage gets, and [DONE].
fn sse_answer() -> String {
    let mut text = String::new();
    for event in [
        serde_json::json!({ "choices": [{ "index": 0, "delta": { "role": "assistant" } }] }),
        serde_json::json!({ "choices": [{ "index": 0, "delta": { "content": "Hel" } }] }),
        serde_json::json!({ "choices": [{ "index": 0, "delta": { "content": "lo" } }] }),
        serde_json::json!({ "choices": [{ "index": 0, "delta": { "content": " world" } }] }),
        serde_json::json!({ "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }] }),
        serde_json::json!({ "choices": [],
            "usage": { "prompt_tokens": 12, "completion_tokens": 3, "total_tokens": 15 } }),
    ] {
        text.push_str(&format!("data: {event}\n\n"));
    }
    text.push_str("data: [DONE]\n\n");
    text
}

/// Fake worker that answers every real chat job with `sse_answer()`, cut
/// into 13-byte Chunk frames so events straddle frames, then a Stats frame
/// (12 prompt tokens, 3 completion tokens) and End. Benchmarks and vision
/// probes are answered at once, so registration settles.
async fn sse_worker(url: String, bearer: String, owner: String, name: String, model: String,
                    ready: mpsc::Sender<()>) {
    let mut request = url.into_client_request().unwrap();
    request.headers_mut().insert("Authorization",
        HeaderValue::from_str(&format!("Bearer {bearer}")).unwrap());
    let Ok((mut ws, _response)) = connect_async(request).await else { return };
    let register = WorkerFrame::Register {
        protocol: PROTOCOL, owner, name, slots: 1, models: vec![model],
        contexts: HashMap::new(), vision: HashMap::new(),
        version: Some("0.8.3-test".to_string()),
    };
    if ws.send(Message::text(serde_json::to_string(&register).unwrap())).await.is_err() {
        return;
    }
    let mut registered = false;
    loop {
        let text = match ws.next().await {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(Message::Ping(payload))) => {
                if ws.send(Message::Pong(payload)).await.is_err() { return; }
                continue;
            }
            Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
            Some(Ok(_)) => continue,
        };
        let frames = match serde_json::from_str::<ServerFrame>(&text) {
            Ok(ServerFrame::Registered { .. }) if !registered => {
                registered = true;
                let _ = ready.send(()).await;
                continue;
            }
            Ok(ServerFrame::Job { id, body }) => {
                let max_tokens = body.get("max_tokens").and_then(Value::as_u64);
                if max_tokens == Some(8) {
                    let probe = serde_json::json!({ "error": {
                        "message": "model does not support image inputs",
                        "type": "invalid_request_error" } });
                    vec![
                        WorkerFrame::Headers { id: id.clone(), status: 400,
                            content_type: "application/json".to_string() },
                        WorkerFrame::Chunk { id: id.clone(),
                            data: STANDARD.encode(probe.to_string().as_bytes()) },
                        WorkerFrame::End { id },
                    ]
                } else if max_tokens == Some(BENCHMARK_TOKENS as u64) {
                    completion_frames(&id, "ok")
                } else {
                    let mut frames = vec![WorkerFrame::Headers { id: id.clone(), status: 200,
                        content_type: "text/event-stream".to_string() }];
                    frames.extend(sse_answer().as_bytes().chunks(13).map(|piece|
                        WorkerFrame::Chunk { id: id.clone(), data: STANDARD.encode(piece) }));
                    frames.push(WorkerFrame::Stats { id: id.clone(), tokens: 3, seconds: 0.2,
                        prompt_tokens: Some(12), cached_tokens: None, ttft_secs: Some(0.05) });
                    frames.push(WorkerFrame::End { id });
                    frames
                }
            }
            _ => continue,
        };
        for frame in frames {
            if ws.send(Message::text(serde_json::to_string(&frame).unwrap())).await.is_err() {
                return;
            }
        }
    }
}

/// T9: a successful stream: true request through the hub. Every byte of
/// the worker's event stream reaches the client unchanged and in order,
/// although its events straddle Chunk frames, the stream ends with [DONE],
/// the usage the worker reported is recorded against the caller's key, and
/// the slot is free again.
#[tokio::test]
async fn sse_stream_success_passes_every_chunk_in_order_and_records_usage() {
    let server = start_server("sse-success", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let (ready_tx, mut ready_rx) = mpsc::channel(1);
    let worker = tokio::spawn(sse_worker(format!("ws://127.0.0.1:{}/worker", server.port),
        key.clone(), "alice".to_string(), "w-sse".to_string(), "sse-model".to_string(), ready_tx));
    ready_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .json(&serde_json::json!({
            "model": "sse-model",
            "messages": [{ "role": "user", "content": "say hello" }],
            "stream": true,
            "stream_options": { "include_usage": true },
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 200);
    let kind = response.headers()[reqwest::header::CONTENT_TYPE].to_str().unwrap().to_string();
    assert!(kind.starts_with("text/event-stream"), "{kind}");
    let text = tokio::time::timeout(std::time::Duration::from_secs(5), response.text()).await
        .expect("the stream ends").unwrap();
    assert_eq!(text, sse_answer(), "the client gets the worker's stream byte for byte");

    let content: String = text.lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter_map(|payload| serde_json::from_str::<Value>(payload).ok())
        .filter_map(|event| event["choices"][0]["delta"]["content"].as_str().map(str::to_string))
        .collect();
    assert_eq!(content, "Hello world", "the content chunks arrive in order");
    assert!(text.ends_with("data: [DONE]\n\n"));

    let cookie = dashboard_cookie(server.port).await;
    let mut usage = Value::Null;
    for _ in 0..40 {
        let status: Value = reqwest::Client::new()
            .get(format!("http://127.0.0.1:{}/api/status", server.port))
            .header("Cookie", &cookie).send().await.unwrap().json().await.unwrap();
        usage = status["keys"].as_array().unwrap().iter()
            .find(|k| k["owner"] == "alice").cloned().unwrap();
        if usage["requests"] == 1 && worker_status(&server, "w-sse")["busy"] == 0 { break; }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(usage["requests"], 1, "{usage}");
    assert_eq!(usage["prompt_tokens"], 12, "{usage}");
    assert_eq!(usage["completion_tokens"], 3, "{usage}");
    assert_eq!(worker_status(&server, "w-sse")["busy"], 0, "the slot is free again");
    assert_eq!(server.core.status()["counts"]["succeeded"], 1);

    worker.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// HF-5, control: a complete answer ends cleanly, with no error event.
#[tokio::test]
async fn complete_stream_ends_cleanly() {
    let (text, aborted) = read_partial_answer(Ending::End, true).await;
    assert!(!aborted, "a complete answer is not aborted: {text}");
    assert!(text.contains("\"hi\""), "the content arrived: {text}");
    assert!(!text.contains("\"error\""), "no error event on success: {text}");
}

/// HF-5: a worker Error frame after the 200 headers ends an SSE answer
/// with an error event and an aborted body, so the client can tell the
/// answer was cut short.
#[tokio::test]
async fn stream_error_after_headers_is_signalled() {
    let (text, aborted) = read_partial_answer(Ending::Error, true).await;
    assert!(text.contains("\"hi\""), "the content before the failure arrived: {text}");
    assert!(text.contains("data: {\"error\":"), "an SSE error event follows: {text}");
    assert!(text.contains("backend_error"), "the event says why: {text}");
    assert!(aborted, "the body is aborted, not ended cleanly: {text}");
}

/// HF-5: a worker that disconnects mid-answer is signalled the same way.
#[tokio::test]
async fn worker_hang_up_mid_stream_is_signalled() {
    let (text, aborted) = read_partial_answer(Ending::HangUp, true).await;
    assert!(text.contains("data: {\"error\":"), "an SSE error event follows: {text}");
    assert!(text.contains("worker_disconnected"), "the event says why: {text}");
    assert!(aborted, "the body is aborted, not ended cleanly: {text}");
}

/// HF-5: a non-streaming JSON answer cut short is aborted, never a clean
/// 200 carrying half a JSON document.
#[tokio::test]
async fn json_error_after_headers_aborts_the_body() {
    let (text, aborted) = read_partial_answer(Ending::Error, false).await;
    assert!(aborted, "a truncated JSON body must not end cleanly: {text}");
    assert!(!text.contains("data: "), "no SSE event inside a JSON body: {text}");
}

/// A worker that reconnects after a network drop leaves its old socket
/// half-open: the hub still sees it as connected, with free slots, until the
/// 75s ping stall closes it. A request routed to that ghost used to wait up
/// to ~100s before failing over. Now the new registration makes the hub ping
/// the older connection with the same name and owner, and close it when it
/// does not answer within seconds, so its request fails over to the
/// reconnected worker.
#[tokio::test]
async fn a_reconnected_worker_replaces_its_silent_ghost_within_seconds() {
    let server = start_server("ghost", &[("alice", "alice-password-123")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-123").await;
    let url = format!("ws://127.0.0.1:{}/worker", server.port);

    // The ghost registers, then never reads its socket again, so it never
    // answers a ping or a job: exactly what a dropped connection looks like.
    let mut request = url.clone().into_client_request().unwrap();
    request.headers_mut().insert("Authorization",
        HeaderValue::from_str(&format!("Bearer {key}")).unwrap());
    let (mut ghost, _response) = connect_async(request).await.unwrap();
    let register = WorkerFrame::Register { protocol: PROTOCOL, owner: "alice".to_string(),
        name: "w1".to_string(), slots: 4, models: vec!["test-model".to_string()],
        contexts: HashMap::new(), vision: HashMap::new(), version: Some("0.7.0-test".to_string()) };
    ghost.send(Message::text(serde_json::to_string(&register).unwrap())).await.unwrap();
    let ghost_id = loop {
        if let Some(Ok(Message::Text(text))) = ghost.next().await
            && let Ok(ServerFrame::Registered { id }) = serde_json::from_str::<ServerFrame>(&text)
        {
            break id;
        }
    };

    // A request lands on the ghost while it is the only worker.
    let port = server.port;
    let chat_key = key.clone();
    let chat = tokio::spawn(async move { chat_completion(port, &chat_key, "test-model").await });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    // The same machine reconnects.
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let live = tokio::spawn(fake_worker(url, key.clone(), "alice".to_string(), "w1".to_string(),
        vec!["test-model".to_string()], HashMap::new(), "from the reconnect".to_string(), ready_tx));
    ready_rx.recv().await.unwrap();

    let body = tokio::time::timeout(std::time::Duration::from_secs(25), chat).await
        .expect("the request stayed on the ghost").unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], "from the reconnect");
    let workers = server.core.status()["workers"].as_array().unwrap().clone();
    assert_eq!(workers.len(), 1, "the ghost is still registered: {workers:?}");
    assert_ne!(workers[0]["id"], ghost_id);

    live.abort();
    drop(ghost);
    let _ = std::fs::remove_file(&server.path);
}

/// Two live machines can share a name (two workers started on one PC
/// without --name). Both answer the liveness ping, so a second registration
/// must not close the first, or the pair would knock each other off forever.
#[tokio::test]
async fn two_live_workers_sharing_a_name_both_stay_registered() {
    let server = start_server("twins", &[("alice", "alice-password-123")]).await;
    let key = owner_api_key(server.port, "alice", "alice-password-123").await;
    let url = format!("ws://127.0.0.1:{}/worker", server.port);
    let mut twins = Vec::new();
    for _ in 0..2 {
        let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
        twins.push(tokio::spawn(fake_worker(url.clone(), key.clone(), "alice".to_string(),
            "w1".to_string(), vec!["test-model".to_string()], HashMap::new(),
            "ok".to_string(), ready_tx)));
        ready_rx.recv().await.unwrap();
    }
    // Past the liveness timeout, both are still connected.
    tokio::time::sleep(std::time::Duration::from_secs(12)).await;
    assert_eq!(server.core.status()["workers"].as_array().unwrap().len(), 2);

    for twin in twins {
        twin.abort();
    }
    let _ = std::fs::remove_file(&server.path);
}

/// A plain completion body whose answer is `content`.
fn completion_body(content: &str) -> Value {
    serde_json::json!({
        "id": "chatcmpl-big",
        "object": "chat.completion",
        "model": "big-model",
        "choices": [{ "index": 0,
            "message": { "role": "assistant", "content": content },
            "finish_reason": "stop" }],
        "usage": { "prompt_tokens": 5, "completion_tokens": 10, "total_tokens": 15 },
    })
}

/// SSE-1, hub side: workers up to 0.8.7 send a whole non-streaming reply
/// as one Chunk frame. The hub used to reject any decoded chunk over
/// CHUNK_SIZE (64 KiB) as bad_chunk, so a long answer failed with a 502
/// and a hang strike on a healthy worker. Already-deployed workers still
/// send it that way, so the hub accepts a chunk up to MAX_FRAME.
#[tokio::test]
async fn old_worker_single_chunk_large_reply_is_delivered() {
    let server = start_server("big-one-chunk", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let jobs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let answer = "y".repeat(100 * 1024);
    let payload = completion_body(&answer).to_string();
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(scripted_reply_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-old".to_string(), "big-model".to_string(),
        200, payload, usize::MAX, jobs.clone(), ready_tx));
    ready_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let (status, body) = chat_status(server.port, &key, "big-model").await;
    assert_eq!(status, 200, "a 100 KB reply in one frame is delivered: {body}");
    assert_eq!(body["choices"][0]["message"]["content"].as_str().map(str::len),
        Some(answer.len()));
    assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 1);
    let worker = worker_status(&server, "w1-old");
    assert_eq!(worker["hang_failures"].as_u64(), Some(0), "no strike: {worker}");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// T2, hub side: workers up to 0.8.7 send an empty non-streaming reply
/// as one empty Chunk frame. The hub refused it as bad_chunk, so the
/// caller got a 502 and a healthy worker a hang strike. An empty chunk
/// carries nothing, so the hub now skips it and the caller gets the
/// backend's empty 200.
#[tokio::test]
async fn old_worker_empty_chunk_reply_is_delivered() {
    let server = start_server("empty-one-chunk", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let jobs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (ready_tx, mut ready_rx) = mpsc::channel::<()>(1);
    let w1 = tokio::spawn(scripted_reply_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), key.clone(),
        "alice".to_string(), "w1-old-empty".to_string(), "empty-model".to_string(),
        200, String::new(), usize::MAX, jobs.clone(), ready_tx));
    ready_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 1).await;

    let response = post_chat(server.port, &key, "empty-model", None).await;
    let status = response.status().as_u16();
    let body = response.text().await.unwrap();
    assert_eq!(status, 200, "the empty reply is delivered: {body}");
    assert_eq!(body, "");
    assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 1, "no failover");
    let worker = worker_status(&server, "w1-old-empty");
    assert_eq!(worker["hang_failures"].as_u64(), Some(0), "no strike: {worker}");

    w1.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// Mock OpenAI backend for the real relay-worker binary. The vision probe
/// (max_tokens 8) gets a text-only 400, the streaming benchmark gets a
/// short SSE answer, and every other request gets `reply` verbatim as a
/// 200 application/json body.
async fn start_mock_backend(reply: String) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let app = mock_chat_router(reply);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    port
}

/// The chat side of `start_mock_backend`. A message "slow" is answered
/// after three seconds.
fn mock_chat_router(reply: String) -> axum::Router {
    use axum::response::IntoResponse;
    let handler = move |axum::Json(body): axum::Json<Value>| {
        let reply = reply.clone();
        async move {
            if body["messages"][0]["content"] == "slow" {
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            }
            if body["max_tokens"].as_u64() == Some(8) {
                let error = serde_json::json!({ "error": {
                    "message": "model does not support image inputs",
                    "type": "invalid_request_error" } });
                return (axum::http::StatusCode::BAD_REQUEST, axum::Json(error)).into_response();
            }
            if body["stream"].as_bool() == Some(true) {
                let delta = serde_json::json!({ "choices": [{ "index": 0,
                    "delta": { "content": "ok" } }] });
                let sse = format!("data: {delta}\n\ndata: [DONE]\n\n");
                return ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], sse)
                    .into_response();
            }
            ([(axum::http::header::CONTENT_TYPE, "application/json")], reply).into_response()
        }
    };
    axum::Router::new().route("/v1/chat/completions", axum::routing::post(handler))
}

/// `mock_chat_router` plus a /v1/models that lists whatever `models`
/// holds at the time of the request.
fn serve_models_backend(listener: TcpListener, models: Arc<std::sync::Mutex<Vec<String>>>) {
    let list = move || {
        let models = models.clone();
        async move {
            let data: Vec<Value> = models.lock().unwrap().iter()
                .map(|id| serde_json::json!({ "id": id, "object": "model" })).collect();
            axum::Json(serde_json::json!({ "object": "list", "data": data }))
        }
    };
    let app = mock_chat_router(completion_body("ok").to_string())
        .route("/v1/models", axum::routing::get(list));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
}

/// Starts the real relay-worker binary for alice with no --models, so it
/// asks the backend on `backend_port` what to advertise.
fn spawn_detecting_worker(server: &Server, key: &str, name: &str, backend_port: u16,
                          refresh_secs: &str) -> tokio::process::Child {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_relay-worker"))
        .args(["--server", &format!("ws://127.0.0.1:{}/worker", server.port),
               "--owner", "alice", "--name", name,
               "--backend", &format!("http://127.0.0.1:{backend_port}/v1"),
               "--no-auto-update"])
        .env("RELAY_OWNER_PASSWORD", key)
        .env("RELAY_WORKER_MODEL_REFRESH_SECS", refresh_secs)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn().unwrap()
}

/// The models a connected worker advertises, or None while it is away.
fn listed_models(server: &Server, name: &str) -> Option<Value> {
    server.core.status()["workers"].as_array().unwrap().iter()
        .find(|w| w["name"] == name).map(|w| w["models"].clone())
}

/// W4: without --models the worker asked the backend once and exited on
/// any error. A worker started at boot before Ollama or llama-server was
/// up never joined. It now retries until the backend answers.
#[tokio::test]
async fn real_worker_waits_for_a_backend_that_starts_late() {
    let server = start_server("late-backend", &[("alice", "alice-password-1")]).await;
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let backend_port = TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap().port();
    let mut worker = spawn_detecting_worker(&server, &key, "w-late", backend_port, "0");

    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    assert!(worker.try_wait().unwrap().is_none(), "the worker must keep waiting, not exit");
    assert_eq!(listed_models(&server, "w-late"), None);

    let models = Arc::new(std::sync::Mutex::new(vec!["late-model".to_string()]));
    serve_models_backend(TcpListener::bind(("127.0.0.1", backend_port)).await.unwrap(), models);
    wait_for_free_workers(&server, 1).await;
    assert_eq!(listed_models(&server, "w-late"), Some(serde_json::json!(["late-model"])));

    let _ = std::fs::remove_file(&server.path);
}

/// W4: the model list was read once at startup, so a model pulled or
/// swapped in later was never advertised until a restart. The worker now
/// checks the backend and re-registers when the list changes.
#[tokio::test]
async fn real_worker_re_registers_when_the_backend_models_change() {
    let server = start_server("models-change", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_port = listener.local_addr().unwrap().port();
    let models = Arc::new(std::sync::Mutex::new(vec!["first".to_string()]));
    serve_models_backend(listener, models.clone());
    let _worker = spawn_detecting_worker(&server, &key, "w-swap", backend_port, "1");
    wait_for_free_workers(&server, 1).await;
    assert_eq!(listed_models(&server, "w-swap"), Some(serde_json::json!(["first"])));

    models.lock().unwrap().push("second".to_string());
    let wanted = Some(serde_json::json!(["first", "second"]));
    for _ in 0..200 {
        if listed_models(&server, "w-swap") == wanted { break; }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(listed_models(&server, "w-swap"), wanted);
    wait_for_free_workers(&server, 1).await;
    let (status, body) = chat_status(server.port, &key, "second").await;
    assert_eq!(status, 200, "the new model is served: {body}");

    let _ = std::fs::remove_file(&server.path);
}

/// W4: a model change found while a job runs waits for the job. The
/// worker re-registers only once idle, so the caller still gets its answer.
#[tokio::test]
async fn real_worker_finishes_a_job_before_re_registering() {
    let server = start_server("models-change-busy", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_port = listener.local_addr().unwrap().port();
    let models = Arc::new(std::sync::Mutex::new(vec!["first".to_string()]));
    serve_models_backend(listener, models.clone());
    let _worker = spawn_detecting_worker(&server, &key, "w-busy", backend_port, "1");
    wait_for_free_workers(&server, 1).await;

    let port = server.port;
    let job_key = key.clone();
    let job = tokio::spawn(async move {
        chat_status_with_content(port, &job_key, "first", "slow").await
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    models.lock().unwrap().push("second".to_string());
    let (status, body) = job.await.unwrap();
    assert_eq!(status, 200, "the running job is not cut short: {body}");

    let wanted = Some(serde_json::json!(["first", "second"]));
    for _ in 0..200 {
        if listed_models(&server, "w-busy") == wanted { break; }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(listed_models(&server, "w-busy"), wanted);

    let _ = std::fs::remove_file(&server.path);
}

/// W9: a backend that hung (a GPU or driver fault) left its worker
/// connected and "healthy", so the hub kept sending it jobs that each
/// waited out the 300s timeout. The worker now checks the backend while
/// connected, leaves the pool when it stops answering, and comes back
/// once it answers again.
#[tokio::test]
async fn real_worker_leaves_the_pool_while_its_backend_is_hung() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let server = start_server("hung-backend", &[("alice", "alice-password-1")]).await;
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_port = listener.local_addr().unwrap().port();
    let alive = Arc::new(AtomicBool::new(true));
    let up = alive.clone();
    let list = move || {
        let up = up.clone();
        async move {
            if !up.load(Ordering::SeqCst) {
                // Hung: the connection is taken and never answered.
                std::future::pending::<()>().await;
            }
            axum::Json(serde_json::json!({ "object": "list",
                "data": [{ "id": "hung-model", "object": "model" }] }))
        }
    };
    let app = mock_chat_router(completion_body("ok").to_string())
        .route("/v1/models", axum::routing::get(list));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let _worker = tokio::process::Command::new(env!("CARGO_BIN_EXE_relay-worker"))
        .args(["--server", &format!("ws://127.0.0.1:{}/worker", server.port),
               "--owner", "alice", "--name", "w-hung",
               "--backend", &format!("http://127.0.0.1:{backend_port}/v1"),
               "--no-auto-update"])
        .env("RELAY_OWNER_PASSWORD", &key)
        .env("RELAY_WORKER_MODEL_REFRESH_SECS", "0")
        .env("RELAY_WORKER_BACKEND_CHECK_SECS", "1")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn().unwrap();
    wait_for_free_workers(&server, 1).await;

    alive.store(false, Ordering::SeqCst);
    for _ in 0..200 {
        if listed_models(&server, "w-hung").is_none() { break; }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(listed_models(&server, "w-hung"), None, "a hung backend takes the worker out");

    alive.store(true, Ordering::SeqCst);
    let wanted = Some(serde_json::json!(["hung-model"]));
    for _ in 0..300 {
        if listed_models(&server, "w-hung") == wanted { break; }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(listed_models(&server, "w-hung"), wanted, "the worker returns with its backend");

    let _ = std::fs::remove_file(&server.path);
}

/// SSE-1, worker side: the real relay-worker binary used to forward a
/// non-streaming backend reply as one Chunk frame, which the hub refused
/// once it passed 64 KiB. It now splits the reply at CHUNK_SIZE like a
/// streamed one, so a 200 KB answer reaches the client whole.
#[tokio::test]
async fn real_worker_delivers_a_large_non_streaming_reply() {
    let server = start_server("big-real-worker", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let answer = "z".repeat(200 * 1024);
    let backend = start_mock_backend(completion_body(&answer).to_string()).await;
    let _worker = spawn_real_worker(server.port, &key, "w-real", backend, "big-model");
    wait_for_free_workers(&server, 1).await;

    let (status, body) = chat_status(server.port, &key, "big-model").await;
    assert_eq!(status, 200, "a 200 KB non-streaming reply is delivered: {body}");
    assert_eq!(body["choices"][0]["message"]["content"].as_str().map(str::len),
        Some(answer.len()));
    let worker = worker_status(&server, "w-real");
    assert_eq!(worker["hang_failures"].as_u64(), Some(0), "no strike: {worker}");

    let _ = std::fs::remove_file(&server.path);
}

/// Starts the real relay-worker binary for alice, serving `model` from
/// the backend on `backend_port`.
fn spawn_real_worker(hub_port: u16, key: &str, name: &str, backend_port: u16,
                     model: &str) -> tokio::process::Child {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_relay-worker"))
        .args(["--server", &format!("ws://127.0.0.1:{hub_port}/worker"),
               "--owner", "alice", "--name", name,
               "--backend", &format!("http://127.0.0.1:{backend_port}/v1"),
               "--models", model, "--context", &format!("{model}=8k"),
               "--no-auto-update"])
        .env("RELAY_OWNER_PASSWORD", key)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn().unwrap()
}

/// A backend that fails every real question ("question ..." in the
/// message) with `status` and `body`, the way a crashed or out-of-memory
/// llama-server does. Anything else, the vision probe and the benchmark
/// included, gets `mock_chat_router`'s answer, so the worker joins the
/// pool cleanly. Returns the port and a count of the failed questions.
async fn start_failing_backend(status: u16, body: &'static str)
    -> (u16, Arc<std::sync::atomic::AtomicUsize>) {
    use axum::response::IntoResponse;
    let failed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = failed.clone();
    let healthy_port = start_mock_backend(completion_body("ok").to_string()).await;
    let handler = move |axum::Json(request): axum::Json<Value>| {
        let count = count.clone();
        async move {
            let question = request["messages"][0]["content"].as_str()
                .is_some_and(|text| text.starts_with("question"));
            if question {
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let code = axum::http::StatusCode::from_u16(status).unwrap();
                return (code, [(axum::http::header::CONTENT_TYPE, "application/json")], body)
                    .into_response();
            }
            let reply = reqwest::Client::new()
                .post(format!("http://127.0.0.1:{healthy_port}/v1/chat/completions"))
                .json(&request).send().await.unwrap();
            let code = axum::http::StatusCode::from_u16(reply.status().as_u16()).unwrap();
            let kind = reply.headers().get("content-type").and_then(|v| v.to_str().ok())
                .unwrap_or("application/json").to_string();
            let text = reply.text().await.unwrap();
            (code, [(axum::http::header::CONTENT_TYPE, kind)], text).into_response()
        }
    };
    let app = axum::Router::new().route("/v1/chat/completions", axum::routing::post(handler));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (port, failed)
}

/// T2 and HF-1 through the real relay-worker binary. A backend that
/// answers with a 500, or with llama.cpp's CUDA out-of-memory 400, is the
/// worker's fault: the worker strikes itself, the caller never sees that
/// reply while a healthy worker can answer, and the response names the
/// machine that did. The scripted workers in the HF tests send the frames
/// by hand, so only this test proves the real binary sends them.
#[tokio::test]
async fn real_worker_backend_failures_strike_it_and_fail_over() {
    for (tag, status, body) in [("crash", 500, r#"{"error":"llama runner process has terminated"}"#),
                                ("oom", 400, OOM_BODY),
                                ("loading", 503, r#"{"error":{"code":503,"message":"Loading model","type":"unavailable_error"}}"#)] {
        let server = start_server_with_admins(&format!("real-fault-{tag}"), &[("alice", "alice-password-1")], &["alice"]).await;
        server.ledger.credit_owner_for_test("alice", 100_000.0);
        let key = owner_api_key(server.port, "alice", "alice-password-1").await;
        let (bad_port, failed) = start_failing_backend(status, body).await;
        let bad_name = format!("w1-{tag}");
        let _bad = spawn_real_worker(server.port, &key, &bad_name, bad_port, "fault-model");
        wait_for_free_workers(&server, 1).await;

        // Alone, the broken worker cannot pass its failure off as an
        // answer, but the caller still gets the backend's own status and
        // message, not a generic 502 (W1 regression).
        let (alone, reply) = chat_status_with_content(
            server.port, &key, "fault-model", "question alone").await;
        assert_eq!(alone, status, "{tag}: the backend's own status: {reply}");
        assert_eq!(reply, serde_json::from_str::<Value>(body).unwrap(), "{tag}: its own message");
        assert_eq!(failed.load(std::sync::atomic::Ordering::SeqCst), 1, "{tag}: one attempt");
        let worker = worker_status(&server, &bad_name);
        assert_eq!(worker["failures"].as_u64(), Some(1), "{tag}: one strike: {worker}");
        assert_eq!(worker["hang_failures"].as_u64(), Some(1), "{tag}: {worker}");

        // With a healthy worker beside it, the caller gets a real answer
        // and the response says who gave it.
        let good_port = start_mock_backend(completion_body("healthy").to_string()).await;
        let _good = spawn_real_worker(server.port, &key, "w2-well", good_port, "fault-model");
        wait_for_free_workers(&server, 2).await;
        let response = reqwest::Client::new()
            .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
            .bearer_auth(&key)
            .json(&serde_json::json!({
                "model": "fault-model",
                "messages": [{ "role": "user", "content": "question shared" }],
                "stream": false,
            }))
            .send().await.unwrap();
        assert_eq!(response.status(), 200, "{tag}: the healthy worker answers");
        assert_eq!(header(&response, "x-relay-worker-name").as_deref(), Some("w2-well"), "{tag}");
        let answer: Value = response.json().await.unwrap();
        assert_eq!(answer["choices"][0]["message"]["content"], "healthy", "{tag}");

        let _ = std::fs::remove_file(&server.path);
    }
}

/// W2: the real relay-worker binary used to send an empty backend reply
/// as one empty Chunk frame, which the hub refused: a 502 bad_chunk and a
/// hang strike on a healthy worker. It now sends Headers then End, and the
/// client gets the backend's empty 200.
#[tokio::test]
async fn real_worker_delivers_an_empty_non_streaming_reply() {
    let server = start_server("empty-real-worker", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let backend = start_mock_backend(String::new()).await;
    let _worker = spawn_real_worker(server.port, &key, "w-empty", backend, "empty-model");
    wait_for_free_workers(&server, 1).await;

    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .json(&serde_json::json!({
            "model": "empty-model",
            "messages": [{ "role": "user", "content": "hi" }],
            "stream": false,
        }))
        .send().await.unwrap();
    let status = response.status().as_u16();
    let body = response.text().await.unwrap();
    assert_eq!(status, 200, "the empty reply is delivered: {body}");
    assert_eq!(body, "");
    let worker = worker_status(&server, "w-empty");
    assert_eq!(worker["hang_failures"].as_u64(), Some(0), "no strike: {worker}");

    let _ = std::fs::remove_file(&server.path);
}

/// SSE-4: the machine owner recalls a machine whose borrowed job is
/// already streaming. The job cannot move any more, so the borrower must
/// learn that it was cut short: an SSE error event saying "preempted",
/// then an aborted body, never a clean 200 holding half an answer.
#[tokio::test]
async fn owner_recall_mid_stream_tells_the_borrower() {
    let server = start_server("preempt-mid-stream", &[
        ("alice", "alice-password-1"),
        ("bob", "bob-password-1"),
    ]).await;
    let alice_key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let bob_key = owner_api_key(server.port, "bob", "bob-password-1").await;

    // bob's one-slot node streams a first chunk, then holds the job.
    let cancels = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (b_tx, mut b_rx) = mpsc::channel::<()>(1);
    let bob_worker = tokio::spawn(cancel_counting_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), bob_key.clone(),
        "bob".to_string(), "pm-bob-w".to_string(), 1, "pm-model".to_string(),
        JobMode::StreamThenHold, cancels.clone(), b_tx));
    b_rx.recv().await.unwrap();
    // alice owns a node on another model, which exempts her from the
    // contribution gate without adding pm-model capacity.
    let (a_tx, mut a_rx) = mpsc::channel(1);
    let alice_worker = tokio::spawn(fake_worker(
        format!("ws://127.0.0.1:{}/worker", server.port), alice_key.clone(),
        "alice".to_string(), "pm-alice-other".to_string(), vec!["other-model".to_string()],
        HashMap::new(), "ok".to_string(), a_tx));
    a_rx.recv().await.unwrap();
    wait_for_free_workers(&server, 2).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&alice_key)
        .json(&serde_json::json!({
            "model": "pm-model",
            "messages": [{ "role": "user", "content": "borrowed answer" }],
            "stream": true,
        }))
        .send().await.unwrap();
    assert_eq!(response.status(), 200, "alice's borrowed answer began");
    let mut body = response.bytes_stream();
    let mut text = Vec::new();
    // Read until her first chunk is here, so the recall hits a live stream.
    while !String::from_utf8_lossy(&text).contains("\"hi\"") {
        let bytes = tokio::time::timeout(std::time::Duration::from_secs(5), body.next()).await
            .expect("the first chunk arrives").expect("body open").expect("chunk ok");
        text.extend_from_slice(&bytes);
    }

    // bob recalls his machine. His own job then holds the slot, so it is
    // never answered; it only has to trigger the preemption.
    let port = server.port;
    let bob_key_task = bob_key.clone();
    let recall = tokio::spawn(async move {
        chat_status_with_content(port, &bob_key_task, "pm-model", "mine").await
    });

    let mut aborted = false;
    loop {
        match tokio::time::timeout(std::time::Duration::from_secs(5), body.next()).await
            .expect("alice's body ends within 5 seconds") {
            Some(Ok(bytes)) => text.extend_from_slice(&bytes),
            Some(Err(_)) => { aborted = true; break; }
            None => break,
        }
    }
    let text = String::from_utf8_lossy(&text).into_owned();
    assert!(text.contains("data: {\"error\":"), "an SSE error event follows: {text}");
    assert!(text.contains("\"preempted\""), "the event says it was preempted: {text}");
    assert!(aborted, "the body is aborted, not ended cleanly: {text}");
    assert_eq!(cancels.load(std::sync::atomic::Ordering::SeqCst), 1,
        "alice's job was cancelled on bob's node");

    recall.abort();
    bob_worker.abort();
    alice_worker.abort();
    let _ = std::fs::remove_file(&server.path);
}

/// Decoding, resizing and re-encoding a big inline image is seconds of CPU in
/// a debug build. It must run off the async runtime: on the single-threaded
/// test runtime, inline work would freeze every other task (WebSocket
/// routing, pings, other streams) until the image was done.
#[tokio::test]
async fn image_downscale_does_not_block_the_async_runtime() {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    let server = start_server("downscale-offload", &[("alice", "alice-password-123")]).await;
    let key = owner_api_key(server.port, "alice", "alice-password-123").await;

    // A smooth gradient: cheap to PNG-encode here, but the hub still has to
    // decode all 12 megapixels and Lanczos-resize them.
    let image = image::RgbImage::from_fn(4000, 3000, |x, y| {
        image::Rgb([(x % 256) as u8, (y % 256) as u8, ((x + y) % 256) as u8])
    });
    let mut png = Vec::new();
    image.write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png).unwrap();
    let url = format!("data:image/png;base64,{}", STANDARD.encode(&png));
    let body = serde_json::json!({
        "model": "no-such-model",
        "messages": [{ "role": "user", "content": [
            { "type": "text", "text": "what is this?" },
            { "type": "image_url", "image_url": { "url": url } },
        ]}],
    });

    // A 10 ms ticker records how late it wakes up. If the handler blocks the
    // runtime thread, the tick that spans the downscale is late by all of it.
    let worst_lateness_ms = Arc::new(AtomicU64::new(0));
    let ticker = {
        let worst = worst_lateness_ms.clone();
        tokio::spawn(async move {
            loop {
                let started = Instant::now();
                tokio::time::sleep(Duration::from_millis(10)).await;
                let late = started.elapsed().saturating_sub(Duration::from_millis(10));
                worst.fetch_max(late.as_millis() as u64, Ordering::Relaxed);
            }
        })
    };

    let started = Instant::now();
    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", server.port))
        .bearer_auth(&key)
        .json(&body)
        .send().await.unwrap();
    let took = started.elapsed();
    ticker.abort();
    // Alice has no node and no credits, so the contribution gate refuses her.
    // That check runs after the downscale, so this answer means it finished.
    assert_eq!(response.status(), 403);

    let worst = worst_lateness_ms.load(Ordering::Relaxed);
    assert!(worst < 250,
            "the runtime stalled for {worst} ms while the hub downscaled an image \
             (request took {} ms)", took.as_millis());
    let _ = std::fs::remove_file(&server.path);
}

/// Mock streaming backend that behaves like llama.cpp and vLLM: a stream
/// ends with a usage-only chunk (`choices: []`) only when the request set
/// stream_options.include_usage. The vision probe gets a text-only 400.
async fn start_usage_tail_backend() -> u16 {
    use axum::response::IntoResponse;
    let handler = |axum::Json(body): axum::Json<Value>| async move {
        if body["max_tokens"].as_u64() == Some(8) {
            let error = serde_json::json!({ "error": {
                "message": "model does not support image inputs",
                "type": "invalid_request_error" } });
            return (axum::http::StatusCode::BAD_REQUEST, axum::Json(error)).into_response();
        }
        if body["stream"].as_bool() != Some(true) {
            return axum::Json(completion_body("ok")).into_response();
        }
        let mut sse = String::new();
        for chunk in [
            serde_json::json!({ "choices": [{ "index": 0, "delta": { "content": "ok" } }] }),
            serde_json::json!({ "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }] }),
        ] {
            sse.push_str(&format!("data: {chunk}\n\n"));
        }
        if body["stream_options"]["include_usage"].as_bool() == Some(true) {
            let tail = serde_json::json!({ "choices": [],
                "usage": { "prompt_tokens": 7, "completion_tokens": 1, "total_tokens": 8 } });
            sse.push_str(&format!("data: {tail}\n\n"));
        }
        sse.push_str("data: [DONE]\n\n");
        ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], sse).into_response()
    };
    let app = axum::Router::new()
        .route("/v1/chat/completions", axum::routing::post(handler));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    port
}

/// SSE-12: the worker asks the backend for usage on every stream so it can
/// measure the job, but a client that never asked for usage must not get
/// the trailing `choices: []` chunk (clients that read choices[0] break on
/// it). The usage still reaches the relay's stats. A client that asked for
/// usage keeps the chunk.
#[tokio::test]
async fn real_worker_hides_the_usage_tail_unless_the_client_asked() {
    let server = start_server("usage-tail", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let backend = start_usage_tail_backend().await;
    let _worker = spawn_real_worker(server.port, &key, "w-usage", backend, "usage-model");
    wait_for_free_workers(&server, 1).await;

    let stream = |extra: Value| {
        let mut body = serde_json::json!({
            "model": "usage-model",
            "messages": [{ "role": "user", "content": "hello" }],
            "stream": true,
        });
        if let (Some(body), Some(extra)) = (body.as_object_mut(), extra.as_object()) {
            body.extend(extra.clone());
        }
        let key = key.clone();
        let port = server.port;
        async move {
            let response = reqwest::Client::new()
                .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
                .bearer_auth(&key)
                .header("x-relay-stats", "1")
                .json(&body)
                .send().await.unwrap();
            assert_eq!(response.status(), 200);
            response.text().await.unwrap()
        }
    };
    let events = |text: &str| -> Vec<Value> {
        text.lines()
            .filter_map(|line| line.strip_prefix("data:").map(str::trim))
            .filter_map(|payload| serde_json::from_str(payload).ok())
            .collect()
    };

    let text = stream(serde_json::json!({})).await;
    let parsed = events(&text);
    assert!(parsed.iter().all(|event| event.get("relay_stats").is_some()
        || event["choices"].as_array().is_some_and(|choices| !choices.is_empty())),
        "every chat chunk has a choice: {text}");
    assert!(text.contains("\"ok\""), "the answer arrives: {text}");
    assert!(text.contains("data: [DONE]"), "the stream ends normally: {text}");
    assert!(!text.contains("\n\n\n"), "no stray blank lines: {text:?}");
    let stats = parsed.iter().find_map(|event| event.get("relay_stats"))
        .unwrap_or_else(|| panic!("relay_stats event: {text}"));
    assert_eq!(stats["prompt_tokens"].as_u64(), Some(7),
        "the worker still read the usage: {text}");

    let text = stream(serde_json::json!({ "stream_options": { "include_usage": true } })).await;
    let tail = events(&text).into_iter()
        .find(|event| event["choices"].as_array().is_some_and(Vec::is_empty))
        .unwrap_or_else(|| panic!("a client that asked keeps the usage chunk: {text}"));
    assert_eq!(tail["usage"]["prompt_tokens"].as_u64(), Some(7));

    let _ = std::fs::remove_file(&server.path);
}

/// SSE-12: a buffering reverse proxy (nginx and friends) holds an event
/// stream until it ends unless the response says not to. A streamed answer
/// carries Cache-Control: no-cache and X-Accel-Buffering: no; a plain JSON
/// answer carries neither.
#[tokio::test]
async fn event_stream_answers_ask_proxies_not_to_buffer() {
    let server = start_server("no-buffering", &[("alice", "alice-password-1")]).await;
    server.ledger.credit_owner_for_test("alice", 100_000.0);
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let backend = start_usage_tail_backend().await;
    let _worker = spawn_real_worker(server.port, &key, "w-buffering", backend, "buffer-model");
    wait_for_free_workers(&server, 1).await;

    let send = |stream: bool| {
        let key = key.clone();
        let port = server.port;
        async move {
            reqwest::Client::new()
                .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
                .bearer_auth(&key)
                .json(&serde_json::json!({
                    "model": "buffer-model",
                    "messages": [{ "role": "user", "content": "hello" }],
                    "stream": stream,
                }))
                .send().await.unwrap()
        }
    };

    let streamed = send(true).await;
    assert_eq!(streamed.status(), 200);
    assert_eq!(header(&streamed, "content-type").as_deref(), Some("text/event-stream"));
    assert_eq!(header(&streamed, "cache-control").as_deref(), Some("no-cache"));
    assert_eq!(header(&streamed, "x-accel-buffering").as_deref(), Some("no"));

    let plain = send(false).await;
    assert_eq!(plain.status(), 200);
    assert_eq!(header(&plain, "cache-control"), None);
    assert_eq!(header(&plain, "x-accel-buffering"), None);

    let _ = std::fs::remove_file(&server.path);
}

/// W5: a worker started with the wrong --owner logged only "connection
/// reset" on every retry. It now logs the hub's reason.
#[tokio::test]
async fn real_worker_logs_why_the_hub_rejected_it() {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let server = start_server("wrong-owner", &[("alice", "alice-password-1")]).await;
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let mut worker = tokio::process::Command::new(env!("CARGO_BIN_EXE_relay-worker"))
        .args(["--server", &format!("ws://127.0.0.1:{}/worker", server.port),
               "--owner", "bob", "--name", "w-wrong-owner", "--models", "m",
               "--no-auto-update"])
        .env("RELAY_OWNER_PASSWORD", &key)
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn().unwrap();
    let mut out = BufReader::new(worker.stdout.take().unwrap()).lines();
    let mut err = BufReader::new(worker.stderr.take().unwrap()).lines();
    let found = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            let line = tokio::select! {
                Ok(Some(line)) = out.next_line() => line,
                Ok(Some(line)) = err.next_line() => line,
                else => return None,
            };
            if line.contains("rejected") {
                return Some(line);
            }
        }
    }).await.ok().flatten();
    let line = found.expect("the worker logs the rejection");
    assert!(line.contains("forbidden"), "{line}");
    assert!(line.contains("not registered to that owner"), "{line}");
    let _ = std::fs::remove_file(&server.path);
}

/// W12: auto-update smoke-tests a downloaded build by running it with
/// `--version` before swapping it in, so the worker binary must answer that
/// flag with its own version and exit 0, without needing --owner or a key.
#[test]
fn worker_binary_prints_its_version() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_relay-worker"))
        .arg("--version")
        .env_remove("RELAY_OWNER_PASSWORD")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(stdout.trim(), format!("relay-worker {}", env!("CARGO_PKG_VERSION")));
}

/// A release download is streamed from disk with its size up front, so a
/// burst of workers updating at once does not hold a copy of the binary in
/// memory per download. The bytes and the length must still be exact.
#[tokio::test]
async fn release_download_streams_a_large_binary_with_its_length() {
    let server = start_server("releases-large", &[]).await;
    let base = format!("http://127.0.0.1:{}", server.port);
    let name = "relay-worker-9.9.9-linux-x86_64";
    let payload: Vec<u8> = (0..6 * 1024 * 1024 + 123).map(|i: u32| (i % 251) as u8).collect();
    publish_release(&server.releases, name, &payload);

    let response = reqwest::get(format!("{base}/releases/{name}")).await.unwrap();
    assert_eq!(response.status(), 200);
    let length = response.headers().get(reqwest::header::CONTENT_LENGTH)
        .expect("a release download states its length").to_str().unwrap().to_string();
    assert_eq!(length, payload.len().to_string());
    let body = response.bytes().await.unwrap();
    assert_eq!(body.len(), payload.len());
    assert!(body.as_ref() == payload.as_slice(), "downloaded bytes differ");

    let _ = std::fs::remove_dir_all(&server.releases);
    let _ = std::fs::remove_file(&server.path);
}

/// W12: a freshly installed update is marked unconfirmed so the next update
/// keeps the known-good `.prev`. The worker clears the mark once it has
/// registered, and leaves the rollback copy alone.
#[tokio::test]
async fn real_worker_confirms_its_update_after_registering() {
    let server = start_server("confirm-update", &[("alice", "alice-password-1")]).await;
    let key = owner_api_key(server.port, "alice", "alice-password-1").await;
    let dir = temp_releases_dir("confirm-update-install");
    let exe = dir.join("relay-worker");
    std::fs::copy(env!("CARGO_BIN_EXE_relay-worker"), &exe).unwrap();
    let marker = dir.join("relay-worker.unconfirmed");
    std::fs::write(&marker, b"").unwrap();
    std::fs::write(dir.join("relay-worker.prev"), b"known-good").unwrap();
    let worker = tokio::process::Command::new(&exe)
        .args(["--server", &format!("ws://127.0.0.1:{}/worker", server.port),
               "--owner", "alice", "--name", "w-confirm", "--models", "m",
               "--no-auto-update"])
        .env("RELAY_OWNER_PASSWORD", &key)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn().unwrap();
    wait_for_free_workers(&server, 1).await;
    let confirmed = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while marker.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }).await;
    assert!(confirmed.is_ok(), "the worker clears the unconfirmed mark after registering");
    assert_eq!(std::fs::read(dir.join("relay-worker.prev")).unwrap(), b"known-good");
    drop(worker);
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_file(&server.path);
}

/// relayd on `port` with every store file in `dir`, logging only errors,
/// killed when the handle drops. Tests change single settings on the
/// returned command before spawning it.
fn relayd_in(dir: &std::path::Path, port: u16) -> tokio::process::Command {
    let file = |name: &str| dir.join(name);
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_relayd"));
    command
        .env("RELAY_DASHBOARD_PASSWORD", "e2e-dashboard-pass")
        .env("RELAY_BIND", format!("127.0.0.1:{port}"))
        .env("RELAY_OWNERS_FILE", file("owners.json"))
        .env("RELAY_KEYS_FILE", file("keys.json"))
        .env("RELAY_USAGE_FILE", file("usage.json"))
        .env("RELAY_LEDGER_FILE", file("ledger.json"))
        .env("RELAY_EXCHANGE_FILE", file("exchange.json"))
        .env("RELAY_AVAILABILITY_FILE", file("availability.json"))
        .env("RELAY_ABUSE_FILE", file("abuse.json"))
        .env("RELAY_WORKER_STATE_FILE", file("worker-state.json"))
        .env("RELAY_COMMS_FILE", file("comms.json"))
        .env("RELAY_RELEASES_DIR", file("releases"))
        .env("RUST_LOG", "error")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    command
}

// A power cut can leave a store's file empty or cut short. relayd used to
// exit on any such file, so a service manager restarted it into the same
// error forever. Statistics now start empty and authoritative files fall back
// to the backup the previous write kept.
#[tokio::test]
async fn relayd_starts_with_corrupt_store_files() {
    let dir = std::env::temp_dir().join(format!("model-relay-e2e-corrupt-stores-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let file = |name: &str| dir.join(name);
    std::fs::write(file("usage.json"), b"").unwrap();
    std::fs::write(file("availability.json"), b"{").unwrap();
    std::fs::write(file("abuse.json"), b"").unwrap();
    std::fs::write(file("owners.json"), b"").unwrap();
    std::fs::write(file("owners.json.bak"), b"{}").unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();

    let mut relayd = relayd_in(&dir, port).spawn().unwrap();

    let client = reqwest::Client::new();
    let mut healthy = false;
    for _ in 0..100 {
        if let Some(status) = relayd.try_wait().unwrap() {
            panic!("relayd exited at startup with {status}");
        }
        if let Ok(response) = client.get(format!("http://127.0.0.1:{port}/healthz")).send().await {
            healthy = response.status().is_success();
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(healthy, "relayd must serve with corrupt store files");
    for name in ["usage.json", "availability.json", "abuse.json", "owners.json"] {
        let moved = std::fs::read_dir(&dir).unwrap().flatten()
            .any(|e| e.file_name().to_string_lossy().starts_with(&format!("{name}.corrupt-")));
        assert!(moved, "{name} must be moved aside, not overwritten");
    }
    relayd.kill().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

// A store file that cannot be written (a data directory made by root, a full
// disk) used to fail with no log line, so nobody knew the hub was running
// from memory until a restart lost the data. relayd now logs the file it
// cannot save and /healthz says so until a write works again.
#[tokio::test]
async fn relayd_reports_a_store_it_cannot_save() {
    use tokio::io::{AsyncBufReadExt, BufReader};

    let dir = std::env::temp_dir().join(format!("model-relay-e2e-unwritable-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let file = |name: &str| dir.join(name);
    // A plain file where the owners' directory should be: every write fails.
    let blocker = file("owners");
    std::fs::write(&blocker, b"").unwrap();
    let owners = blocker.join("owners.json");
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();

    let mut relayd = relayd_in(&dir, port)
        .env("RELAY_OWNERS_FILE", &owners)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let log = Arc::new(std::sync::Mutex::new(String::new()));
    // relayd logs to stdout.
    let mut lines = BufReader::new(relayd.stdout.take().unwrap()).lines();
    tokio::spawn({
        let log = log.clone();
        async move {
            while let Ok(Some(line)) = lines.next_line().await {
                let mut log = log.lock().unwrap();
                log.push_str(&line);
                log.push('\n');
            }
        }
    });

    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    let health = || async {
        let body: Value = client.get(format!("{base}/healthz")).send().await.unwrap().json().await.unwrap();
        body["persistence_ok"].clone()
    };
    for _ in 0..100 {
        if let Some(status) = relayd.try_wait().unwrap() {
            panic!("relayd exited at startup with {status}");
        }
        if client.get(format!("{base}/healthz")).send().await.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(health().await, true, "nothing has failed yet");

    let signup = |email: &'static str| {
        client.post(format!("{base}/api/signup"))
            .json(&serde_json::json!({"email": email, "password": "new-password-123"}))
            .send()
    };
    assert!(!signup("first@example.com").await.unwrap().status().is_success(),
            "a signup that cannot be saved must fail");
    assert_eq!(health().await, false, "/healthz must report the failed write");
    let named = format!("cannot save {}", owners.display());
    let mut logged = false;
    for _ in 0..50 {
        logged = log.lock().unwrap().contains(&named);
        if logged {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(logged, "relayd must log the file it cannot save, got: {}", log.lock().unwrap());

    std::fs::remove_file(&blocker).unwrap();
    assert_eq!(signup("second@example.com").await.unwrap().status(), 200);
    assert_eq!(health().await, true, "a write that works again clears the flag");
    assert!(owners.exists());

    relayd.kill().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

// The README quick start is `cp .env.example .env`, then run relayd. relayd
// used to ignore .env, so the first run stopped with "RELAY_DASHBOARD_PASSWORD
// must be set", and the example's /opt paths only fit the systemd layout.
// relayd now reads .env from its working directory (the environment wins),
// and the example's paths are relative, so they land in ./data.
#[tokio::test]
async fn relayd_quick_start_runs_from_the_example_env_file() {
    let dir = std::env::temp_dir().join(format!("model-relay-e2e-quick-start-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let example = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/.env.example")).unwrap();
    // Only the port changes, so the test does not clash with a running hub.
    let env_file: String = example.lines()
        .map(|line| if line.starts_with("RELAY_BIND=") { format!("RELAY_BIND=127.0.0.1:{port}") } else { line.to_string() })
        .map(|line| line + "\n")
        .collect();
    assert!(env_file.contains(&format!("RELAY_BIND=127.0.0.1:{port}")), ".env.example must set RELAY_BIND");
    std::fs::write(dir.join(".env"), env_file).unwrap();

    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_relayd"));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("RELAY_") {
            command.env_remove(name);
        }
    }
    let mut relayd = command
        .current_dir(&dir)
        .env("RUST_LOG", "error")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let client = reqwest::Client::new();
    let mut healthy = false;
    for _ in 0..100 {
        if relayd.try_wait().unwrap().is_some() {
            let output = relayd.wait_with_output().await.unwrap();
            panic!("relayd exited at startup: {}", String::from_utf8_lossy(&output.stderr));
        }
        if let Ok(response) = client.get(format!("http://127.0.0.1:{port}/healthz")).send().await {
            healthy = response.status().is_success();
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(healthy, "relayd must serve with only the example .env");
    assert!(dir.join("data").is_dir(), "the example's data paths must land under the working directory");
    relayd.kill().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

// A deploy restarts relayd with SIGTERM. relayd used to exit at once: a
// streamed reply in flight was cut off, and the comms log and API key
// last-used times written only every minute were lost. relayd now stops
// taking connections, lets requests in flight finish, saves every store and
// exits, even with a worker's websocket still open.
#[cfg(unix)]
#[tokio::test]
async fn relayd_finishes_requests_and_saves_everything_on_sigterm() {
    let dir = std::env::temp_dir().join(format!("model-relay-e2e-sigterm-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let file = |name: &str| dir.join(name);
    {
        let registry = Registry::open(file("owners.json")).unwrap();
        let (_, token, _) = registry.signup("alice@example.com", "alice-password-123").unwrap();
        registry.verify_email(&token).unwrap();
    }
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let mut relayd = relayd_in(&dir, port).spawn().unwrap();
    let client = reqwest::Client::new();
    for _ in 0..100 {
        if client.get(format!("http://127.0.0.1:{port}/healthz")).send().await.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    let key = owner_api_key(port, "alice", "alice-password-123").await;
    let (ready_tx, mut ready_rx) = mpsc::channel(1);
    // Every job takes a second, so one is still running when SIGTERM lands.
    let worker = tokio::spawn(fake_worker(format!("ws://127.0.0.1:{port}/worker"), key.clone(),
        "alice".into(), "w1".into(), vec!["m".into()], HashMap::new(), "slow:1000".into(), ready_tx));
    ready_rx.recv().await.expect("the worker registers");
    let chat = || client.post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .bearer_auth(&key)
        .json(&serde_json::json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]}))
        .send();
    // The first job also waits out the worker's benchmark.
    assert_eq!(chat().await.unwrap().status(), 200);

    let in_flight = tokio::spawn(chat());
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let pid = relayd.id().unwrap().to_string();
    assert!(std::process::Command::new("kill").args(["-TERM", &pid]).status().unwrap().success());

    let reply = in_flight.await.unwrap().expect("the request in flight must not be cut off");
    assert_eq!(reply.status(), 200);
    let body: Value = reply.json().await.expect("the reply in flight must arrive whole");
    assert!(body["choices"][0]["message"]["content"].is_string(), "{body}");
    let exited = tokio::time::timeout(std::time::Duration::from_secs(15), relayd.wait()).await
        .expect("relayd must exit with a worker socket still open");
    assert!(exited.unwrap().success());

    let comms: Value = serde_json::from_slice(&std::fs::read(file("comms.json"))
        .expect("the comms log must be saved at shutdown")).unwrap();
    let chats = comms["entries"].as_array().unwrap().iter()
        .filter(|e| e["request"].as_str().unwrap_or("").contains("user: hi"))
        .count();
    assert_eq!(chats, 2, "both chats are in the saved comms log: {comms}");
    let keys: Value = serde_json::from_slice(&std::fs::read(file("keys.json")).unwrap()).unwrap();
    let last_used = keys.as_object().unwrap().values().next().unwrap()["last_used_at"].clone();
    assert!(last_used.is_number(), "the key's last use must be saved at shutdown: {keys}");
    worker.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

/// T9: the real relay-worker survives a hub restart. relayd is killed
/// outright, so the worker gets no goodbye, then started again on the same
/// port with the same files. The same worker process must reconnect on its
/// own and serve again.
#[tokio::test]
async fn real_worker_reconnects_after_the_hub_restarts() {
    let dir = std::env::temp_dir().join(format!("model-relay-e2e-hub-restart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    {
        let registry = Registry::open(dir.join("owners.json")).unwrap();
        let (_, token, _) = registry.signup("alice@example.com", "alice-password-123").unwrap();
        registry.verify_email(&token).unwrap();
    }
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let client = reqwest::Client::new();
    let healthy = || async {
        for _ in 0..100 {
            if client.get(format!("http://127.0.0.1:{port}/healthz")).send().await.is_ok() {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        false
    };
    // Ask until a worker answers, for up to 20 seconds.
    let answer = |key: String| {
        let client = client.clone();
        async move {
            for _ in 0..40 {
                let reply = client.post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
                    .bearer_auth(&key)
                    .timeout(std::time::Duration::from_secs(5))
                    .json(&serde_json::json!({ "model": "restart-model",
                        "messages": [{ "role": "user", "content": "hello" }] }))
                    .send().await;
                if let Ok(reply) = reply
                    && reply.status() == 200 {
                    return reply.json::<Value>().await.unwrap();
                }
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
            panic!("no worker answered within 20 seconds");
        }
    };

    let mut relayd = relayd_in(&dir, port).spawn().unwrap();
    assert!(healthy().await, "relayd starts");
    let key = owner_api_key(port, "alice", "alice-password-123").await;
    let backend = start_mock_backend(completion_body("from the real worker").to_string()).await;
    let mut worker = spawn_real_worker(port, &key, "w-restart", backend, "restart-model");
    let body = answer(key.clone()).await;
    assert_eq!(body["choices"][0]["message"]["content"], "from the real worker");

    relayd.kill().await.unwrap();
    assert!(client.get(format!("http://127.0.0.1:{port}/healthz")).send().await.is_err(),
        "the hub is down");
    let mut relayd = relayd_in(&dir, port).spawn().unwrap();
    assert!(healthy().await, "relayd starts again on the same port");
    let body = answer(key).await;
    assert_eq!(body["choices"][0]["message"]["content"], "from the real worker",
        "the worker reconnected and serves again");
    assert!(worker.try_wait().unwrap().is_none(), "the same worker process reconnected");

    relayd.kill().await.unwrap();
    worker.kill().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
