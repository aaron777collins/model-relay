use std::collections::HashMap;
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::Response;

use super::{authenticate, error_response, unauthorized, Auth, AppState};
use crate::owners::Owner;
use crate::protocol::{RelayError, ServerFrame, WorkerFrame, MAX_CONTEXT, MAX_MODELS, MAX_SLOTS, MAX_WS_MESSAGE, PROTOCOL};
use crate::scheduling::WorkerState;

const MAX_WORKER_NAME: usize = 64;
const MAX_MODEL_LEN: usize = 256;
const PING_INTERVAL: Duration = Duration::from_secs(25);
const PING_STALL: Duration = Duration::from_secs(75);
/// How long a connection has to answer the ping sent when another
/// connection registers with the same name and owner. A live worker answers
/// in milliseconds; a ghost left by a network drop never does.
const LIVENESS_TIMEOUT: Duration = Duration::from_secs(10);

pub async fn worker_upgrade(State(state): State<AppState>, headers: HeaderMap,
                            ws: WebSocketUpgrade) -> Response {
    let owner = match authenticate(&state, &headers) {
        Ok(Auth::Owner(owner)) => owner,
        Ok(Auth::ApiKey(owner, _)) => owner,
        Ok(Auth::Guest) | Ok(Auth::Admin(_)) => {
            return unauthorized("Workers must register with an API key (relay-...).");
        }
        Err(err) => return error_response(err),
    };
    ws.max_message_size(MAX_WS_MESSAGE)
        .max_frame_size(MAX_WS_MESSAGE)
        .on_upgrade(move |socket| handle_worker(socket, state, owner))
}

async fn recv_frame(socket: &mut WebSocket) -> Option<WorkerFrame> {
    match socket.recv().await {
        Some(Ok(Message::Text(text))) => serde_json::from_str(text.as_str()).ok(),
        _ => None,
    }
}

fn validate_register(owner: &Owner, protocol: u32, who: &str, name: &str, slots: u32,
                     models: &[String]) -> Result<(String, u32, Vec<String>), RelayError> {
    if protocol != PROTOCOL {
        return Err(RelayError::new(400, "bad_protocol",
            format!("This relay speaks protocol {PROTOCOL}.")));
    }
    if who.trim().to_ascii_lowercase() != owner.name {
        return Err(RelayError::new(403, "forbidden",
            "This worker is not registered to that owner."));
    }
    let name = name.trim();
    if name.is_empty() || name.chars().count() > MAX_WORKER_NAME {
        return Err(RelayError::new(400, "bad_name",
            format!("Worker names must be 1-{MAX_WORKER_NAME} characters.")));
    }
    if slots == 0 || slots > MAX_SLOTS {
        return Err(RelayError::new(400, "bad_slots",
            format!("Slots must be between 1 and {MAX_SLOTS}.")));
    }
    if models.is_empty() || models.len() > MAX_MODELS {
        return Err(RelayError::new(400, "bad_models",
            format!("Provide between 1 and {MAX_MODELS} models.")));
    }
    let mut clean: Vec<String> = Vec::new();
    for model in models {
        let model = model.trim();
        if model.is_empty() || model.chars().count() > MAX_MODEL_LEN {
            return Err(RelayError::new(400, "bad_models", "A model name is empty or too long."));
        }
        if !clean.iter().any(|m| m == model) {
            clean.push(model.to_string());
        }
    }
    Ok((name.to_string(), slots, clean))
}

async fn handle_worker(mut socket: WebSocket, state: AppState, owner: Owner) {
    let Some(WorkerFrame::Register { protocol, owner: who, name, slots, models, contexts,
                                     vision, version }) = recv_frame(&mut socket).await
    else {
        return;
    };
    let (name, slots, models) = match validate_register(&owner, protocol, &who, &name, slots, &models) {
        Ok(ok) => ok,
        Err(err) => {
            let _ = socket.send(Message::text(err.payload().to_string())).await;
            return;
        }
    };
    let contexts: HashMap<String, u64> = contexts.into_iter()
        .filter(|(model, ctx)| models.contains(model) && *ctx > 0 && *ctx <= MAX_CONTEXT)
        .collect();
    let vision: HashMap<String, bool> = vision.into_iter()
        .filter(|(model, capable)| models.contains(model) && *capable)
        .collect();
    let (cmd, mut cmd_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut worker_state = WorkerState::new(
        name, owner.name.clone(), slots, models, contexts, vision, cmd);
    worker_state.version = version.clone();
    let worker = match state.core.attach(worker_state) {
        Ok(worker) => worker,
        Err(err) => {
            let _ = socket.send(Message::text(err.payload().to_string())).await;
            return;
        }
    };
    let worker_id = worker.id.clone();
    tracing::info!(
        "worker {} registered (owner {}, {} slot(s), version {})",
        worker.name,
        worker.owner,
        worker.slots,
        version.as_deref().unwrap_or("unknown")
    );
    if !send_frame(&mut socket, &ServerFrame::Registered { id: worker_id.clone() }).await {
        state.core.close_worker(&worker);
        return;
    }
    state.core.start_benchmark(&worker).await;
    // Background vision discovery: probe unknown models through the worker's
    // job channel; never blocks registration or the dashboard.
    state.core.discover_vision(&worker, false);

    let mut outbox: Vec<ServerFrame> = Vec::new();
    let mut closed = false;
    let mut last_seen = Instant::now();
    // Set while a liveness ping is unanswered (see LIVENESS_TIMEOUT).
    let mut liveness_deadline: Option<Instant> = None;
    let mut pings = tokio::time::interval(PING_INTERVAL);
    while !closed {
        // close_worker() may have dropped this worker from the registry while
        // its socket is still healthy (failover/reaper closing a wedged
        // worker). Without this check the loop keeps answering the worker's
        // pings forever: the link never dies, the worker never re-registers,
        // and it becomes a connected-but-ignored zombie (DougieProArt,
        // Dec 22 2026). The relay's own 25s ping tick wakes this check even
        // on an otherwise idle connection.
        if worker.closing.load(std::sync::atomic::Ordering::Relaxed) {
            tracing::info!(
                "worker {} was closed server-side; terminating its socket so it reconnects",
                worker.name
            );
            let _ = socket.send(Message::Close(None)).await;
            break;
        }
        let liveness_wait = tokio::time::Instant::from_std(
            liveness_deadline.unwrap_or_else(Instant::now));
        tokio::select! {
            incoming = socket.recv() => {
                if let Some(Ok(_)) = incoming {
                    last_seen = Instant::now();
                    liveness_deadline = None;
                }
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        if let Ok(frame) = serde_json::from_str::<WorkerFrame>(text.as_str()) {
                            state.core.route(&worker_id, frame).await;
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if socket.send(Message::Pong(payload)).await.is_err() {
                            closed = true;
                        }
                    }
                    Some(Ok(Message::Pong(_))) | Some(Ok(Message::Binary(_))) => {}
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => closed = true,
                }
            }
            _ = worker.liveness_check.notified() => {
                if socket.send(Message::Ping(Bytes::new())).await.is_err() {
                    closed = true;
                } else {
                    liveness_deadline.get_or_insert_with(|| Instant::now() + LIVENESS_TIMEOUT);
                }
            }
            _ = tokio::time::sleep_until(liveness_wait), if liveness_deadline.is_some() => {
                tracing::info!(
                    "worker {} reconnected on a new connection and this one did not answer a ping; closing it",
                    worker.name
                );
                closed = true;
            }
            outgoing = cmd_rx.recv() => {
                match outgoing {
                    Some(frame) => outbox.push(frame),
                    None => closed = true,
                }
            }
            _ = pings.tick() => {
                if last_seen.elapsed() >= PING_STALL
                    || socket.send(Message::Ping(Bytes::new())).await.is_err() {
                    closed = true;
                }
            }
        }
        if closed {
            break;
        }
        for frame in outbox.drain(..) {
            if !send_frame(&mut socket, &frame).await {
                closed = true;
                break;
            }
        }
    }
    state.core.close_worker(&worker);
}

async fn send_frame(socket: &mut WebSocket, frame: &ServerFrame) -> bool {
    match serde_json::to_string(frame) {
        Ok(text) => socket.send(Message::text(text)).await.is_ok(),
        Err(_) => false,
    }
}