use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{registry_response, unauthorized, AppState};
use crate::protocol::constant_time_eq;

fn session_token(password: &str) -> String {
    hex::encode(Sha256::digest(password.as_bytes()))
}

fn cookie_value(headers: &HeaderMap, name: &str) -> Option<String> {
    let cookies = headers.get(header::COOKIE)?.to_str().ok()?;
    for pair in cookies.split(';') {
        let mut parts = pair.splitn(2, '=');
        if let (Some(key), Some(value)) = (parts.next(), parts.next()) {
            if key.trim() == name {
                return Some(value.trim().to_string());
            }
        }
    }
    None
}

fn authorized(state: &AppState, headers: &HeaderMap) -> bool {
    let expected = session_token(&state.config.dashboard_password);
    cookie_value(headers, "relay_session")
        .is_some_and(|token| constant_time_eq(token.as_bytes(), expected.as_bytes()))
}

pub async fn dashboard_login(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let password = body.get("password").and_then(Value::as_str).unwrap_or("");
    if !constant_time_eq(password.as_bytes(), state.config.dashboard_password.as_bytes()) {
        return unauthorized("The dashboard password is not correct.");
    }
    let cookie = format!(
        "relay_session={}; HttpOnly; SameSite=Strict; Path=/",
        session_token(&state.config.dashboard_password));
    (StatusCode::OK, [(header::SET_COOKIE, cookie)], Json(json!({"ok": true}))).into_response()
}

pub async fn dashboard_status(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if !authorized(&state, &headers) {
        return unauthorized("Sign in to view the dashboard.");
    }
    let mut value = state.core.status();
    if let Some(object) = value.as_object_mut() {
        let owners: Vec<Value> = state.registry.list().into_iter()
            .map(|owner| json!({"name": owner.name, "created_at": owner.created_at}))
            .collect();
        object.insert("owners".to_string(), Value::Array(owners));
    }
    Json(value).into_response()
}

pub async fn dashboard_logout() -> Response {
    let cookie = "relay_session=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0";
    (StatusCode::OK, [(header::SET_COOKIE, cookie)], Json(json!({"ok": true}))).into_response()
}

pub async fn create_owner(State(state): State<AppState>, headers: HeaderMap,
                          Json(body): Json<Value>) -> Response {
    if !authorized(&state, &headers) {
        return unauthorized("Sign in to manage owners.");
    }
    let name = body.get("name").and_then(Value::as_str).unwrap_or("");
    let password = body.get("password").and_then(Value::as_str).unwrap_or("");
    match state.registry.create(name, password) {
        Ok(owner) => (StatusCode::OK,
            Json(json!({"name": owner.name, "created_at": owner.created_at}))).into_response(),
        Err(err) => registry_response(err),
    }
}

pub async fn delete_owner(State(state): State<AppState>, headers: HeaderMap,
                          Path(name): Path<String>) -> Response {
    if !authorized(&state, &headers) {
        return unauthorized("Sign in to manage owners.");
    }
    match state.registry.delete(&name) {
        Ok(()) => (StatusCode::OK, Json(json!({"ok": true}))).into_response(),
        Err(err) => registry_response(err),
    }
}

pub async fn reset_owner_password(State(state): State<AppState>, headers: HeaderMap,
                                  Path(name): Path<String>, Json(body): Json<Value>) -> Response {
    if !authorized(&state, &headers) {
        return unauthorized("Sign in to manage owners.");
    }
    let password = body.get("password").and_then(Value::as_str).unwrap_or("");
    match state.registry.reset_password(&name, password) {
        Ok(()) => (StatusCode::OK, Json(json!({"ok": true}))).into_response(),
        Err(err) => registry_response(err),
    }
}