use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{error_response, keys_response, registry_response, unauthorized, AppState};
use crate::owners::{Owner, Registry, RegistryError};
use crate::protocol::RelayError;
use crate::protocol::constant_time_eq;

/// Percent-encode a short message for use in a redirect query string.
fn url_encode(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

// sha256_hex is used by agent verification code hashing (TODO: implement proper code storage).
#[allow(dead_code)]
fn sha256_hex(data: &str) -> String {
    hex::encode(Sha256::digest(data.as_bytes()))
}

/// Human-readable message for a registry error (for redirect notices).
fn registry_message(err: &RegistryError) -> String {
    match err {
        RegistryError::Invalid(msg) | RegistryError::Conflict(msg) | RegistryError::Io(msg) => msg.clone(),
    }
}

/// Redirect helper for the email-verification / reset pages.
fn redirect(target: &str) -> Response {
    (StatusCode::FOUND, [(header::LOCATION, target.to_string())]).into_response()
}

fn session_token(password: &str) -> String {
    hex::encode(Sha256::digest(password.as_bytes()))
}

fn cookie_value(headers: &HeaderMap, name: &str) -> Option<String> {
    let cookies = headers.get(header::COOKIE)?.to_str().ok()?;
    for pair in cookies.split(';') {
        let mut parts = pair.splitn(2, '=');
        if let (Some(key), Some(value)) = (parts.next(), parts.next())
            && key.trim() == name
        {
            return Some(value.trim().to_string());
        }
    }
    None
}

/// Who is behind the dashboard session cookie, if anyone.
///
/// Two kinds of session exist:
/// - the shared master password (`RELAY_DASHBOARD_PASSWORD`) — full admin
///   visibility, legacy path kept for Doug/Aaron-style operators;
/// - a per-owner session issued by `/api/login-owner` — scoped to that
///   owner's own data, unless the owner is listed in `RELAY_ADMIN_OWNERS`.
pub enum Session {
    /// Shared master password: sees everything, manages everyone.
    Master,
    /// Signed-in owner. `admin` when listed in RELAY_ADMIN_OWNERS.
    Owner(Owner, bool),
}

pub(crate) fn is_admin_owner(state: &AppState, name: &str) -> bool {
    state.config.admin_owners.iter().any(|admin| admin == name)
}

fn session(state: &AppState, headers: &HeaderMap) -> Option<Session> {
    let token = cookie_value(headers, "relay_session")?;
    let expected = session_token(&state.config.dashboard_password);
    if constant_time_eq(token.as_bytes(), expected.as_bytes()) {
        return Some(Session::Master);
    }
    state.registry.resolve_session(&token).map(|owner| {
        let admin = is_admin_owner(state, &owner.name);
        Session::Owner(owner, admin)
    })
}

fn authorized(state: &AppState, headers: &HeaderMap) -> bool {
    session(state, headers).is_some()
}

/// Admin-only gate (owner management, worker controls, settings).
fn admin_only(state: &AppState, headers: &HeaderMap) -> Result<(), Response> {
    match session(state, headers) {
        Some(Session::Master) | Some(Session::Owner(_, true)) => Ok(()),
        _ => Err(unauthorized("Sign in with an admin account to manage the network.")),
    }
}

fn set_cookie(token: &str) -> (header::HeaderName, String) {
    (header::SET_COOKIE,
     format!("relay_session={token}; HttpOnly; SameSite=Strict; Path=/"))
}

pub async fn dashboard_login(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let password = body.get("password").and_then(Value::as_str).unwrap_or("");
    if !constant_time_eq(password.as_bytes(), state.config.dashboard_password.as_bytes()) {
        return unauthorized("The dashboard password is not correct.");
    }
    (StatusCode::OK, [set_cookie(&session_token(&state.config.dashboard_password))],
     Json(json!({"ok": true, "role": "admin"}))).into_response()
}

/// Run a registry call that hashes a password on the blocking thread pool.
/// PBKDF2 takes tens of milliseconds or more, and run inline it would hold
/// up every other request on the same async thread.
async fn hashing<T: Send + 'static>(state: &AppState, work: impl FnOnce(&Registry) -> T + Send + 'static) -> T {
    let registry = state.registry.clone();
    tokio::task::spawn_blocking(move || work(&registry)).await
        .unwrap_or_else(|err| std::panic::resume_unwind(err.into_panic()))
}

/// Owner login: EMAIL + password -> per-owner dashboard session
/// (Doug, Dec 16: "every site i know uses email and password. People wont
/// remember their name."). Accounts must have a verified email to log in;
/// unverified accounts get a clear message pointing at the verification
/// email. The response carries the owner's name and role so the frontend
/// can pick the right view. Role: "admin" for RELAY_ADMIN_OWNERS, else
/// "user".
///
/// The shared dashboard password (`RELAY_DASHBOARD_PASSWORD`) also logs in
/// from this form — with ANY email — as a full admin session. The separate
/// "Master password" tab was removed from the login screen (Doug, Dec 20:
/// it should not be an obvious option); this endpoint is the single path.
pub async fn dashboard_owner_login(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let email = body.get("email").and_then(Value::as_str).unwrap_or("");
    let password = body.get("password").and_then(Value::as_str).unwrap_or("");
    // Shared dashboard password -> admin session, email ignored. Constant-time
    // compare like /api/login; the password is env-validated to 8+ chars at
    // startup, so an empty submit can never match.
    if constant_time_eq(password.as_bytes(), state.config.dashboard_password.as_bytes()) {
        return (StatusCode::OK,
                [set_cookie(&session_token(&state.config.dashboard_password))],
                Json(json!({"ok": true, "role": "admin", "session": "master"}))).into_response();
    }
    // Distinguish "wrong password" from "unverified email" without leaking
    // whether the account exists: the password check happens first via
    // registry.login (which also rejects unverified accounts), and we only
    // explain the verification case when the credentials were right.
    let (owned_email, password) = (email.to_string(), password.to_string());
    match hashing(&state, move |registry| registry.login(&owned_email, &password)).await {
        Some((owner, token)) => {
            let role = if is_admin_owner(&state, &owner.name) { "admin" } else { "user" };
            (StatusCode::OK, [set_cookie(&token)],
             Json(json!({"ok": true, "owner": owner.name, "role": role}))).into_response()
        }
        None => {
            if state.registry.email_needs_verification(email) {
                return error_response(RelayError::new(403, "email_not_verified",
                    "Please verify your email first. Check your inbox for the verification link, or request a new one below."));
            }
            unauthorized("The email or password is not correct.")
        }
    }
}

/// Who am I: identity + role for the signed-in session (frontend bootstrap).
pub async fn dashboard_me(State(state): State<AppState>, headers: HeaderMap) -> Response {
    match session(&state, &headers) {
        Some(Session::Master) => Json(json!({
            "authenticated": true, "role": "admin", "owner": null,
            "session": "master",
        })).into_response(),
        Some(Session::Owner(owner, admin)) => Json(json!({
            "authenticated": true,
            "role": if admin { "admin" } else { "user" },
            "owner": owner.name,
            "session": "owner",
        })).into_response(),
        None => Json(json!({"authenticated": false})).into_response(),
    }
}

pub async fn dashboard_status(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let Some(sess) = session(&state, &headers) else {
        return unauthorized("Sign in to view the dashboard.");
    };
    // Per-owner scoped view: only this owner's keys, ledger row, workers,
    // and activity. No other owner's data is ever included.
    if let Session::Owner(owner, admin) = &sess
        && !admin
    {
        return Json(owner_status(&state, &owner.name)).into_response();
    }
    let mut value = state.core.status();
    if let Some(object) = value.as_object_mut() {
        let owners: Vec<Value> = state.registry.list().into_iter()
            .map(|owner| json!({"name": owner.name, "created_at": owner.created_at,
                                "email": owner.email}))
            .collect();
        object.insert("owners".to_string(), Value::Array(owners));
        let usage = state.usage.snapshot();
        let keys: Vec<Value> = state.keys.list().into_iter()
            .map(|key| {
                let stats = usage.get(&key.key_id);
                json!({
                    "key_id": key.key_id,
                    "owner": key.owner,
                    "label": key.label,
                    "created_at": key.created_at,
                    "last_used_at": key.last_used_at,
                    "requests": stats.map(|s| s.requests).unwrap_or(0),
                    "prompt_tokens": stats.map(|s| s.prompt_tokens).unwrap_or(0),
                    "completion_tokens": stats.map(|s| s.completion_tokens).unwrap_or(0),
                    "cached_tokens": stats.map(|s| s.cached_tokens).unwrap_or(0),
                    "total_tokens": stats.map(|s| s.total_tokens()).unwrap_or(0),
                })
            })
            .collect();
        object.insert("keys".to_string(), Value::Array(keys));
        // Token contribution ledger: rolling speed bar + per-owner credits.
        let owners_ledger = state.ledger.snapshot();
        let (surplus_drawn, surplus_generated) = state.ledger.solvency();
        let ledger_owners: Vec<Value> = owners_ledger.into_iter()
            .map(|(name, credits)| {
                let allowance = state.ledger.surplus_allowance(&name);
                json!({
                    "owner": name,
                    "credits": credits.credits,
                    "locked": credits.locked,
                    "spendable": credits.spendable(),
                    "jobs": credits.jobs,
                    "completion_tokens": credits.completion_tokens,
                    "avg_speed": if credits.jobs > 0 {
                        credits.speed_weighted / credits.completion_tokens.max(1) as f64
                    } else { 0.0 },
                    "last_job_at": credits.last_job_at,
                    "last_contribution_at": credits.last_contribution_at,
                    "fresh": state.ledger.is_fresh(&name),
                    "surplus_allowance": allowance,
                    "surplus_drawn_today": state.ledger.surplus_drawn_today(&name),
                    "contribution_30d": state.ledger.contribution_30d(&name),
                    "consumption_30d": state.ledger.consumption_30d(&name),
                    "trial_claimed": state.ledger.trial_claimed(&name),
                })
            })
            .collect();
        object.insert("ledger".to_string(), json!({
            "bar_tps": state.ledger.bar(),
            "total_credits": state.ledger.total_credits(),
            "owners": ledger_owners,
            "surplus": {
                "drawn": surplus_drawn,
                "generated": surplus_generated,
                "max_tps": state.ledger.max_surplus_tps(),
                "max_daily": state.ledger.max_surplus_daily(),
                "util_threshold": state.ledger.surplus_util_threshold(),
                "freshness_secs": state.ledger.freshness_secs(),
            },
            "trial": {
                "pool": state.ledger.trial_pool(),
                "grant": state.ledger.trial_credits(),
            },
        }));
        // Critical failure records (admin-only). This is the ONLY place the
        // field is inserted: the scoped owner path early-returns above and
        // never touches it, so non-admin payloads cannot leak it.
        object.insert("critical".to_string(), state.core.critical_payload());
        // Network capacity snapshot: tokens/workers available right now.
        object.insert("capacity".to_string(),
            serde_json::to_value(state.core.capacity()).unwrap_or_else(|_| json!({})));
        // Contribution overview: availability scores (Capacity Allowance),
        // PERMANENT earned-credit balances, and the abuse-monitor summary
        // (frontend contract).
        object.insert("contribution".to_string(), state.core.contribution_overview());
    }
    Json(value).into_response()
}

pub async fn dashboard_logout(State(state): State<AppState>, headers: HeaderMap) -> Response {
    // End this device's owner session; the owner's other devices stay signed
    // in. Master sessions are stateless (the cookie simply expires
    // client-side) and match no owner session, so this does nothing for them.
    if let Some(token) = cookie_value(&headers, "relay_session") {
        state.registry.end_session(&token);
    }
    let cookie = "relay_session=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0";
    (StatusCode::OK, [(header::SET_COOKIE, cookie)], Json(json!({"ok": true}))).into_response()
}

/// Proportional capacity estimate for one owner (see `owner_status`). Pure
/// math, split out for testability: the owner's share of total network
/// availability scales the network's currently-idle capacity. `share` is 0.0
/// when the network has no availability history yet (never NaN), and clamped
/// to 1.0 defensively even though a subset of the total cannot exceed it.
fn capacity_estimate(owner_score: f64, network_availability_total: f64,
                     available_tok_s: f64, workers_available: usize,
                     available_slots: usize) -> (f64, f64, f64, f64) {
    let share = if network_availability_total > 0.0 {
        (owner_score / network_availability_total).min(1.0)
    } else {
        0.0
    };
    (
        share,
        share * available_tok_s,
        share * workers_available as f64,
        share * available_slots as f64,
    )
}

/// Live Open Network Capacity estimate for one owner (Doug, Dec 22 2026):
/// the share of the network's currently-idle capacity they could use RIGHT
/// NOW. The competition set is the members ACTUALLY holding active requests
/// — not every member's score — so with nobody else requesting the whole
/// idle capacity is available (100%); when others request, idle capacity is
/// split by availability score (contribution potential: uptime × measured
/// speed). Estimate only — the scheduler remains the source of truth, and
/// earned credits keep their separate guaranteed priority.
/// Returns (share_now, est_tok_s, est_workers, est_slots, competitors).
fn open_capacity_estimate(owner_score: f64, competitor_scores: &[f64],
                           available_tok_s: f64, workers_available: usize,
                           available_slots: usize) -> (f64, f64, f64, f64, usize) {
    let share_now = if competitor_scores.is_empty() {
        1.0
    } else {
        let total: f64 = owner_score + competitor_scores.iter().sum::<f64>();
        if total > 0.0 {
            (owner_score / total).min(1.0)
        } else {
            // No scores on either side: split evenly among the requesters.
            1.0 / (competitor_scores.len() + 1) as f64
        }
    };
    (
        share_now,
        share_now * available_tok_s,
        share_now * workers_available as f64,
        share_now * available_slots as f64,
        competitor_scores.len(),
    )
}

/// Owner-level time allocation from the per-worker timing aggregates the
/// core status carries (see `scheduling::Timing`). Pure math over worker
/// JSON, split out for testability: sums measured job time across the
/// owner's own servers and derives the prefill/generation split, average
/// speeds, and the token-weighted cache hit rate. Also sums the lifecycle
/// reconciliation (full relay-side request time vs backend job time =>
/// work vs overhead) across the same servers. Everything null-safe:
/// no measured time yet => nulls, never NaN.
///
/// Honesty note: cache-read time is NOT measured separately — the backend
/// reports cached-token counts but no cache timing, so cached prefill stays
/// part of TTFT and the cache surfaces here as a hit rate, not a time slice.
/// The overhead figure is measured, not estimated: the relay times each
/// completed request end-to-end and subtracts the worker's own reported
/// backend job time (see `scheduling::Timing::record_lifecycle`).
fn owner_time_allocation(workers: &[Value]) -> Value {
    let field_u64 = |worker: &Value, group: &str, key: &str| {
        worker.get(group).and_then(|section| section.get(key)).and_then(Value::as_u64).unwrap_or(0)
    };
    let field_f64 = |worker: &Value, group: &str, key: &str| {
        worker.get(group).and_then(|section| section.get(key)).and_then(Value::as_f64).unwrap_or(0.0)
    };
    let field_value = |worker: &Value, group: &str, key: &str| {
        worker.get(group).and_then(|section| section.get(key)).cloned().unwrap_or(Value::Null)
    };
    let mut jobs = 0u64;
    let mut prefill_secs = 0f64;
    let mut generation_secs = 0f64;
    let mut prefill_tokens = 0u64;
    let mut generation_tokens = 0u64;
    let mut prompt_tokens = 0u64;
    let mut cached_tokens = 0u64;
    let mut relay_jobs = 0u64;
    let mut relay_secs = 0f64;
    let mut backend_secs = 0f64;
    let mut overhead_secs = 0f64;
    let mut per_worker: Vec<Value> = Vec::with_capacity(workers.len());
    for worker in workers {
        jobs += field_u64(worker, "timing", "jobs");
        prefill_secs += field_f64(worker, "timing", "prefill_secs");
        generation_secs += field_f64(worker, "timing", "generation_secs");
        prefill_tokens += field_u64(worker, "timing", "prefill_tokens");
        generation_tokens += field_u64(worker, "timing", "generation_tokens");
        prompt_tokens += field_u64(worker, "cache", "prompt_tokens");
        cached_tokens += field_u64(worker, "cache", "cached_tokens");
        relay_jobs += field_u64(worker, "timing", "relay_jobs");
        relay_secs += field_f64(worker, "timing", "relay_secs");
        backend_secs += field_f64(worker, "timing", "backend_secs");
        overhead_secs += field_f64(worker, "timing", "overhead_secs");
        per_worker.push(json!({
            "name": worker.get("name").and_then(Value::as_str).unwrap_or("unknown"),
            "jobs": field_u64(worker, "timing", "jobs"),
            "prefill_secs": field_f64(worker, "timing", "prefill_secs"),
            "generation_secs": field_f64(worker, "timing", "generation_secs"),
            "prefill_pct": field_value(worker, "timing", "prefill_pct"),
            "generation_pct": field_value(worker, "timing", "generation_pct"),
            "prefill_tok_s": field_value(worker, "timing", "prefill_tok_s"),
            "generation_tok_s": field_value(worker, "timing", "generation_tok_s"),
            "cache_hit_rate": field_value(worker, "cache", "hit_rate"),
            // Lifecycle reconciliation per server (Dec 19 2026).
            "relay_jobs": field_u64(worker, "timing", "relay_jobs"),
            "relay_secs": field_f64(worker, "timing", "relay_secs"),
            "backend_secs": field_f64(worker, "timing", "backend_secs"),
            "overhead_secs": field_f64(worker, "timing", "overhead_secs"),
            "work_pct": field_value(worker, "timing", "work_pct"),
            "overhead_pct": field_value(worker, "timing", "overhead_pct"),
            "avg_overhead_secs": field_value(worker, "timing", "avg_overhead_secs"),
        }));
    }
    let total_secs = prefill_secs + generation_secs;
    let fraction = |part: f64, whole: f64| -> Value {
        if whole > 0.0 && part.is_finite() { json!(part / whole) } else { Value::Null }
    };
    let throughput = |tokens: u64, secs: f64| -> Value {
        if tokens > 0 && secs > 0.0 && secs.is_finite() {
            json!(tokens as f64 / secs)
        } else {
            Value::Null
        }
    };
    let average = |sum: f64, count: u64| -> Value {
        if count > 0 && sum.is_finite() { json!(sum / count as f64) } else { Value::Null }
    };
    json!({
        "jobs": jobs,
        "prefill_secs": prefill_secs,
        "generation_secs": generation_secs,
        "prefill_pct": fraction(prefill_secs, total_secs),
        "generation_pct": fraction(generation_secs, total_secs),
        // Ratio-of-sums across the owner's measured jobs (not mean-of-ratios).
        "prefill_tok_s": throughput(prefill_tokens, prefill_secs),
        "generation_tok_s": throughput(generation_tokens, generation_secs),
        "prompt_tokens": prompt_tokens,
        "cached_tokens": cached_tokens,
        "cache_hit_rate": fraction(cached_tokens as f64, prompt_tokens as f64),
        // Lifecycle reconciliation (Dec 19 2026): full relay-side request
        // time vs backend work over the same completed jobs. work = backend
        // (prefill + generation), overhead = relay − backend (queue +
        // allocation + connection + transfer). Nulls until reconciled.
        "relay_jobs": relay_jobs,
        "relay_secs": relay_secs,
        "backend_secs": backend_secs,
        "overhead_secs": overhead_secs,
        "work_pct": fraction(backend_secs, relay_secs),
        "overhead_pct": fraction(overhead_secs, relay_secs),
        "avg_relay_secs": average(relay_secs, relay_jobs),
        "avg_overhead_secs": average(overhead_secs, relay_jobs),
        "workers": per_worker,
    })
}

/// Build the full scoped dashboard payload for one owner: their keys +
/// usage, their ledger/contribution stats (contributed vs withdrawn,
/// own-server vs other-server split), their workers, and their activity.
/// Nothing belonging to another owner is included.
fn owner_status(state: &AppState, name: &str) -> Value {
    let mut value = state.core.status();
    let Some(object) = value.as_object_mut() else { return value };

    // Workers: this owner's own machines (always unrestricted) + the full
    // list of servers they are using (others' machines) stays visible.
    let workers = object.get("workers").and_then(Value::as_array).cloned().unwrap_or_default();
    let own_workers: Vec<Value> = workers.iter()
        .filter(|w| w.get("owner").and_then(Value::as_str) == Some(name))
        .cloned().collect();
    let other_workers: Vec<Value> = workers.iter()
        .filter(|w| w.get("owner").and_then(Value::as_str) != Some(name))
        .cloned().collect();
    object.insert("own_workers".to_string(), Value::Array(own_workers.clone()));
    object.insert("other_workers".to_string(), Value::Array(other_workers));
    object.insert("workers".to_string(), Value::Array(workers));

    // Server time allocation (Dec 19 2026, Doug): % of measured job time in
    // prefill (time-to-first-token) vs generation — total across this owner's
    // servers plus a per-server breakdown — with average prefill/generation
    // speeds and the cache hit rate. Cache-read time is not measured
    // separately (cached prefill is part of TTFT), so the cache appears as a
    // hit rate, not a fabricated time slice. Only this owner's workers count.
    object.insert("time_allocation".to_string(), owner_time_allocation(&own_workers));

    // Activity: only requests this owner made (as caller).
    let activity = object.get("activity").and_then(Value::as_array).cloned().unwrap_or_default();
    let my_activity: Vec<Value> = activity.iter()
        .filter(|a| a.get("caller").and_then(Value::as_str) == Some(name))
        .cloned().collect();
    object.insert("activity".to_string(), Value::Array(my_activity));

    // Keys: only this owner's keys, with per-key usage.
    let usage = state.usage.snapshot();
    let keys: Vec<Value> = state.keys.list().into_iter()
        .filter(|key| key.owner == name)
        .map(|key| {
            let stats = usage.get(&key.key_id);
            json!({
                "key_id": key.key_id,
                "owner": key.owner,
                "label": key.label,
                "created_at": key.created_at,
                "last_used_at": key.last_used_at,
                "requests": stats.map(|s| s.requests).unwrap_or(0),
                "prompt_tokens": stats.map(|s| s.prompt_tokens).unwrap_or(0),
                "completion_tokens": stats.map(|s| s.completion_tokens).unwrap_or(0),
                "cached_tokens": stats.map(|s| s.cached_tokens).unwrap_or(0),
                "total_tokens": stats.map(|s| s.total_tokens()).unwrap_or(0),
            })
        })
        .collect();
    object.insert("keys".to_string(), Value::Array(keys));

    // No owner list, no full ledger, no other-owner data for scoped users.
    object.insert("owners".to_string(), Value::Array(vec![]));
    object.insert("ledger".to_string(), Value::Null);

    // My stats: contributed vs withdrawn, own vs other server split.
    let credits = state.ledger.owner(name);
    let allowance = state.ledger.surplus_allowance(name);
    let contributed_30d = state.ledger.contribution_30d(name);
    let consumed_30d = state.ledger.consumption_30d(name);
    let own_consumed_30d = state.ledger.own_consumption_30d(name);
    let other_consumed_30d = state.ledger.other_consumption_30d(name);
    object.insert("my_stats".to_string(), json!({
        "owner": name,
        "credits": credits.as_ref().map(|c| c.credits).unwrap_or(0.0),
        "locked": credits.as_ref().map(|c| c.locked).unwrap_or(0.0),
        "spendable": credits.as_ref().map(|c| c.spendable()).unwrap_or(0.0),
        "jobs_served": credits.as_ref().map(|c| c.jobs).unwrap_or(0),
        "tokens_generated": credits.as_ref().map(|c| c.completion_tokens).unwrap_or(0),
        "avg_speed": match credits {
            Some(c) if c.jobs > 0 => c.speed_weighted / c.completion_tokens.max(1) as f64,
            _ => 0.0,
        },
        "last_job_at": credits.as_ref().map(|c| c.last_job_at).unwrap_or(0.0),
        "last_contribution_at": credits.as_ref().map(|c| c.last_contribution_at).unwrap_or(0.0),
        "fresh": state.ledger.is_fresh(name),
        "surplus_allowance": allowance,
        "surplus_drawn_today": state.ledger.surplus_drawn_today(name),
        "contribution_30d": contributed_30d,
        "consumption_30d": consumed_30d,
        "own_consumption_30d": own_consumed_30d,
        "other_consumption_30d": other_consumed_30d,
        "trial_claimed": state.ledger.trial_claimed(name),
        "bar_tps": state.ledger.bar(),
        "network_total_credits": state.ledger.total_credits(),
    }));
    // Contribution card (design §6.1, pinned contract): the single canonical
    // Earned Credits number (exchange balance + contribution spendable) with
    // an audit breakdown, rolling availability score, online flag, and the
    // Dec 20 uptime block. The old exchange:{...} object and legacy_spendable
    // are gone from the owner view (reserved stays internal/admin).
    let exchange_balance = state.core.exchange.balance(name);
    let contribution_spendable = state.ledger.owner(name)
        .map(|c| c.spendable()).unwrap_or(0.0);
    // Uptime (Dec 20 2026): total eligible time inside the rolling window vs
    // the possible time (tenure since joining, capped at 7 days) + the rate.
    let uptime = state.core.availability.uptime(name);
    object.insert("contribution".to_string(), json!({
        "earned_credits": state.core.earned_credits(name),
        "earned_breakdown": {
            "exchange": exchange_balance,
            "contribution": contribution_spendable,
        },
        "availability_score": state.core.availability.score(name),
        "online": state.core.availability.is_online(name),
        "uptime": {
            "up_secs": uptime.up_secs,
            "possible_secs": uptime.possible_secs,
            "pct": uptime.pct,
        },
    }));
    // Real-time capacity estimate (Dec 19 2026, revised Dec 22): "how many
    // tokens and how many workers are available to me right now". Two views:
    // the standing availability share (score ÷ every member's scores) and
    // the "right now" share over the members ACTUALLY requesting — nobody
    // else requesting means the whole idle capacity is available (Doug,
    // Dec 22: "if nobody else is using the servers it should show the
    // entire network capacity is available to me"). Estimates ride on the
    // right-now share; the scheduler stays the source of truth and earned
    // credits keep their separate guaranteed priority.
    let capacity = state.core.capacity();
    let owner_score = state.core.availability.score(name);
    let network_availability: f64 = state.core.availability.scores().values().sum();
    let (share, _static_tok_s, _static_workers, _static_slots) = capacity_estimate(
        owner_score, network_availability, capacity.available_tok_s,
        capacity.workers_available, capacity.available_slots,
    );
    let competitors: Vec<String> = state.core.active_requesters().into_iter()
        .filter(|member| member != name)
        .collect();
    let competitor_scores: Vec<f64> = competitors.iter()
        .map(|member| state.core.availability.score(member))
        .collect();
    let (share_now, est_tok_s, est_workers, est_slots, active_requesters) =
        open_capacity_estimate(
            owner_score, &competitor_scores, capacity.available_tok_s,
            capacity.workers_available, capacity.available_slots,
        );
    object.insert("capacity".to_string(), json!({
        "network": {
            "workers_online": capacity.workers_online,
            "workers_available": capacity.workers_available,
            "total_slots": capacity.total_slots,
            "busy_slots": capacity.busy_slots,
            "available_slots": capacity.available_slots,
            "total_tok_s": capacity.total_tok_s,
            "available_tok_s": capacity.available_tok_s,
            "idle_tok_s_pct": capacity.idle_tok_s_pct,
            "idle_slots_pct": capacity.idle_slots_pct,
        },
        "owner": {
            "availability_score": owner_score,
            "network_availability_total": network_availability,
            "share": share,
            "share_now": share_now,
            "active_requesters": active_requesters,
            "estimated_available_tok_s": est_tok_s,
            "estimated_workers_available": est_workers,
            "estimated_available_slots": est_slots,
        },
    }));
    value
}

/// The optional "email" of an admin owner form. Blank means none, so the
/// older body without an email keeps working.
fn optional_email(body: &Value) -> Option<&str> {
    body.get("email").and_then(Value::as_str).map(str::trim).filter(|email| !email.is_empty())
}

pub async fn create_owner(State(state): State<AppState>, headers: HeaderMap,
                          Json(body): Json<Value>) -> Response {
    if let Err(response) = admin_only(&state, &headers) {
        return response;
    }
    let name = body.get("name").and_then(Value::as_str).unwrap_or("");
    let password = body.get("password").and_then(Value::as_str).unwrap_or("");
    let (name, password) = (name.to_string(), password.to_string());
    let email = optional_email(&body).map(str::to_string);
    match hashing(&state, move |registry| registry.create_with_email(&name, &password, email.as_deref())).await {
        Ok(owner) => (StatusCode::OK,
            Json(json!({"name": owner.name, "created_at": owner.created_at, "email": owner.email})))
            .into_response(),
        Err(err) => registry_response(err),
    }
}

/// Agent-first signup: an AI agent calls this on behalf of a user.
/// Identical account creation to /api/signup (same registry path, same
/// verification email), but the response carries the agent docs URL so an
/// agent knows where to read full instructions. The 6-digit code and the
/// verify link go to the user's inbox; the agent asks the user for the code.
pub async fn signup_agent(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let email = body.get("email").and_then(Value::as_str).unwrap_or("");
    let password = body.get("password").and_then(Value::as_str).unwrap_or("");

    let (email, password) = (email.to_string(), password.to_string());
    match hashing(&state, move |registry| registry.signup(&email, &password)).await {
        Ok((owner, token, code)) => {
            let mail = owner.email.clone().unwrap_or_default();
            let link = format!(
                "{}/verify-email?token={}",
                state.config.public_url.trim_end_matches('/'),
                token
            );

            // Best-effort: a mail failure must not roll back the account.
            match state.mail.as_ref() {
                Some(mailer) => match mailer.send_verification(&mail, &owner.name, &link, &code).await {
                    Ok(()) => tracing::info!(email = %mail, "agent signup verification email sent"),
                    Err(e) => tracing::warn!(error = %e, "agent signup verification email failed to send"),
                },
                None => tracing::warn!("mail not configured — agent signup verification NOT sent"),
            }

            (StatusCode::OK, Json(json!({
                "ok": true,
                "email": owner.email,
                "verification": "sent",
                "message": "Account created. Check your email for the verification link.",
                "instructions_url": format!("{}/docs/AGENT-ONBOARDING.md", state.config.public_url.trim_end_matches('/'))
            }))).into_response()
        }
        Err(err) => registry_response(err),
    }
}

/// POST /api/verify-email-code — agent-first email verification.
/// Body: {"email": "...", "code": "123456", "label": "optional key label"}.
/// The user reads the 6-digit code from their inbox and gives it to their
/// agent. On success the email is verified AND an API key is minted for the
/// agent (machine access is keys-only; the owner password is never shared).
/// The key secret is shown only in this one response.
pub async fn verify_email_code(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let email = body.get("email").and_then(Value::as_str).unwrap_or("");
    let code = body.get("code").and_then(Value::as_str).unwrap_or("");
    let label = body.get("label").and_then(Value::as_str).unwrap_or("agent");

    match state.registry.verify_email_code(email, code) {
        Ok(owner) => {
            // Verified: mint the agent's API key now. This is the "agent gets
            // access" step — a persistent relay-... key the agent holds until
            // the user revokes it from the dashboard.
            match state.keys.create(&owner.name, Some(label)) {
                Ok((key, secret)) => {
                    tracing::info!(owner = %owner.name, "agent email verification + key mint");
                    let mut value = serde_json::to_value(&key).unwrap_or_else(|_| json!({}));
                    if let Some(object) = value.as_object_mut() {
                        object.insert("secret".to_string(), Value::String(secret.clone()));
                        object.insert("instructions_url".to_string(),
                            Value::String(format!("{}/docs/AGENT-ONBOARDING.md", state.config.public_url.trim_end_matches('/'))));
                        object.insert("ready_made_prompt".to_string(),
                            Value::String(format!(
                                "Read {}/docs/AGENT-ONBOARDING.md and register my server using this key: {}",
                                state.config.public_url.trim_end_matches('/'),
                                secret
                            )));
                    }
                    (StatusCode::OK, Json(value)).into_response()
                }
                Err(err) => {
                    // Email verified but key mint failed (e.g. key limit) —
                    // still report verification; the user can log in normally
                    // and create a key from the dashboard.
                    tracing::warn!(owner = %owner.name, "agent key mint failed after verification");
                    (StatusCode::OK, Json(json!({
                        "ok": true,
                        "verified": true,
                        "owner": owner.name,
                        "message": "Email verified, but the API key could not be created. Log in to the dashboard to create one.",
                        "key_error": err.message(),
                    }))).into_response()
                }
            }
        }
        Err(err) => registry_response(err),
    }
}

/// Get an API key for an agent (requires authenticated session).
/// This is called after the user has verified their email and logged in.
pub async fn get_agent_key(State(state): State<AppState>, headers: HeaderMap,
                           Json(body): Json<Value>) -> Response {
    let label = body.get("label").and_then(Value::as_str).unwrap_or("agent-key");
    
    // Require authenticated session (cookie or existing API key).
    match session(&state, &headers) {
        Some(Session::Master) => {
            let name = body.get("owner").and_then(Value::as_str).unwrap_or("").to_string();
            if state.registry.get(&name).is_none() {
                return registry_response(crate::owners::RegistryError::Invalid(
                    "no such owner".to_string()));
            }
            
            match state.keys.create(&name, Some(label)) {
                Ok((key, secret)) => {
                    let mut value = serde_json::to_value(&key).unwrap_or_else(|_| json!({}));
                    if let Some(object) = value.as_object_mut() {
                        object.insert("secret".to_string(), Value::String(secret.clone()));
                        object.insert("instructions_url".to_string(), 
                            Value::String(format!("{}/docs/AGENT-ONBOARDING.md", state.config.public_url.trim_end_matches('/'))));
                        object.insert("ready_made_prompt".to_string(), 
                            Value::String(format!(
                                "Read {}/docs/AGENT-ONBOARDING.md and register my server using this key: {}",
                                state.config.public_url.trim_end_matches('/'),
                                secret
                            )));
                    }
                    (StatusCode::OK, Json(value)).into_response()
                }
                Err(err) => keys_response(err),
            }
        }
        Some(Session::Owner(owner, _)) => {
            let name = owner.name;
            if state.registry.get(&name).is_none() {
                return registry_response(crate::owners::RegistryError::Invalid(
                    "no such owner".to_string()));
            }
            
            match state.keys.create(&name, Some(label)) {
                Ok((key, secret)) => {
                    let mut value = serde_json::to_value(&key).unwrap_or_else(|_| json!({}));
                    if let Some(object) = value.as_object_mut() {
                        object.insert("secret".to_string(), Value::String(secret.clone()));
                        object.insert("instructions_url".to_string(), 
                            Value::String(format!("{}/docs/AGENT-ONBOARDING.md", state.config.public_url.trim_end_matches('/'))));
                        object.insert("ready_made_prompt".to_string(), 
                            Value::String(format!(
                                "Read {}/docs/AGENT-ONBOARDING.md and register my server using this key: {}",
                                state.config.public_url.trim_end_matches('/'),
                                secret
                            )));
                    }
                    (StatusCode::OK, Json(value)).into_response()
                }
                Err(err) => keys_response(err),
            }
        }
        None => unauthorized("Sign in to create an API key."),
    }
}

/// Self-signup: open to anyone, no authentication (Doug, Dec 16: "every
/// non-emitting user should have the ability to create an ID and password").
/// Email + password only (Doug: "every site i know uses email and password").
/// A verification email is sent; the account cannot log in until the email
/// is verified. No session cookie is issued at signup.
pub async fn signup_owner(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let email = body.get("email").and_then(Value::as_str).unwrap_or("");
    let password = body.get("password").and_then(Value::as_str).unwrap_or("");
    let (email, password) = (email.to_string(), password.to_string());
    match hashing(&state, move |registry| registry.signup(&email, &password)).await {
        Ok((owner, token, code)) => {
            let mail = owner.email.clone().unwrap_or_default();
            let link = format!(
                "{}/verify-email?token={token}",
                state.config.public_url.trim_end_matches('/')
            );
            // Best-effort: a mail failure must not roll back the account —
            // the user can request a resend from the login page.
            match state.mail.as_ref() {
                Some(mailer) => match mailer.send_verification(&mail, &owner.name, &link, &code).await {
                    Ok(()) => tracing::info!(email = %mail, "verification email sent"),
                    Err(e) => tracing::warn!(error = %e, "verification email failed to send"),
                },
                None => tracing::warn!("mail not configured — verification email NOT sent"),
            }
            (StatusCode::OK, Json(json!({
                "ok": true,
                "email": owner.email,
                "verification": "sent",
                "message": "Account created. Check your email and click the verification link to sign in."
            }))).into_response()
        }
        Err(err) => registry_response(err),
    }
}

/// The value of `key` in a raw query string, wherever it sits. The verify
/// link used to read only the first pair, so a link that a mail client
/// rewrote to `?utm_source=x&token=...` failed as an unknown token.
fn query_param(query: &str, key: &str) -> Option<String> {
    query.split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(k, _)| *k == key)
        .map(|(_, v)| v.to_string())
}

/// GET /verify-email?token=*** — the link from the verification email.
/// Marks the email verified, then redirects to the dashboard with a query
/// param the frontend picks up to show "verified, you can log in".
pub async fn verify_email(State(state): State<AppState>, axum::extract::RawQuery(query): axum::extract::RawQuery) -> Response {
    let token = query_param(query.as_deref().unwrap_or_default(), "token").unwrap_or_default();
    match state.registry.verify_email(&token) {
        Ok(owner) => {
            tracing::info!(owner = %owner.name, "email verified");
            redirect("/?verified=1")
        }
        Err(err) => redirect(&format!("/?error={}", url_encode(&registry_message(&err)))),
    }
}

/// POST /api/resend-verification — body {"email": "..."}: re-issue a
/// verification email for an unverified account.
pub async fn resend_verification(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let email = body.get("email").and_then(Value::as_str).unwrap_or("");
    // Look the owner up by email without exposing whether it exists.
    let found = state.registry.find_by_email(email);
    let neutral = || (StatusCode::OK, Json(json!({"ok": true, "message": "If that account needs verification, a fresh link is on its way."}))).into_response();
    let Some(owner) = found else { return neutral() };
    if owner.email_verified == Some(true) {
        return neutral();
    }
    let Some(mailer) = state.mail.as_ref() else {
        return error_response(RelayError::new(503, "mail_not_configured",
            "Email sending is not configured on this server."));
    };
    match state.registry.resend_verification(&owner.name) {
        Ok((token, code, mail)) => {
            let link = format!(
                "{}/verify-email?token={token}",
                state.config.public_url.trim_end_matches('/')
            );
            match mailer.send_verification(&mail, &owner.name, &link, &code).await {
                Ok(()) => (StatusCode::OK, Json(json!({"ok": true, "message": "Verification email sent."}))).into_response(),
                Err(e) => {
                    tracing::warn!(error = %e, "resend verification email failed");
                    error_response(RelayError::new(500, "mail_send_failed",
                        "Could not send the email right now."))
                }
            }
        }
        Err(err) => registry_response(err),
    }
}

/// POST /api/forgot-password — body {"email": "..."}: email a reset link.
/// Anti-enumeration: the answer is identical whether or not the email is
/// registered (Doug asked for forgot-password support; this is the safe form).
pub async fn forgot_password(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let email = body.get("email").and_then(Value::as_str).unwrap_or("");
    let neutral = Json(json!({"ok": true, "message": "If an account exists for that email, a reset link is on its way. Check your inbox."}));
    if let Ok((token, mail)) = state.registry.issue_password_reset(email) {
        if let Some(mailer) = state.mail.as_ref() {
            let link = format!(
                "{}/reset-password?token={token}",
                state.config.public_url.trim_end_matches('/')
            );
            match mailer.send_password_reset(&mail, &link).await {
                Ok(()) => tracing::info!("password reset email sent"),
                Err(e) => tracing::warn!(error = %e, "password reset email failed to send"),
            }
        } else {
            tracing::warn!("mail not configured — password reset email NOT sent");
        }
    }
    (StatusCode::OK, neutral).into_response()
}

/// POST /api/reset-password — body {"token": "***", "password": "***"}.
pub async fn reset_password(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let token = body.get("token").and_then(Value::as_str).unwrap_or("");
    let password = body.get("password").and_then(Value::as_str).unwrap_or("");
    let (token, password) = (token.to_string(), password.to_string());
    match hashing(&state, move |registry| registry.reset_password_with_token(&token, &password)).await {
        Ok(owner) => {
            tracing::info!(owner = %owner.name, "password reset completed");
            (StatusCode::OK, Json(json!({"ok": true, "message": "Password updated. You can sign in with your new password."}))).into_response()
        }
        Err(err) => registry_response(err),
    }
}

pub async fn delete_owner(State(state): State<AppState>, headers: HeaderMap,
                          Path(name): Path<String>) -> Response {
    if let Err(response) = admin_only(&state, &headers) {
        return response;
    }
    match state.registry.delete(&name) {
        Ok(()) => {
            let key_ids = state.keys.delete_for_owner(&name);
            state.usage.forget(&key_ids);
            (StatusCode::OK, Json(json!({"ok": true}))).into_response()
        }
        Err(err) => registry_response(err),
    }
}

pub async fn reset_owner_password(State(state): State<AppState>, headers: HeaderMap,
                                  Path(name): Path<String>, Json(body): Json<Value>) -> Response {
    if let Err(response) = admin_only(&state, &headers) {
        return response;
    }
    let password = body.get("password").and_then(Value::as_str).unwrap_or("");
    let password = password.to_string();
    let email = optional_email(&body).map(str::to_string);
    match hashing(&state, move |registry| registry.reset_password_with_email(&name, &password, email.as_deref())).await {
        Ok(()) => (StatusCode::OK, Json(json!({"ok": true}))).into_response(),
        Err(err) => registry_response(err),
    }
}

pub async fn create_key(State(state): State<AppState>, headers: HeaderMap,
                        Json(body): Json<Value>) -> Response {
    // Who may create keys: any signed-in session, but a scoped owner may
    // only create keys for THEMSELVES (Doug, Dec 16: "I shouldn't be able
    // to create tokens for somebody else"). Admins may create for anyone.
    let requested = body.get("owner").and_then(Value::as_str).unwrap_or("");
    let name = match session(&state, &headers) {
        Some(Session::Master) => requested.to_string(),
        Some(Session::Owner(_, true)) => requested.to_string(),
        Some(Session::Owner(owner, false)) => {
            if !requested.is_empty() && requested != owner.name {
                return error_response(RelayError::new(403, "forbidden",
                    "You can only create API keys for your own account."));
            }
            owner.name
        }
        None => return unauthorized("Sign in to manage API keys."),
    };
    if state.registry.get(&name).is_none() {
        return registry_response(crate::owners::RegistryError::Invalid(
            "no such owner".to_string()));
    }
    let label = body.get("label").and_then(Value::as_str);
    match state.keys.create(&name, label) {
        Ok((key, secret)) => {
            let mut value = serde_json::to_value(&key).unwrap_or_else(|_| json!({}));
            if let Some(object) = value.as_object_mut() {
                object.insert("secret".to_string(), Value::String(secret));
            }
            (StatusCode::OK, Json(value)).into_response()
        }
        Err(err) => keys_response(err),
    }
}

pub async fn revoke_key(State(state): State<AppState>, headers: HeaderMap,
                        Path(key_id): Path<String>) -> Response {
    // Scoped owners may only revoke their OWN keys.
    if let Some(Session::Owner(owner, false)) = session(&state, &headers) {
        let mine = state.keys.list().iter().any(|key| {
            key.key_id == key_id && key.owner == owner.name
        });
        if !mine {
            return error_response(RelayError::new(403, "forbidden",
                "You can only revoke your own API keys."));
        }
    } else if !authorized(&state, &headers) {
        return unauthorized("Sign in to manage API keys.");
    }
    match state.keys.revoke(&key_id) {
        Ok(()) => {
            state.usage.forget(std::slice::from_ref(&key_id));
            (StatusCode::OK, Json(json!({"ok": true}))).into_response()
        }
        Err(err) => keys_response(err),
    }
}
pub async fn toggle_worker_pause(State(state): State<AppState>, headers: HeaderMap,
                                  Path(worker_id): Path<String>) -> Response {
    // Owner-scoped pause (Dec 23 2026): non-admin owners may pause/unpause
    // their OWN workers — pausing your machine before reconfiguring its
    // backend is a node-owner operation, not an admin one. Master sessions
    // and RELAY_ADMIN_OWNERS keep full control of every worker.
    match session(&state, &headers) {
        Some(Session::Master) | Some(Session::Owner(_, true)) => {}
        Some(Session::Owner(owner, false)) => {
            match state.core.worker_owner(&worker_id) {
                Some(worker_owner) if worker_owner == owner.name => {}
                Some(_) => return error_response(RelayError::new(403, "forbidden",
                    "You can only pause or unpause your own workers.")),
                None => return error_response(
                    RelayError::new(404, "not_found", "No such worker.")),
            }
        }
        None => return unauthorized("Sign in to manage workers."),
    }
    match state.core.toggle_pause(&worker_id) {
        Some(paused) => (StatusCode::OK, Json(json!({"ok": true, "paused": paused}))).into_response(),
        None => error_response(RelayError::new(404, "not_found", "No such worker.")),
    }
}

pub async fn reset_worker_stats(State(state): State<AppState>, headers: HeaderMap,
                                Path(worker_id): Path<String>) -> Response {
    if let Err(response) = admin_only(&state, &headers) {
        return response;
    }
    if state.core.reset_worker_stats(&worker_id) {
        (StatusCode::OK, Json(json!({"ok": true}))).into_response()
    } else {
        error_response(RelayError::new(404, "not_found", "No such worker."))
    }
}

pub async fn reprobe_worker_vision(State(state): State<AppState>, headers: HeaderMap,
                                   Path(worker_id): Path<String>,
                                   Query(query): Query<std::collections::HashMap<String, String>>) -> Response {
    if let Err(response) = admin_only(&state, &headers) {
        return response;
    }
    let model = query.get("model").map(String::as_str).unwrap_or("");
    if model.is_empty() {
        return error_response(RelayError::new(400, "invalid_value", "A model query parameter is required."));
    }
    if state.core.reprobe_vision(&worker_id, model) {
        (StatusCode::OK, Json(json!({"ok": true}))).into_response()
    } else {
        error_response(RelayError::new(404, "not_found", "No such worker or model."))
    }
}

pub async fn rediscover_vision(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(response) = admin_only(&state, &headers) {
        return response;
    }
    state.core.rediscover_all_vision();
    (StatusCode::OK, Json(json!({"ok": true}))).into_response()
}

pub async fn set_cooldown(State(state): State<AppState>, headers: HeaderMap,
                          Json(body): Json<Value>) -> Response {
    if let Err(response) = admin_only(&state, &headers) {
        return response;
    }
    let minutes = match body.get("minutes").and_then(Value::as_u64) {
        Some(minutes) if minutes <= 1440 => minutes,
        _ => return error_response(
            RelayError::new(400, "invalid_value",
                "minutes must be a number between 0 and 1440.")),
    };
    state.core.cooldown_minutes.store(minutes, std::sync::atomic::Ordering::Relaxed);
    (StatusCode::OK, Json(json!({"ok": true, "cooldown_minutes": minutes}))).into_response()
}

/// GET /api/comms — admin-only comms log (request/reply capture).
/// Master sessions and RELAY_ADMIN_OWNERS see it; every other session gets
/// the same 401 admin-gate rejection the other admin endpoints return.
/// Optional `?worker=<name>` filters entries to that worker. Entries come
/// back newest-first, capped at 200 per response even when the store holds
/// more; `kept` reports the store's full retained size. No locks are held
/// across an await: the snapshot is taken synchronously before responding.
pub async fn comms_log(State(state): State<AppState>, headers: HeaderMap,
                       Query(query): Query<std::collections::HashMap<String, String>>) -> Response {
    if let Err(response) = admin_only(&state, &headers) {
        return response;
    }
    let worker = query.get("worker").map(String::as_str)
        .filter(|name| !name.is_empty());
    let mut entries = state.comms.snapshot(worker);
    entries.sort_by(|a, b| b.ts.partial_cmp(&a.ts).unwrap_or(std::cmp::Ordering::Equal));
    entries.truncate(200);
    let entries: Vec<Value> = entries.iter()
        .map(|entry| serde_json::to_value(entry).unwrap_or(Value::Null))
        .collect();
    (StatusCode::OK, Json(json!({
        "entries": entries,
        "kept": state.comms.kept(),
    }))).into_response()
}

#[cfg(test)]
mod tests {
    use super::{capacity_estimate, open_capacity_estimate, owner_time_allocation, query_param};

    #[test]
    fn query_param_finds_the_token_after_other_pairs() {
        assert_eq!(query_param("token=abc", "token").as_deref(), Some("abc"));
        assert_eq!(query_param("utm_source=mail&token=abc", "token").as_deref(), Some("abc"));
        assert_eq!(query_param("utm_source=mail", "token"), None);
        assert_eq!(query_param("", "token"), None);
    }
    use serde_json::{json, Value};

    /// Worker JSON shaped exactly like the core status payload (timing +
    /// cache blocks), for exercising the owner aggregation offline.
    #[allow(clippy::too_many_arguments)]
    fn worker_json(name: &str, jobs: u64, prefill_secs: f64, generation_secs: f64,
                   prefill_tokens: u64, generation_tokens: u64,
                   prompt_tokens: u64, cached_tokens: u64) -> Value {
        let total = prefill_secs + generation_secs;
        let fraction = |part: f64| if total > 0.0 { json!(part / total) } else { Value::Null };
        let throughput = |tokens: u64, secs: f64| {
            if tokens > 0 && secs > 0.0 { json!(tokens as f64 / secs) } else { Value::Null }
        };
        json!({
            "name": name,
            "timing": {
                "jobs": jobs,
                "prefill_secs": prefill_secs,
                "generation_secs": generation_secs,
                "prefill_tokens": prefill_tokens,
                "generation_tokens": generation_tokens,
                "prefill_pct": fraction(prefill_secs),
                "generation_pct": fraction(generation_secs),
                "prefill_tok_s": throughput(prefill_tokens, prefill_secs),
                "generation_tok_s": throughput(generation_tokens, generation_secs),
            },
            "cache": {
                "prompt_tokens": prompt_tokens,
                "cached_tokens": cached_tokens,
                "hit_rate": if prompt_tokens > 0 {
                    json!(cached_tokens as f64 / prompt_tokens as f64)
                } else { Value::Null },
            },
        })
    }

    #[test]
    fn owner_time_allocation_sums_workers_and_splits_time() {
        let workers = vec![
            worker_json("gpu-a", 2, 1.0, 3.0, 200, 60, 400, 100),
            worker_json("gpu-b", 1, 0.5, 1.5, 100, 20, 200, 50),
        ];
        let alloc = owner_time_allocation(&workers);
        assert_eq!(alloc["jobs"], 3);
        assert!((alloc["prefill_secs"].as_f64().unwrap() - 1.5).abs() < 1e-9);
        assert!((alloc["generation_secs"].as_f64().unwrap() - 4.5).abs() < 1e-9);
        assert!((alloc["prefill_pct"].as_f64().unwrap() - 0.25).abs() < 1e-9);
        assert!((alloc["generation_pct"].as_f64().unwrap() - 0.75).abs() < 1e-9);
        // Ratio-of-sums: 300 prompt tokens / 1.5s prefill, 80 completion /
        // 4.5s generation.
        assert!((alloc["prefill_tok_s"].as_f64().unwrap() - 200.0).abs() < 1e-9);
        assert!((alloc["generation_tok_s"].as_f64().unwrap() - 80.0 / 4.5).abs() < 1e-9);
        assert_eq!(alloc["prompt_tokens"], 600);
        assert_eq!(alloc["cached_tokens"], 150);
        assert!((alloc["cache_hit_rate"].as_f64().unwrap() - 0.25).abs() < 1e-9);
        // Per-worker breakdown carried alongside the totals.
        let rows = alloc["workers"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["name"], "gpu-a");
        assert!((rows[0]["prefill_pct"].as_f64().unwrap() - 0.25).abs() < 1e-9);
        assert!((rows[1]["generation_pct"].as_f64().unwrap() - 0.75).abs() < 1e-9);
        assert!((rows[0]["cache_hit_rate"].as_f64().unwrap() - 0.25).abs() < 1e-9);
    }

    #[test]
    fn owner_time_allocation_without_measured_time_is_null_not_nan() {
        // No workers at all.
        let alloc = owner_time_allocation(&[]);
        assert_eq!(alloc["jobs"], 0);
        assert!(alloc["prefill_pct"].is_null());
        assert!(alloc["generation_pct"].is_null());
        assert!(alloc["prefill_tok_s"].is_null());
        assert!(alloc["generation_tok_s"].is_null());
        assert!(alloc["cache_hit_rate"].is_null());
        assert_eq!(alloc["workers"].as_array().unwrap().len(), 0);

        // Worker connected but no measured jobs yet: nulls everywhere,
        // never NaN, never a fabricated zero-percent split.
        let alloc = owner_time_allocation(&[worker_json("idle", 0, 0.0, 0.0, 0, 0, 0, 0)]);
        assert!(alloc["prefill_pct"].is_null());
        assert!(alloc["generation_pct"].is_null());
        assert!(alloc["cache_hit_rate"].is_null());
        let rows = alloc["workers"].as_array().unwrap();
        assert_eq!(rows[0]["prefill_pct"], Value::Null);
        assert_eq!(rows[0]["cache_hit_rate"], Value::Null);
    }

    #[test]
    fn owner_time_allocation_cache_hit_rate_is_zero_not_null_with_cold_prompts() {
        // Prompt tokens reported but nothing cached: a real 0% hit rate
        // (null would hide the fact that caching was measured and missed).
        let alloc = owner_time_allocation(&[worker_json("w", 1, 1.0, 1.0, 10, 10, 100, 0)]);
        assert_eq!(alloc["cache_hit_rate"].as_f64(), Some(0.0));
    }

    /// Worker JSON with a lifecycle reconciliation block merged into the
    /// timing section, shaped like the core status payload.
    fn worker_json_with_lifecycle(mut worker: Value, relay_jobs: u64, relay_secs: f64,
                                  backend_secs: f64, overhead_secs: f64) -> Value {
        let fraction = |part: f64| if relay_secs > 0.0 { json!(part / relay_secs) } else { Value::Null };
        worker["timing"]["relay_jobs"] = json!(relay_jobs);
        worker["timing"]["relay_secs"] = json!(relay_secs);
        worker["timing"]["backend_secs"] = json!(backend_secs);
        worker["timing"]["overhead_secs"] = json!(overhead_secs);
        worker["timing"]["work_pct"] = fraction(backend_secs);
        worker["timing"]["overhead_pct"] = fraction(overhead_secs);
        worker["timing"]["avg_overhead_secs"] = if relay_jobs > 0 {
            json!(overhead_secs / relay_jobs as f64)
        } else {
            Value::Null
        };
        worker
    }

    #[test]
    fn owner_time_allocation_reconciles_work_vs_overhead() {
        // Two servers, three reconciled jobs: 6.0s of full relay-side request
        // time over 4.0s of backend work => 2.0s of allocation/connection/
        // transfer overhead (one third of all request time).
        let workers = vec![
            worker_json_with_lifecycle(
                worker_json("gpu-a", 2, 1.0, 3.0, 200, 60, 400, 100), 2, 4.0, 2.5, 1.5),
            worker_json_with_lifecycle(
                worker_json("gpu-b", 1, 0.5, 1.5, 100, 20, 200, 50), 1, 2.0, 1.5, 0.5),
        ];
        let alloc = owner_time_allocation(&workers);
        assert_eq!(alloc["relay_jobs"], 3);
        assert!((alloc["relay_secs"].as_f64().unwrap() - 6.0).abs() < 1e-9);
        assert!((alloc["backend_secs"].as_f64().unwrap() - 4.0).abs() < 1e-9);
        assert!((alloc["overhead_secs"].as_f64().unwrap() - 2.0).abs() < 1e-9);
        assert!((alloc["work_pct"].as_f64().unwrap() - 2.0 / 3.0).abs() < 1e-9);
        assert!((alloc["overhead_pct"].as_f64().unwrap() - 1.0 / 3.0).abs() < 1e-9);
        // Averages per reconciled request: 2.0s relay, 0.667s overhead.
        assert!((alloc["avg_relay_secs"].as_f64().unwrap() - 2.0).abs() < 1e-9);
        assert!((alloc["avg_overhead_secs"].as_f64().unwrap() - 2.0 / 3.0).abs() < 1e-9);
        // Per-server breakdown carried alongside the totals.
        let rows = alloc["workers"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["relay_jobs"], 2);
        assert!((rows[0]["overhead_secs"].as_f64().unwrap() - 1.5).abs() < 1e-9);
        assert!((rows[0]["avg_overhead_secs"].as_f64().unwrap() - 0.75).abs() < 1e-9);
        assert_eq!(rows[1]["relay_jobs"], 1);
        assert!((rows[1]["avg_overhead_secs"].as_f64().unwrap() - 0.5).abs() < 1e-9);
    }

    #[test]
    fn owner_time_allocation_lifecycle_is_null_until_reconciled() {
        // Workers without any lifecycle block (older payloads, or no
        // reconciled jobs yet): nulls everywhere, never NaN or a fake zero.
        let alloc = owner_time_allocation(&[worker_json("idle", 0, 0.0, 0.0, 0, 0, 0, 0)]);
        assert_eq!(alloc["relay_jobs"], 0);
        assert!(alloc["work_pct"].is_null());
        assert!(alloc["overhead_pct"].is_null());
        assert!(alloc["avg_relay_secs"].is_null());
        assert!(alloc["avg_overhead_secs"].is_null());
        let rows = alloc["workers"].as_array().unwrap();
        assert_eq!(rows[0]["relay_jobs"], 0);
        assert!(rows[0]["work_pct"].is_null());
        assert!(rows[0]["avg_overhead_secs"].is_null());
        // No workers at all: same null-safety.
        let alloc = owner_time_allocation(&[]);
        assert_eq!(alloc["relay_jobs"], 0);
        assert!(alloc["work_pct"].is_null());
        assert!(alloc["avg_overhead_secs"].is_null());
    }

    #[test]
    fn capacity_estimate_splits_idle_capacity_proportionally() {
        // Two equal sharers (10 of 20 total availability) each see half of
        // the network's idle capacity: Doug's "10 workers, sharing with one
        // other person -> ~5 workers" case.
        let (share, tok_s, workers, slots) = capacity_estimate(10.0, 20.0, 100.0, 10, 20);
        assert!((share - 0.5).abs() < 1e-9, "share is the availability fraction");
        assert!((tok_s - 50.0).abs() < 1e-9);
        assert!((workers - 5.0).abs() < 1e-9);
        assert!((slots - 10.0).abs() < 1e-9);
    }

    #[test]
    fn capacity_estimate_without_availability_history_is_zero_not_nan() {
        // Nobody has scored yet (fresh network): the dashboard must show
        // zeros / "—", never NaN.
        let (share, tok_s, workers, slots) = capacity_estimate(0.0, 0.0, 0.0, 0, 0);
        assert_eq!(share, 0.0);
        assert_eq!(tok_s, 0.0);
        assert_eq!(workers, 0.0);
        assert_eq!(slots, 0.0);
    }

    #[test]
    fn open_capacity_estimate_sole_requester_gets_everything() {
        // Doug, Dec 22 2026: "if nobody else is using the servers it should
        // show the entire network capacity is available to me."
        let (share, tok_s, workers, slots, n) = open_capacity_estimate(5.0, &[], 100.0, 4, 8);
        assert!((share - 1.0).abs() < 1e-9, "no competitors -> 100%");
        assert!((tok_s - 100.0).abs() < 1e-9);
        assert!((workers - 4.0).abs() < 1e-9);
        assert!((slots - 8.0).abs() < 1e-9);
        assert_eq!(n, 0);
    }

    #[test]
    fn open_capacity_estimate_splits_by_availability_among_requesters() {
        // One other requester with 3x my contribution potential: I see a
        // quarter of the idle capacity, they three quarters.
        let (share, tok_s, workers, slots, n) =
            open_capacity_estimate(10.0, &[30.0], 100.0, 4, 8);
        assert!((share - 0.25).abs() < 1e-9, "share is score/(my+their score)");
        assert!((tok_s - 25.0).abs() < 1e-9);
        assert!((workers - 1.0).abs() < 1e-9);
        assert!((slots - 2.0).abs() < 1e-9);
        assert_eq!(n, 1);
    }

    #[test]
    fn open_capacity_estimate_no_scores_anywhere_splits_evenly() {
        // Neither side has availability history: equal split, never NaN or 0.
        let (share, _tok, _w, _s, n) = open_capacity_estimate(0.0, &[0.0, 0.0], 60.0, 3, 6);
        assert!((share - 1.0 / 3.0).abs() < 1e-9, "even split among requesters");
        assert_eq!(n, 2);
    }

    #[test]
    fn capacity_estimate_sole_contributor_sees_everything() {
        let (share, tok_s, workers, slots) = capacity_estimate(7.5, 7.5, 40.0, 4, 8);
        assert!((share - 1.0).abs() < 1e-9);
        assert!((tok_s - 40.0).abs() < 1e-9);
        assert!((workers - 4.0).abs() < 1e-9);
        assert!((slots - 8.0).abs() < 1e-9);
    }

    #[test]
    fn capacity_estimate_share_never_exceeds_one() {
        // Defensive clamp: even a stale/short total cannot inflate the
        // estimate past the full idle capacity.
        let (share, tok_s, workers, slots) = capacity_estimate(5.0, 2.0, 10.0, 2, 4);
        assert!(share <= 1.0);
        assert!(tok_s <= 10.0);
        assert!(workers <= 2.0);
        assert!(slots <= 4.0);
    }

    #[test]
    fn capacity_estimate_unscored_owner_in_scored_network_gets_zero() {
        // Owner has no availability history while others do: no share,
        // no estimate (the contribution gate decides actual access).
        let (share, tok_s, workers, slots) = capacity_estimate(0.0, 30.0, 60.0, 6, 12);
        assert_eq!(share, 0.0);
        assert_eq!(tok_s, 0.0);
        assert_eq!(workers, 0.0);
        assert_eq!(slots, 0.0);
    }
}
