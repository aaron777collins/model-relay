const byId = id => document.getElementById(id);
const time = new Intl.DateTimeFormat(undefined, { timeStyle: 'medium' });
let sessionEpoch = 0;
let generation;
// The /api/status load in flight, if any (see refresh()).
let refreshing = null;
let lastStatus = null;
// Per-user dashboard session (Dec 16): {role: 'admin'|'user', owner: name|null}.
// null until /api/me resolves after login.
let mySession = null;
let loginMode = 'owner';

function setText(id, value) { byId(id).textContent = value; }

// The text of a failed hub answer: {"error": {"message": ...}}, or a bare
// string in "error" from an older hub. Falls back when there is neither.
function errorMessage(body, fallback) {
  const error = body?.error;
  return (typeof error === 'string' ? error : error?.message) || fallback;
}

async function api(path, options) {
  const response = await fetch(path, options);
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    const error = new Error(errorMessage(body, `Request failed (${response.status}).`));
    error.status = response.status;
    error.code = body?.error?.code;
    throw error;
  }
  return response;
}

function showSignin() {
  byId('landing').hidden = true;
  byId('console').hidden = true;
  byId('signin').hidden = false;
}

function loggedOut() {
  sessionEpoch += 1;
  mySession = null;
  generation?.abort();
  clearSessionViews();
  // Stay on the public landing page; the signin view opens only via the Log in buttons.
  byId('console').hidden = true;
  byId('signin').hidden = true;
  byId('landing').hidden = false;
}

// What one account saw must not show to the next one signed in to this tab:
// a new key's secret and its snippets, the playground's key and answer, and
// the admin communication log (it loads fresh the next time it is opened).
function clearSessionViews() {
  for (const id of ['key-secret', 'key-getstarted', 'completion']) {
    const element = byId(id);
    if (element) element.hidden = true;
  }
  for (const id of ['key-secret-value', 'key-snippet-pi', 'key-snippet-hermes',
    'key-snippet-generic', 'key-feedback', 'completion', 'comms-error', 'comms-note']) {
    const element = byId(id);
    if (element) element.textContent = '';
  }
  const bearer = byId('bearer');
  if (bearer) bearer.value = '';
  byId('comms-rows')?.replaceChildren();
  setCommsOpen(false);
  commsOpened = false;
}

// Landing page: the dashboard front door. Log in buttons reveal the signin
// view; on success relay.js swaps to the console.
function showLanding() {
  byId('landing').hidden = false;
  byId('console').hidden = true;
  byId('signin').hidden = true;
}

for (const id of ['landing-login', 'hero-login', 'footer-login']) {
  byId(id)?.addEventListener('click', () => {
    showSignin();
    byId('password')?.focus();
  });
}

// Sign-in modes: sign in (EMAIL + password — Doug, Dec 16: "every site i
// know uses email and password"), or create account (self-signup). Owner
// mode is the default. The shared dashboard password logs in through this
// same form with any email (the server issues an admin session) — the
// separate "Master password" tab was removed Dec 20 (Doug: it should not
// be an obvious option).
function setLoginMode(mode) {
  loginMode = mode;
  byId('mode-owner').classList.toggle('active', mode === 'owner');
  byId('mode-signup').classList.toggle('active', mode === 'signup');
  byId('signup-confirm-row').hidden = mode !== 'signup';
  byId('login-email').autocomplete = 'email';
  byId('password').autocomplete = mode === 'signup' ? 'new-password' : 'current-password';
  byId('login-submit').textContent = mode === 'signup' ? 'Create account' : 'Sign in';
  setText('login-error', '');
  byId('signin-resend-verify').hidden = true;
}
byId('mode-owner').addEventListener('click', () => setLoginMode('owner'));
byId('mode-signup').addEventListener('click', () => setLoginMode('signup'));

// Apply the role to the console chrome: scoped users only ever see their
// own data (the server already strips everything else out of /api/status).
function applyRole(role, owner) {
  mySession = { role, owner };
  const admin = role === 'admin';
  // My stats comes only with the scoped payload (my_stats), so an admin,
  // even one listed in RELAY_ADMIN_OWNERS, sees neither the link nor the
  // section.
  byId('nav-mystats').hidden = admin;
  byId('mystats').hidden = admin;
  byId('nav-owners').hidden = !admin;
  byId('owners').hidden = !admin;
  byId('nav-ledger').hidden = !admin;
  byId('ledger').hidden = !admin;
  // Capacity table + contribution table are admin-only panels; the owner
  // view gets its own contribution card inside My stats instead. Hidden
  // here on role; render() reveals them again when the payload has data.
  byId('nav-capacity').hidden = !admin;
  byId('capacity').hidden = !admin;
  byId('nav-contribution').hidden = !admin;
  byId('contribution').hidden = !admin;
  // Admin-only Communication logs panel (collapsed by default) — scoped
  // users never see it; /api/comms would reject them anyway.
  byId('nav-comms').hidden = !admin;
  byId('comms').hidden = !admin;
  // Worker table Stats column (per-worker reset) is admin-only.
  const statsHead = byId('worker-stats-head');
  if (statsHead) statsHead.hidden = !admin;
  // Role change also resets the admin-only critical banner (hidden until the
  // admin render path paints a non-empty "critical" array).
  if (!admin) {
    const critBanner = byId('critical-banner');
    if (critBanner) {
      critBanner.hidden = true;
      critBanner.replaceChildren();
    }
  }
  // Key owner select: scoped users create keys for themselves only.
  byId('key-owner').hidden = !admin;
  byId('identity-line').textContent = !owner
    ? 'Owner-prioritized capacity and request activity'
    : admin
      ? `Signed in as ${owner} (admin): every owner's capacity and request activity`
      : `Signed in as ${owner}: your own stats and capacity`;
}

function tag(label, style = '') {
  const element = document.createElement('span');
  element.className = `tag ${style}`;
  element.textContent = label;
  return element;
}

function row(values) {
  const element = document.createElement('tr');
  for (const value of values) element.insertCell().append(value);
  return element;
}

function emptyRow(text, columns) {
  const element = row([text]);
  element.firstChild.colSpan = columns;
  element.firstChild.className = 'empty';
  return element;
}

function speed(value) {
  return value && value > 0 ? Number(value).toFixed(1) : '—';
}

// Humanized tok/s rate: one decimal below 1000, k at/above 1000. The
// threshold is tested on the rounded text, so 999.96 reads "1k", not "1000.0".
function fmtRate(value) {
  if (!Number.isFinite(value) || value <= 0) return null;
  const text = value.toFixed(1);
  if (Number(text) < 1000) return text;
  return `${Number((value / 1000).toFixed(1))}k`;
}

// Speed cell with a hover tooltip; `emphasis` marks the Effective column
// (the speed credits are actually paid on) with the accent style.
function speedCell(value, title, emphasis = false) {
  const cell = document.createElement('span');
  cell.textContent = speed(value);
  cell.title = title;
  if (emphasis) cell.className = 'speed-effective';
  return cell;
}

// Small "Client N" chip; hovering reveals the underlying cache key (explicit
// header value or derived SHA-256). Keys only ever appear on hover — the
// table itself stays scannable and screenshot-safe.
function clientChip(number, cacheKey) {
  if (!number) return '—';
  const chip = document.createElement('span');
  chip.className = 'tag';
  chip.textContent = `Client ${number}`;
  if (cacheKey) {
    chip.title = `Cache key: ${cacheKey}`;
  } else {
    chip.title = 'No cache key for this request';
  }
  return chip;
}

// A whole number for a table cell. `|| 0` turns -0 into 0: the hub can send
// -0.0 (an empty sum in Rust) and Math.round(-0.3) is -0, and both would
// otherwise print as "-0". Anything that is not a number counts as 0.
function roundedCount(value) {
  return (Math.round(Number(value)) || 0).toLocaleString();
}

function renderLedger(ledger) {
  const bar = ledger?.bar_tps;
  setText('ledger-bar', bar ? `${bar.toFixed(1)} tok/s` : '—');
  const owners = ledger?.owners || [];
  const total = owners.reduce((sum, o) => sum + (o.credits || 0), 0);
  setText('ledger-total', roundedCount(total));
  const surplus = ledger?.surplus || {};
  if (surplus.drawn !== undefined) {
    setText('ledger-surplus',
      `${roundedCount(surplus.drawn)} / ${roundedCount(surplus.generated)}`);
  }
  const trial = ledger?.trial || {};
  if (trial.pool !== undefined) {
    setText('ledger-trial',
      `${roundedCount(trial.pool)} credits (grant: ${roundedCount(trial.grant)})`);
  }
  const rows = owners
    .slice()
    .sort((a, b) => (b.credits || 0) - (a.credits || 0))
    .map(o => {
      const share = total > 0 ? ((o.credits || 0) / total * 100).toFixed(1) + '%' : '—';
      const vsBar = bar && o.avg_speed ? `${(o.avg_speed / bar).toFixed(2)}×` : '—';
      return row([
        o.owner,
        roundedCount(o.credits),
        share,
        roundedCount(o.jobs),
        roundedCount(o.completion_tokens),
        o.avg_speed ? `${o.avg_speed.toFixed(1)} tok/s` : '—',
        vsBar,
        o.last_job_at ? time.format(o.last_job_at * 1000) : '—',
      ]);
    });
  if (!rows.length) rows.push(emptyRow('No contributions recorded yet.', 8));
  byId('ledger-rows').replaceChildren(...rows);
}

function renderMyStats(stats) {
  if (!stats) return;
  byId('ms-credits').textContent = roundedCount(stats.credits);
  byId('ms-jobs').textContent = roundedCount(stats.jobs_served);
  byId('ms-generated').textContent = roundedCount(stats.tokens_generated);
  byId('ms-avg-speed').textContent =
    stats.avg_speed ? `${stats.avg_speed.toFixed(1)} tok/s` : '—';
  byId('ms-bar').textContent =
    stats.bar_tps ? `${stats.bar_tps.toFixed(1)} tok/s` : '—';
  byId('ms-fresh').textContent = stats.fresh ? 'Active' : 'Expired — contribute to refresh';
  byId('ms-contributed').textContent = roundedCount(stats.contribution_30d);
  byId('ms-other').textContent = roundedCount(stats.other_consumption_30d);
  byId('ms-own').textContent = roundedCount(stats.own_consumption_30d);
  byId('ms-allowance').textContent = roundedCount(stats.surplus_allowance);
  byId('ms-drawn-today').textContent = roundedCount(stats.surplus_drawn_today);
}

// --- Capacity + contribution panels -------------------------------------
// Rendered from the "capacity" and "contribution" keys the admin /api/status
// payload gained; the owner-scoped view carries a different "contribution"
// shape. Every field is optional: missing/null data hides the panel cleanly
// instead of crashing or printing "undefined".
const fmtNum = (value, digits = 0) => {
  const n = Number(value);
  return Number.isFinite(n) ? n.toFixed(digits) : null;
};
const fmtAmount = value => {
  const n = Number(value);
  return Number.isFinite(n) ? roundedCount(n) : '—';
};
// Rounds once to the smallest unit shown, then splits, so a value just under
// a boundary carries over: 3599.6 s is "1h 0m", never "60m" or "1h 60m".
const fmtDuration = secs => {
  const n = Number(secs);
  if (!Number.isFinite(n) || n <= 0) return '—';
  const s = Math.round(n);
  if (s < 60) return `${s}s`;
  const m = Math.round(n / 60);
  if (m < 60) return `${m}m`;
  if (m < 24 * 60) return `${Math.floor(m / 60)}h ${m % 60}m`;
  const h = Math.round(n / 3600);
  const d = Math.floor(h / 24);
  return h % 24 ? `${d}d ${h % 24}h` : `${d}d`;
};

function renderCapacity(capacity) {
  const section = byId('capacity');
  const row = byId('capacity-row');
  if (!section || !row) return;
  const nav = byId('nav-capacity');
  const setVisible = visible => {
    section.hidden = !visible;
    if (nav) nav.hidden = !visible;
  };
  if (!capacity || typeof capacity !== 'object' || Array.isArray(capacity)) {
    setVisible(false);
    return;
  }
  const metrics = [
    { label: 'Throughput', free: capacity.available_tok_s, total: capacity.total_tok_s, digits: 1, unit: 'tok/s free', pct: Number(capacity.total_tok_s) > 0 ? capacity.idle_tok_s_pct : null },
    { label: 'Workers', free: capacity.workers_available, total: capacity.workers_online, digits: 0, unit: 'workers idle', pct: null },
    { label: 'Slots', free: capacity.available_slots, total: capacity.total_slots, digits: 0, unit: 'slots free', pct: capacity.idle_slots_pct },
  ];
  const pctOf = m => {
    if (m.pct != null && Number.isFinite(Number(m.pct))) return Number(m.pct);
    const f = Number(m.free);
    const t = Number(m.total);
    return (Number.isFinite(f) && Number.isFinite(t) && t > 0) ? (f / t * 100) : null;
  };
  row.replaceChildren();
  let shown = 0;
  for (const metric of metrics) {
    const free = fmtNum(metric.free, metric.digits);
    const total = fmtNum(metric.total, metric.digits);
    if (free === null && total === null) continue;
    const article = document.createElement('article');
    const label = document.createElement('p');
    label.textContent = metric.label;
    const value = document.createElement('strong');
    value.textContent = `${free ?? '—'} / ${total ?? '—'}`;
    const unit = document.createElement('p');
    const pct = pctOf(metric);
    unit.textContent = pct === null ? metric.unit : `${metric.unit} · ${Math.round(pct)}% idle`;
    article.append(label, value, unit);
    row.append(article);
    shown += 1;
  }
  setVisible(shown > 0);
}

function renderAdminContribution(contribution) {
  const section = byId('contribution');
  const tbody = byId('contribution-rows');
  const abuseRow = byId('abuse-row');
  if (!section || !tbody) return;
  if (!contribution || typeof contribution !== 'object' || Array.isArray(contribution)) {
    section.hidden = true;
    const nav = byId('nav-contribution');
    if (nav) nav.hidden = true;
    return;
  }
  section.hidden = false;
  const nav = byId('nav-contribution');
  if (nav) nav.hidden = false;
  if (abuseRow) {
    abuseRow.replaceChildren();
    const abuse = contribution.abuse && typeof contribution.abuse === 'object' ? contribution.abuse : {};
    // The hub's counts (AbuseMonitor::summary_json) sit under abuse.summary.
    // Self-service is normal use, not a warning, so it shows muted.
    const summary = abuse.summary && typeof abuse.summary === 'object' ? abuse.summary : {};
    let any = false;
    for (const [key, label, style] of [
      ['duplicate_count', 'Duplicates', 'warning'],
      ['open_flags', 'Open flags', 'warning'],
      ['self_service_count', 'Self-service', 'muted'],
    ]) {
      const count = Number(summary[key]);
      if (Number.isFinite(count) && count > 0) {
        abuseRow.append(tag(`${label}: ${count}`, style));
        any = true;
      }
    }
    for (const flag of Array.isArray(abuse.flags) ? abuse.flags : []) {
      const text = typeof flag === 'string'
        ? flag
        : flag && typeof flag === 'object'
          ? (flag.message || flag.reason || flag.detail || flag.code || null)
          : null;
      if (text) {
        abuseRow.append(tag(String(text), 'muted'));
        any = true;
      }
    }
    abuseRow.hidden = !any;
  }
  tbody.replaceChildren();
  const owners = Array.isArray(contribution.owners) ? contribution.owners : [];
  if (!owners.length) {
    tbody.append(emptyRow('No contribution data yet.', 7));
    return;
  }
  for (const owner of owners) {
    const name = document.createElement('span');
    const dot = document.createElement('span');
    dot.className = 'status-dot ' + (owner.online ? 'on' : 'off');
    dot.title = owner.online ? 'Online' : 'Offline';
    name.append(dot, document.createTextNode(String(owner.owner ?? 'unknown')));
    const uptimePct = owner.uptime_pct == null ? NaN : Number(owner.uptime_pct);
    const breakdown = owner.earned_breakdown && typeof owner.earned_breakdown === 'object'
      ? owner.earned_breakdown : {};
    const earnedCell = document.createElement('span');
    earnedCell.textContent = fmtAmount(owner.earned_credits);
    earnedCell.title = `Exchange: ${fmtAmount(breakdown.exchange)} + Contribution: ${fmtAmount(breakdown.contribution)}`;
    tbody.append(row([
      name,
      fmtNum(owner.availability_score, 1) ?? '—',
      Number.isFinite(uptimePct) ? `${Math.round(uptimePct)}%` : '—',
      earnedCell,
      fmtAmount(owner.supplied_total),
      fmtAmount(owner.consumed_total),
      fmtAmount(owner.reserved),
    ]));
  }
}

function renderOwnerContribution(contribution) {
  const group = byId('owner-contribution');
  if (!group) return;
  const valid = contribution && typeof contribution === 'object' && !Array.isArray(contribution)
    && Number.isFinite(Number(contribution.earned_credits));
  if (!valid) {
    group.hidden = true;
    return;
  }
  group.hidden = false;
  setText('oc-score', fmtNum(contribution.availability_score, 1) ?? '—');
  const breakdown = contribution.earned_breakdown && typeof contribution.earned_breakdown === 'object'
    ? contribution.earned_breakdown : {};
  const earned = byId('oc-earned');
  if (earned) {
    earned.textContent = fmtAmount(contribution.earned_credits);
    earned.title = `Exchange: ${fmtAmount(breakdown.exchange)} · Contribution: ${fmtAmount(breakdown.contribution)}`;
  }
  const status = byId('oc-status');
  if (status) {
    status.replaceChildren();
    const dot = document.createElement('span');
    dot.className = 'status-dot ' + (contribution.online ? 'on' : 'off');
    status.append(dot, document.createTextNode(contribution.online ? 'Online' : 'Offline'));
  }
  // Uptime (Dec 20 2026): total eligible time vs the possible time (tenure
  // since joining, capped at 7 days) + the percentage. Missing/null -> "—".
  const uptime = contribution.uptime && typeof contribution.uptime === 'object'
    ? contribution.uptime : null;
  if (uptime) {
    setText('oc-uptime-up', fmtDuration(uptime.up_secs));
    setText('oc-uptime-possible', fmtDuration(uptime.possible_secs));
    const uptimePct = uptime.pct == null ? NaN : Number(uptime.pct);
    setText('oc-uptime-pct', Number.isFinite(uptimePct) ? `${Math.round(uptimePct)}%` : '—');
  }
}

// Owner capacity estimate (Dec 19 2026): Doug's "how many tokens and how many
// workers are available to me right now" question. The server computes a
// proportional estimate from the owner's 7-day availability share of total
// network availability (share x idle network capacity); this only renders it.
// Missing data or zero availability history shows "—" instead of guessing.
function renderOwnerCapacity(capacity) {
  const block = byId('oc-capacity-estimate');
  if (!block) return;
  const isObject = value => value && typeof value === 'object' && !Array.isArray(value);
  const owner = isObject(capacity) && isObject(capacity.owner) ? capacity.owner : null;
  if (!owner) {
    block.hidden = true;
    return;
  }
  block.hidden = false;
  // Share is only meaningful once there is availability history to divide.
  const total = Number(owner.network_availability_total);
  const share = Number(owner.share);
  setText('oc-share', Number.isFinite(total) && total > 0 && Number.isFinite(share)
    ? `${(share * 100).toFixed(1)}%` : '—');
  // Right-now share (Dec 22 2026): the competition set is the members
  // actually requesting, so a sole requester sees 100% of idle capacity.
  const shareNow = Number(owner.share_now);
  const activeCount = Number(owner.active_requesters);
  const shareNowTile = byId('oc-share-now');
  if (Number.isFinite(shareNow)) {
    setText('oc-share-now', `${Math.round(shareNow * 100)}%`);
    if (shareNowTile && Number.isFinite(activeCount)) {
      shareNowTile.title = activeCount === 0
        ? 'Nobody else is requesting right now — all of the network\'s idle capacity is available to you.'
        : `${activeCount} other member${activeCount === 1 ? '' : 's'} requesting right now — idle capacity splits by contribution potential (uptime × measured speed).`;
    }
  } else {
    setText('oc-share-now', '—');
  }
  // Network right now (Dec 20 2026): live idle share of the pool and how
  // many nodes have a free slot — the "what is available to me at this
  // moment" context above the fair-share estimate.
  const network = isObject(capacity.network) ? capacity.network : null;
  if (network) {
    // Throughput-based idle share is only meaningful once a chat job has been
    // measured since the relay started (after a restart workers have no
    // samples yet — measured_tok_s 0) — show "—" rather than a false 0%.
    const totalTok = Number(network.total_tok_s);
    const idlePct = network.idle_tok_s_pct == null ? NaN : Number(network.idle_tok_s_pct);
    setText('oc-net-idle', Number.isFinite(totalTok) && totalTok > 0 && Number.isFinite(idlePct)
      ? `${Math.round(idlePct)}%` : '—');
    const avail = Number(network.workers_available);
    const online = Number(network.workers_online);
    setText('oc-net-nodes', Number.isFinite(avail) && Number.isFinite(online)
      ? `${avail} of ${online}` : '—');
  }
  const estTok = Number(owner.estimated_available_tok_s);
  setText('oc-est-tok', Number.isFinite(estTok)
    ? `~${Math.round(estTok).toLocaleString()} tok/s` : '—');
  const estWorkers = Number(owner.estimated_workers_available);
  setText('oc-est-workers', Number.isFinite(estWorkers) ? `~${estWorkers.toFixed(1)}` : '—');
  const estSlots = Number(owner.estimated_available_slots);
  setText('oc-est-slots', Number.isFinite(estSlots) ? `~${estSlots.toFixed(1)}` : '—');
}

// Server time allocation (Dec 19 2026): Doug's "where does my compute time
// actually go" view — % of measured job time in prefill (time-to-first-token)
// vs generation, totaled across the owner's servers and broken out per
// server, plus average speeds and the cache hit rate. Cache-read time is not
// measured separately (the backend reports cached-token counts but no cache
// timing), so the cache surfaces as a hit rate, not a time slice — the
// tooltips say exactly that.
function pctText(value) {
  if (value == null) return '—';
  const n = Number(value);
  return Number.isFinite(n) ? `${(n * 100).toFixed(1)}%` : '—';
}

function tokText(value) {
  if (value == null) return '—';
  const n = Number(value);
  return Number.isFinite(n) ? `${n.toFixed(1)} tok/s` : '—';
}

function secText(value) {
  if (value == null) return '—';
  const n = Number(value);
  return Number.isFinite(n) ? `${n.toFixed(2)}s` : '—';
}

function renderTimeAllocation(alloc) {
  const group = byId('server-time');
  if (!group) return;
  const valid = alloc && typeof alloc === 'object' && !Array.isArray(alloc);
  if (!valid) {
    group.hidden = true;
    return;
  }
  group.hidden = false;
  const jobs = Number(alloc.jobs) || 0;
  const prefillPct = Number(alloc.prefill_pct);
  const generationPct = Number(alloc.generation_pct);
  const bar = byId('alloc-bar');
  if (bar) {
    if (jobs > 0 && Number.isFinite(prefillPct) && Number.isFinite(generationPct)) {
      bar.hidden = false;
      byId('alloc-prefill-seg').style.width = `${(prefillPct * 100).toFixed(1)}%`;
      byId('alloc-gen-seg').style.width = `${(generationPct * 100).toFixed(1)}%`;
    } else {
      bar.hidden = true;
    }
  }
  setText('st-prefill-pct', pctText(alloc.prefill_pct));
  setText('st-gen-pct', pctText(alloc.generation_pct));
  setText('st-cache-pct', pctText(alloc.cache_hit_rate));
  setText('st-prefill-tok', tokText(alloc.prefill_tok_s));
  setText('st-gen-tok', tokText(alloc.generation_tok_s));
  // Work vs overhead reconciliation (Dec 19): the full relay-side request
  // time split into backend work (prefill + generation) and non-GPU overhead
  // (queue + allocation + connection + transfer). Measured per completed
  // request; hidden until at least one job is reconciled — never a guess.
  const relayJobs = Number(alloc.relay_jobs) || 0;
  const workPct = Number(alloc.work_pct);
  const overheadPct = Number(alloc.overhead_pct);
  const reconReady = relayJobs > 0 && Number.isFinite(workPct) && Number.isFinite(overheadPct);
  const reconBar = byId('recon-bar');
  if (reconBar) {
    if (reconReady) {
      reconBar.hidden = false;
      byId('recon-work-seg').style.width = `${(workPct * 100).toFixed(1)}%`;
      byId('recon-overhead-seg').style.width = `${(overheadPct * 100).toFixed(1)}%`;
    } else {
      reconBar.hidden = true;
    }
  }
  for (const id of ['recon-head', 'recon-legend', 'recon-stats']) {
    const element = byId(id);
    if (element) element.hidden = !reconReady;
  }
  setText('st-work-pct', pctText(alloc.work_pct));
  setText('st-overhead-pct', pctText(alloc.overhead_pct));
  setText('st-overhead-avg', secText(alloc.avg_overhead_secs));
  const tbody = byId('alloc-rows');
  const wrap = byId('alloc-table-wrap');
  if (!tbody || !wrap) return;
  // Per-server rows: anything with measured job time, cache activity, or a
  // reconciled request lifecycle.
  const rows = (Array.isArray(alloc.workers) ? alloc.workers : [])
    .filter(worker => (Number(worker.jobs) || 0) > 0 || worker.cache_hit_rate != null
      || (Number(worker.relay_jobs) || 0) > 0)
    .map(worker => row([
      worker.name || '—',
      String(Number(worker.jobs) || 0),
      pctText(worker.prefill_pct),
      pctText(worker.generation_pct),
      tokText(worker.prefill_tok_s),
      tokText(worker.generation_tok_s),
      pctText(worker.cache_hit_rate),
      pctText(worker.overhead_pct),
      secText(worker.avg_overhead_secs),
    ]));
  if (rows.length) {
    wrap.hidden = false;
    tbody.replaceChildren(...rows);
  } else {
    wrap.hidden = true;
    tbody.replaceChildren();
  }
}

// Owners sign in with their email, so an owner without one is flagged: the
// Reset password button can add it.
function renderOwners(owners) {
  const rows = owners.map(owner => {
    const reset = document.createElement('button');
    reset.className = 'secondary';
    reset.textContent = owner.email ? 'Reset password' : 'Add email';
    reset.addEventListener('click', () => resetPassword(owner.name, owner.email));
    const del = document.createElement('button');
    del.className = 'secondary danger';
    del.style.marginLeft = '6px';
    del.textContent = 'Delete';
    del.addEventListener('click', () => removeOwner(owner.name));
    const actions = document.createElement('span');
    actions.append(reset, del);
    const email = document.createElement('span');
    email.textContent = owner.email || 'None, so they cannot sign in';
    if (!owner.email) email.className = 'muted';
    return row([owner.name, email, time.format(owner.created_at * 1000), actions]);
  });
  if (!rows.length) rows.push(emptyRow('No owners yet. Add one below.', 4));
  byId('owner-rows').replaceChildren(...rows);
}

function renderKeys(keys, owners) {
  const select = byId('key-owner');
  const names = owners.map(owner => owner.name);
  const fingerprint = names.join(',');
  if (select.dataset.owners !== fingerprint) {
    const previous = select.value;
    select.dataset.owners = fingerprint;
    select.replaceChildren(...names.map(name => new Option(name, name)));
    if (names.includes(previous)) select.value = previous;
  }
  const rows = keys.map(key => {
    const revoke = document.createElement('button');
    revoke.className = 'secondary danger';
    revoke.textContent = 'Revoke';
    revoke.addEventListener('click', () => removeKey(key.key_id, key.label || key.owner));
    const actions = document.createElement('span');
    actions.append(revoke);
    const count = value => Number(value || 0).toLocaleString();
    return row([
      key.owner, key.label || '—', count(key.requests), count(key.prompt_tokens),
      count(key.completion_tokens), count(key.cached_tokens), count(key.total_tokens),
      time.format(key.created_at * 1000),
      key.last_used_at != null ? time.format(key.last_used_at * 1000) : '—',
      actions,
    ]);
  });
  if (!rows.length) rows.push(emptyRow('No API keys yet. Create one below.', 10));
  byId('key-rows').replaceChildren(...rows);
}

function updateModels() {
  const workers = lastStatus?.workers || [];
  const select = byId('model');
  const names = [...new Set(workers.flatMap(worker => worker.models))].sort();
  // This runs on every 3 s poll. Rebuilding an unchanged list would close an
  // open dropdown, so only rebuild when the names change.
  const fingerprint = names.join('\n');
  if (select.dataset.models !== fingerprint) {
    const previous = select.value;
    select.dataset.models = fingerprint;
    select.replaceChildren(...names.map(name => new Option(name, name)));
    if (!names.length) select.append(new Option('No models online', ''));
    if (names.includes(previous)) select.value = previous;
  }
  byId('send').disabled = !names.length || Boolean(generation);
}

async function reprobeVision(workerId, model) {
  try {
    await api(`/api/workers/${workerId}/vision?model=${encodeURIComponent(model)}`, { method: 'POST' });
    setTimeout(refresh, 400);
  } catch (error) {
    alert(error.message || 'Could not start the vision probe.');
  }
}

async function rediscoverVision() {
  const button = byId('rediscover-vision');
  button.disabled = true;
  try {
    await api('/api/workers/vision/rediscover', { method: 'POST' });
    setTimeout(refresh, 600);
  } catch (error) {
    alert(error.message || 'Could not start rediscovery.');
  } finally {
    button.disabled = false;
  }
}

async function toggleWorker(workerId) {
  try {
    await api(`/api/workers/${workerId}/toggle`, { method: 'POST' });
    await refresh();
  } catch (error) {
    alert(error.message || 'Could not change the worker status.');
  }
}

async function resetWorkerStats(workerId, name) {
  if (!confirm(`Reset accumulated stats for ${name}?`)) return;
  try {
    await api(`/api/workers/${workerId}/reset-stats`, { method: 'POST' });
    await refresh();
  } catch (error) {
    alert(error.message || 'Could not reset the worker stats.');
  }
}

// Recent-requests cells. The preference (fast/slow) moved into the model
// cell's tooltip; the Speed column shows measured tok/s when the relay
// reports `tokens`/`secs`/`ttft`, and — for failed or older entries.
function activityModelCell(item) {
  const cell = document.createElement('span');
  cell.textContent = item.model;
  cell.title = `Preference: ${item.preference || '—'}`;
  return cell;
}

function activitySpeedCell(item) {
  const cell = document.createElement('span');
  const tokens = item.tokens;
  const secs = item.secs;
  if (tokens == null || secs == null || !(tokens > 0) || !(secs > 0)) {
    cell.textContent = '—';
    cell.title = 'Not measured — failed request or older relay';
    return cell;
  }
  const ttft = item.ttft;
  const genSecs = ttft != null && ttft > 0 && secs > ttft ? secs - ttft : secs;
  const rate = fmtRate(tokens / genSecs);
  if (!rate) {
    cell.textContent = '—';
    cell.title = 'Not measured — failed request or older relay';
    return cell;
  }
  cell.textContent = `${rate} tok/s`;
  cell.title = genSecs === secs
    ? `Measured: ${tokens} tokens over ${secs} s`
    : `Measured: ${tokens} tokens over ${genSecs.toFixed(2)} s generation (${secs} s total − ${ttft} s TTFT)`;
  return cell;
}

// Humanized selection timing (ms): under 1000 ms stays as-is with one decimal;
// at/above 1000 rolls to seconds. Like fmtRate, the threshold is tested on the
// rounded text, so 999.96 reads "1 s", not "1000.0 ms".
function fmtMs(value) {
  if (!Number.isFinite(value) || value < 0) return null;
  const text = value.toFixed(1);
  if (Number(text) < 1000) return `${text} ms`;
  return `${Number((value / 1000).toFixed(1))} s`;
}

// Worker cell: the name of the worker that served (or failed) the request.
// The entry carries the name on current hubs; an older hub sends only the
// id, so look it up among connected workers. A worker that has since gone
// shows a short id, with the full id on hover.
function activityWorkerCell(item, workers) {
  const id = item.worker;
  if (!id) return '—';
  const cell = document.createElement('span');
  cell.title = id;
  const name = item.worker_name || workers.find(worker => worker.id === id)?.name;
  if (name) {
    cell.textContent = name;
  } else {
    cell.textContent = id.slice(0, 8);
    cell.title = `${id} (no longer connected)`;
  }
  return cell;
}

// "Find" cell: worker-selection time (acceptance -> assignment, includes any
// queue wait). Older relay payloads lack select_ms — render "—" instead of
// breaking the row, per the graceful-degradation contract.
function activityFindCell(item) {
  const cell = document.createElement('span');
  const select = item.select_ms;
  const text = fmtMs(select);
  if (text == null) {
    cell.textContent = '—';
    cell.title = 'Not measured — failed request or older relay';
    return cell;
  }
  cell.textContent = text;
  let title = `Time to find a worker for this request: ${text} total`;
  const queue = item.queue_ms;
  if (queue != null && Number.isFinite(queue) && Number.isFinite(select)) {
    const selecting = Math.max(0, select - queue);
    title += ` (${fmtMs(queue)} waiting for a free node, ${fmtMs(selecting)} selecting)`;
  }
  cell.title = title;
  return cell;
}

// Worker-table "Find" cells: selection timing for that worker's most recent
// job. Public per-worker data — shown to every role; "—" when absent.
function workerFindCell(worker) {
  const cell = document.createElement('span');
  const select = worker.last_select_ms;
  const text = fmtMs(select);
  if (text == null) {
    cell.textContent = '—';
    cell.title = 'Not measured — no job assigned yet or older relay';
    return cell;
  }
  cell.textContent = text;
  let title = 'Time to select this worker for its most recent job';
  const queue = worker.last_queue_ms;
  if (queue != null && Number.isFinite(queue) && Number.isFinite(select)) {
    const selecting = Math.max(0, select - queue);
    title += ` (${fmtMs(queue)} waiting, ${fmtMs(selecting)} selecting)`;
  }
  cell.title = title;
  return cell;
}

function workerCacheCell(worker) {
  const cell = document.createElement('span');
  const cache = worker.last_select_cache_ms;
  const text = (cache != null && Number.isFinite(cache) && cache > 0) ? fmtMs(cache) : null;
  if (text == null) {
    cell.textContent = '—';
    cell.title = 'No cached-prefix lookup measured for this worker\'s most recent job';
    return cell;
  }
  cell.textContent = text;
  cell.title = 'Time to find the cached prefix on this worker for its most recent job';
  return cell;
}

// "Find" cell: time spent finding the cached prefix for this request.
// Null or zero (no cache hit measured) renders "—".
function activityCacheCell(item) {
  const cell = document.createElement('span');
  const cache = item.cache_ms;
  const text = (cache != null && Number.isFinite(cache) && cache > 0) ? fmtMs(cache) : null;
  if (text == null) {
    cell.textContent = '—';
    cell.title = 'No cache lookup measured for this request';
    return cell;
  }
  cell.textContent = text;
  cell.title = 'Time to find the cached prefix on the worker';
  return cell;
}

// Prompt-cache table: one row per worker with hit streak, token-weighted
// hit rate, tokens reused, and a Chat button that opens a standalone window
// pinned to that backend. Numbers update on every dashboard refresh (2s).
function fmtTokens(value) {
  const n = Number(value || 0);
  if (n < 1000) return n.toLocaleString();
  const k = (n / 1000).toFixed(1);
  return Number(k) < 1000 ? `${k}k` : `${(n / 1e6).toFixed(1)}M`;
}

function renderCacheTable(workers) {
  const rows = workers.map(worker => {
    const cache = worker.cache || {};
    const streak = cache.consecutive_hits || 0;
    const rate = cache.hit_rate;
    const rateText = rate == null ? '—' : `${Math.round(rate * 100)}%`;
    const streakCell = document.createElement('span');
    streakCell.className = 'tag ' + (streak > 0 ? 'yes' : '');
    if (streak > 0) streakCell.style.cssText = 'background:#14532d;color:#bbf7d0';
    streakCell.textContent = String(streak);
    streakCell.title = streak > 0
      ? `${streak} consecutive job(s) reused cached prefill on this backend (best streak: ${cache.best_streak || 0})`
      : 'No consecutive cache hits right now';
    const chat = document.createElement('button');
    chat.type = 'button';
    chat.className = 'secondary';
    chat.textContent = 'Chat';
    chat.title = `Open a chat window pinned to ${worker.name}`;
    chat.addEventListener('click', () => openChatWindow(worker.id, worker.name));
    // Flag machines the signed-in user owns so "my servers" stand out from the
    // rest of the pool; scoped users otherwise see every worker mixed together.
    const nameCell = document.createElement('span');
    nameCell.append(document.createTextNode(worker.name));
    if (mySession && mySession.owner && worker.owner === mySession.owner) {
      const own = tag('yours');
      own.title = 'A machine you own — always listed here, even before it has cache activity';
      nameCell.append(document.createTextNode(' '), own);
    }
    return row([
      nameCell,
      (worker.models || []).join(', ') || '—',
      streakCell,
      rateText,
      fmtTokens(cache.cached_tokens),
      fmtTokens(cache.prompt_tokens),
      String(cache.jobs ?? 0),
      `${cache.routed_warm ?? 0} / ${cache.jobs ?? 0}`,
      String(cache.best_streak ?? 0),
      chat,
    ]);
  });
  if (!rows.length) rows.push(emptyRow('No workers connected yet.', 10));
  byId('cache-rows').replaceChildren(...rows);
}

// Each press opens ANOTHER standalone browser window. Pinned windows send
// X-Relay-Worker so every turn lands on that backend; the general "Start new
// chat" button opens an unpinned window that goes through plain routing,
// simulating any other requester.
function openChatWindow(workerId, workerName) {
  const query = workerId
    ? `?worker=${encodeURIComponent(workerId)}&name=${encodeURIComponent(workerName || '')}`
    : '';
  window.open(`/chat.html${query}`, `relay-chat-${workerId || 'general'}-${Date.now()}`,
    'width=560,height=760,menubar=no,toolbar=no');
}

// --- Admin-only: critical-failure banner + communication logs (Dec 22) ---
// Backend contract: admin /api/status gains "critical": [{ts, client, model,
// excerpt, attempts:[{worker,reason,ms,ts}], first_ts, last_ts}] (absent for
// non-admin sessions and when no incidents); workers[] rows gain
// "hang_failures" for every role (may be absent on old payloads -> "—");
// GET /api/comms?worker=<name> (admin session) returns the per-backend
// request/reply log, newest first, max 200. Everything below renders only
// from the admin branch of render()/applyRole — scoped users never execute
// it and their payloads carry none of the fields.

// Local HH:MM (banner headline rows) / HH:MM:SS (expanded detail, comms).
function clockText(ts, withSeconds = false) {
  const date = new Date(Number(ts) * 1000);
  const two = n => String(n).padStart(2, '0');
  if (isNaN(date.getTime())) return '—';
  return `${two(date.getHours())}:${two(date.getMinutes())}`
    + (withSeconds ? `:${two(date.getSeconds())}` : '');
}

function incidentClient(incident) {
  const client = Number(incident?.client);
  return Number.isFinite(client) && incident?.client != null
    ? `Client ${incident.client}` : 'unknown';
}

function attemptText(attempt) {
  const ms = Number(attempt?.ms);
  return `${attempt?.worker || '—'} — ${attempt?.reason || '—'} — `
    + (Number.isFinite(ms) ? `${Math.round(ms).toLocaleString()} ms` : '—');
}

// All text goes through textContent — excerpt/model/reason are user content.
// Expanded incidents survive the 3s status re-render: the open/closed state
// is tracked by a stable key (client|model|first attempt) instead of DOM
// state, which renderCriticalBanner rebuilds on every poll.
const critExpandedKeys = new Set();

function critKey(incident) {
  return `${incident?.client ?? 'unknown'}|${incident?.model ?? ''}|${incident?.first_ts ?? incident?.ts ?? ''}`;
}

function buildCriticalIncident(incident) {
  const block = document.createElement('article');
  block.className = 'crit-incident';
  const toggle = document.createElement('button');
  toggle.type = 'button';
  toggle.className = 'crit-toggle';
  const open = critExpandedKeys.has(critKey(incident));
  toggle.setAttribute('aria-expanded', String(open));
  const headLine = document.createElement('span');
  headLine.className = 'crit-head-line';
  headLine.textContent = `${incidentClient(incident)} · ${incident?.model || '—'} · ${clockText(incident?.ts)}`;
  const chevron = document.createElement('span');
  chevron.className = 'crit-chevron';
  chevron.textContent = open ? '▾' : '▸';
  toggle.append(headLine, chevron);
  const excerpt = document.createElement('p');
  excerpt.className = 'crit-excerpt';
  excerpt.textContent = `“${incident?.excerpt || ''}”`;
  const attempts = document.createElement('p');
  attempts.className = 'crit-attempts';
  attempts.textContent = (Array.isArray(incident?.attempts) ? incident.attempts : [])
    .map(attemptText).join('   ·   ');
  // Expanded detail: full per-attempt timing and the first/last-seen window.
  const detail = document.createElement('div');
  detail.className = 'crit-detail';
  detail.hidden = !open;
  const detailList = document.createElement('ul');
  for (const attempt of (Array.isArray(incident?.attempts) ? incident.attempts : [])) {
    const item = document.createElement('li');
    item.textContent = `${attemptText(attempt)} @ ${clockText(attempt?.ts, true)}`;
    detailList.append(item);
  }
  const span = document.createElement('p');
  span.className = 'crit-span';
  const first = Number(incident?.first_ts);
  const last = Number(incident?.last_ts);
  span.textContent = [
    Number.isFinite(first) ? `first attempt ${clockText(first, true)}` : '',
    Number.isFinite(last) ? `last attempt ${clockText(last, true)}` : '',
  ].filter(Boolean).join(' · ');
  detail.append(detailList, span);
  toggle.addEventListener('click', () => {
    const key = critKey(incident);
    const openNow = detail.hidden;
    if (openNow) critExpandedKeys.add(key);
    else critExpandedKeys.delete(key);
    detail.hidden = !openNow;
    toggle.setAttribute('aria-expanded', String(openNow));
    chevron.textContent = openNow ? '▾' : '▸';
  });
  block.append(toggle, excerpt, attempts, detail);
  return block;
}

function renderCriticalBanner(critical) {
  const banner = byId('critical-banner');
  if (!banner) return;
  const incidents = Array.isArray(critical) ? critical : [];
  banner.replaceChildren();
  if (!incidents.length) {
    banner.hidden = true;
    return;
  }
  banner.hidden = false;
  const head = document.createElement('p');
  head.className = 'crit-head';
  head.textContent = `CRITICAL FAILURE — ${incidents.length} `
    + `${incidents.length === 1 ? 'query' : 'queries'} failed on multiple servers`;
  banner.append(head);
  for (const incident of incidents) banner.append(buildCriticalIncident(incident));
}

// Communication logs: fetched ONLY when the panel is opened or refreshed —
// never on the 3s status poll. Non-admin sessions hit the admin-gate
// rejection; that shows as an inline error, never a crash.
let commsOpened = false;

function updateCommsFilter(workers) {
  const select = byId('comms-worker');
  if (!select) return;
  const names = (Array.isArray(workers) ? workers : [])
    .map(worker => worker?.name).filter(name => typeof name === 'string' && name);
  const fingerprint = names.join('\n');
  if (select.dataset.workers === fingerprint) return;
  const previous = select.value;
  select.dataset.workers = fingerprint;
  select.replaceChildren(new Option('All backends', ''),
    ...names.map(name => new Option(name, name)));
  if (names.includes(previous)) select.value = previous;
}

async function loadComms() {
  const content = byId('comms-content');
  const tbody = byId('comms-rows');
  if (!content || content.hidden || !tbody) return;
  setText('comms-error', '');
  tbody.replaceChildren(emptyRow('Loading…', 7));
  const worker = byId('comms-worker')?.value || '';
  try {
    const response = await api(`/api/comms${worker ? `?worker=${encodeURIComponent(worker)}` : ''}`,
      { signal: AbortSignal.timeout(8000) });
    const data = await response.json();
    renderCommsEntries(Array.isArray(data?.entries) ? data.entries : []);
    const note = byId('comms-note');
    if (note) {
      const kept = Number(data?.kept);
      note.textContent = Number.isFinite(kept)
        ? `${Math.round(kept)} ${kept === 1 ? 'entry' : 'entries'} kept (newest first, max 200)` : '';
    }
  } catch (error) {
    // Admin-gate rejection (401/403) lands here: inline message, no crash.
    tbody.replaceChildren();
    setText('comms-error', error.message || 'Could not load communication logs.');
  }
}

// Rows are clickable: an inline detail row (request + reply <pre>) is
// inserted right after the clicked row; opening one collapses the previous.
function renderCommsEntries(entries) {
  const tbody = byId('comms-rows');
  if (!tbody) return;
  tbody.replaceChildren();
  if (!entries.length) {
    tbody.append(emptyRow('No communication entries kept for this backend.', 7));
    return;
  }
  for (const entry of entries) {
    const tr = document.createElement('tr');
    tr.className = 'comms-row';
    tr.title = 'Click to show the request and reply contents';
    const cells = [
      clockText(entry?.ts, true),
      entry?.client != null && Number.isFinite(Number(entry.client))
        ? `Client ${entry.client}` : '—',
      String(entry?.model ?? '—'),
      String(entry?.attempt ?? '—'),
      String(entry?.outcome ?? '—'),
      Number.isFinite(Number(entry?.ms)) ? Math.round(Number(entry.ms)).toLocaleString() : '—',
      String(entry?.worker ?? '—'),
    ];
    for (const text of cells) tr.insertCell().textContent = text;
    const detail = document.createElement('tr');
    detail.className = 'comms-detail-row';
    detail.hidden = true;
    const detailCell = detail.insertCell();
    detailCell.colSpan = 7;
    const wrap = document.createElement('div');
    wrap.className = 'comms-detail';
    for (const [label, value] of [['Request', entry?.request], ['Reply', entry?.reply]]) {
      const heading = document.createElement('p');
      heading.className = 'comms-detail-label';
      heading.textContent = label;
      const pre = document.createElement('pre');
      pre.textContent = value == null || value === '' ? '(empty)' : String(value);
      wrap.append(heading, pre);
    }
    detailCell.append(wrap);
    tr.addEventListener('click', () => {
      const open = detail.hidden;
      for (const other of tbody.querySelectorAll('tr.comms-detail-row:not([hidden])')) {
        other.hidden = true;
      }
      detail.hidden = !open;
    });
    tbody.append(tr, detail);
  }
}

function setCommsOpen(open) {
  const content = byId('comms-content');
  const toggle = byId('comms-toggle');
  if (!content || !toggle) return;
  content.hidden = !open;
  const refresh = byId('comms-refresh');
  if (refresh) refresh.hidden = !open;
  toggle.textContent = open ? 'Hide logs' : 'Show logs';
  toggle.setAttribute('aria-expanded', String(open));
  if (open && !commsOpened) {
    commsOpened = true;
    loadComms();
  }
}

byId('comms-toggle')?.addEventListener('click', () =>
  setCommsOpen(Boolean(byId('comms-content')?.hidden)));
byId('comms-refresh')?.addEventListener('click', () => loadComms());
byId('comms-worker')?.addEventListener('change', () => {
  if (!byId('comms-content')?.hidden) loadComms();
});

function render(data) {
  lastStatus = data;
  // Per-user view: hide admin-only panels for scoped users and render the
  // My stats block. The server already strips other owners' data, so this
  // is presentation, not enforcement.
  if (mySession && mySession.role !== 'admin') {
    // Top overview metrics are network-wide and were previously left at
    // their HTML placeholder zeros in the scoped view (Doug, Dec 22 2026:
    // "all the numbers on top there are zeros for that user").
    const onlineWorkers = (data.workers || []).length;
    const ownOnline = (data.own_workers || []).filter(w => !w.paused).length;
    setText('worker-count', onlineWorkers);
    const workerTile = byId('worker-count');
    if (workerTile && onlineWorkers > 0) {
      workerTile.title = `Machines connected across the whole network right now — ${ownOnline} of ${onlineWorkers} ${ownOnline === 1 ? 'is' : 'are'} yours.`;
    }
    setText('waiting', data.waiting ?? 0);
    setText('succeeded', data.counts?.succeeded ?? 0);
    setText('preempts', data.counts?.preempts ?? 0);
    renderMyStats(data.my_stats);
    renderOwnerContribution(data.contribution);
    renderOwnerCapacity(data.capacity);
    renderTimeAllocation(data.time_allocation);
    // Scoped users see the workers they are USING (all of them) with their
    // own machines flagged first.
    const workers = [...(data.own_workers || []), ...(data.other_workers || [])];
    renderWorkerTable(workers, data);
    // No trace of the admin-only critical banner for scoped users: their
    // payload carries no "critical" field, and this clears any stale DOM
    // left in the tab by a previous admin session. Presentation only.
    const critBanner = byId('critical-banner');
    if (critBanner) {
      critBanner.hidden = true;
      critBanner.replaceChildren();
    }
    // Prompt cache view for scoped users: list every machine they own plus the
    // servers handling their requests — shown even with zero cache activity so
    // the section is never silently empty.
    renderCacheTable(workers);
    renderKeys(data.keys || [], []);
    const activityRows = (data.activity || []).map(item => row([
      time.format(item.timestamp * 1000), activityModelCell(item), activitySpeedCell(item),
      item.caller || 'guest', clientChip(item.client, item.cache_key),
      activityWorkerCell(item, workers),
      tag(String(item.status), item.status >= 300 ? 'warning' : ''),
      `${(item.ms || 0).toLocaleString()} ms`,
      activityFindCell(item), activityCacheCell(item),
    ]));
    if (!activityRows.length) activityRows.push(emptyRow('Completed requests will appear here.', 10));
    byId('activity-rows').replaceChildren(...activityRows);
    updateModels();
    return;
  }
  renderCacheTable(data.workers || []);
  const workers = data.workers || [];
  setText('worker-count', workers.length);
  setText('waiting', data.waiting ?? 0);
  setText('succeeded', data.counts?.succeeded ?? 0);
  setText('preempts', data.counts?.preempts ?? 0);
  renderWorkerTable(workers, data);
  // Admin-only surfaces: the critical-failure banner (only when the payload
  // carries a non-empty "critical" array) and the Communication logs panel.
  renderCriticalBanner(data.critical);
  updateCommsFilter(workers);
  if (mySession && mySession.role === 'admin') {
    const commsSection = byId('comms');
    if (commsSection) commsSection.hidden = false;
    const commsNav = byId('nav-comms');
    if (commsNav) commsNav.hidden = false;
  }
  renderOwners(data.owners || []);
  renderKeys(data.keys || [], data.owners || []);
  renderLedger(data.ledger);
  renderCapacity(data.capacity);
  renderAdminContribution(data.contribution);
  const activityRows = (data.activity || []).map(item => row([
    time.format(item.timestamp * 1000), activityModelCell(item), activitySpeedCell(item),
    item.caller || 'guest', clientChip(item.client, item.cache_key),
    activityWorkerCell(item, workers),
    tag(String(item.status), item.status >= 300 ? 'warning' : ''),
    `${(item.ms || 0).toLocaleString()} ms`,
    activityFindCell(item), activityCacheCell(item),
  ]));
  if (!activityRows.length) activityRows.push(emptyRow('Completed requests will appear here.', 10));
  byId('activity-rows').replaceChildren(...activityRows);
  updateModels();
}

function renderWorkerTable(workers, data) {
  const workerRows = workers.map(worker => {
    const suspendedLeft = worker.suspended_remaining_secs || 0;
    const failed = worker.failures || 0;
    // Timeouts in a row (absent on old relays): the backend sent nothing
    // for 5 min. One is allowed as a long query; more count as failures.
    const timedOut = worker.timeouts || 0;
    const pill = document.createElement('button');
    pill.type = 'button';
    let pillClass = 'worker-toggle';
    let pillText = 'Online';
    let pillTitle = 'Online — click to pause routing to this worker';
    if (worker.paused) {
      pillClass += ' paused';
      pillText = 'Paused';
      pillTitle = 'Paused — click to bring this worker back online';
    } else if (suspendedLeft > 0) {
      pillClass += ' bad';
      pillText = 'Bad';
      pillTitle = `Bad — auto-suspended after ${failed} consecutive failed jobs; ` +
        `out of routing for ${Math.ceil(suspendedLeft / 60)} more min (recovers automatically). ` +
        'Click to bring it back online now.';
    } else if (failed > 0) {
      pillClass += ' bad';
      pillText = `Bad (${failed})`;
      pillTitle = `${failed} consecutive failed job(s) — suspends after 3. One healthy job clears it.`;
    } else if (timedOut > 0) {
      pillText = 'Online (timed out)';
      pillTitle = 'The last job got no answer for 5 min. Another timeout in a row counts as a failure. ' +
        'One healthy job clears it.';
    }
    if (timedOut > 1 && !worker.paused) {
      pillTitle += ` ${timedOut} timeouts in a row.`;
    }
    pill.className = pillClass;
    pill.textContent = pillText;
    pill.title = pillTitle;
    // Owner-scoped pause (Dec 23 2026): scoped owners can pause/unpause their
    // OWN machines; everyone else's row keeps the status pill but takes no
    // click action (the server 403s cross-owner toggles regardless).
    const canPause = !mySession || mySession.role === 'admin'
      || (mySession.owner && worker.owner === mySession.owner);
    if (canPause) {
      pill.addEventListener('click', () => toggleWorker(worker.id));
    } else {
      pill.disabled = true;
      pill.classList.add('locked');
      pill.title = `${pillText} — only this machine's owner or an admin can pause it`;
    }
    // Last request: relative "N min ago" while the cache cooldown is still
    // active (tooltip: cache expiry); absolute timestamp once it expires.
    let lastReq = '—';
    let lastReqTitle = '';
    if (worker.last_request) {
      const cdLeft = worker.cooldown_remaining_secs || 0;
      if (cdLeft > 0) {
        const totalMin = data.cooldown_minutes || 10;
        const agoMin = Math.max(1, Math.round(totalMin - cdLeft / 60));
        lastReq = agoMin >= 60
          ? `${Math.floor(agoMin / 60)}h ${agoMin % 60}m ago`
          : `${agoMin} min ago`;
        lastReqTitle = `Cache expires in ${Math.ceil(cdLeft / 60)} min`;
      } else {
        lastReq = time.format(worker.last_request * 1000);
      }
    }
    const lastCell = document.createElement('span');
    lastCell.textContent = lastReq;
    if (lastReqTitle) lastCell.title = lastReqTitle;
    // Models cell: each model gets a tri-state vision badge —
    // vision / no vision / unknown. Unknown or wrong-looking badges are
    // clickable to re-probe that single model on this worker.
    const modelsCell = document.createElement('span');
    const visionMap = new Map((worker.vision || []).map(entry => [entry.model, entry.vision]));
    worker.models.forEach((name, index) => {
      if (index) modelsCell.append(document.createTextNode(', '));
      modelsCell.append(document.createTextNode(name));
      const state = visionMap.get(name);
      const chip = document.createElement('button');
      chip.type = 'button';
      chip.className = 'tag vision-badge ' + (state === true ? 'yes' : state === false ? 'no' : 'unknown');
      chip.textContent = state === true ? 'vision' : state === false ? 'no vision' : 'unknown';
      chip.title = state === true
        ? 'Backend accepted an image probe for ' + name + ' — click to re-check'
        : state === false
          ? 'Backend rejected the image probe for ' + name + ' — click to re-check'
          : 'Not yet probed — click to discover vision support for ' + name;
      chip.addEventListener('click', () => reprobeVision(worker.id, name));
      modelsCell.append(document.createTextNode(' '), chip);
    });
    const nameCell = document.createElement('span');
    nameCell.append(document.createTextNode(worker.name));
    if (worker.version) {
      const versionTag = document.createElement('span');
      versionTag.className = 'tag muted';
      versionTag.textContent = 'v' + worker.version;
      versionTag.title = 'relay-worker version reported at registration';
      nameCell.append(document.createTextNode(' '), versionTag);
    }
    if (worker.last_client) {
      const known = (data.client_map || []).find(entry => entry.client === worker.last_client);
      const chip = clientChip(worker.last_client, known ? known.key : null);
      chip.title = `Last request from Client ${worker.last_client}`
        + (known && known.key ? `\nCache key: ${known.key}` : '');
      nameCell.append(document.createTextNode(' '), chip);
    }
    // Cumulative failed attempts attributed to this backend — public to every
    // role; "—" when the field is absent (old relay payloads).
    const hangCell = document.createElement('span');
    const hang = worker.hang_failures;
    if (hang == null) {
      hangCell.textContent = '—';
      hangCell.title = 'Cumulative failed attempts routed to this backend (hung/stalled/disconnected jobs) — not reported by this relay version';
    } else {
      const hangCount = Number(hang);
      hangCell.className = 'hang-count' + (Number.isFinite(hangCount) && hangCount > 0 ? ' nonzero' : '');
      hangCell.textContent = Number.isFinite(hangCount) ? String(Math.max(0, Math.round(hangCount))) : '—';
      hangCell.title = 'Cumulative failed attempts routed to this backend (hung/stalled/disconnected jobs)';
    }
    // Admin-only per-worker stats reset (POST /api/workers/{id}/reset-stats).
    const isAdmin = !mySession || mySession.role === 'admin';
    const statsCell = document.createElement('span');
    if (isAdmin) {
      const reset = document.createElement('button');
      reset.type = 'button';
      reset.className = 'secondary';
      reset.textContent = 'Reset';
      reset.title = `Reset accumulated stats for ${worker.name}`;
      reset.addEventListener('click', () => resetWorkerStats(worker.id, worker.name));
      statsCell.append(reset);
    }
    const tr = row([
      nameCell, worker.owner, modelsCell,
      `${worker.busy} / ${worker.slots}`, lastCell,
      workerFindCell(worker), workerCacheCell(worker),
      speedCell(worker.prefill_avg, 'Prompt tokens ÷ time-to-first-token, last 10 chat jobs'),
      speedCell(worker.raw_avg, 'Completion tokens ÷ generation time (prompt processing excluded) — the machine\'s raw decode speed'),
      speedCell(worker.effective_avg, 'Full-cost speed clamped to [10 tok/s, 3× the 30-day bar] — the speed credits are paid on', true),
      hangCell,
      pill,
      statsCell,
    ]);
    if (!isAdmin) tr.lastElementChild.hidden = true;
    return tr;
  });
  if (!workerRows.length) workerRows.push(emptyRow('Start a worker CLI to connect a local model.', 13));
  byId('worker-rows').replaceChildren(...workerRows);
}

// Load /api/status and show the console. A call while a load is in flight
// shares that load instead of starting a second one.
function refresh() {
  refreshing ??= loadStatus().finally(() => { refreshing = null; });
  return refreshing;
}

async function loadStatus() {
  const epoch = sessionEpoch;
  try {
    const response = await api('/api/status', { signal: AbortSignal.timeout(15000) });
    const data = await response.json();
    if (epoch !== sessionEpoch) return;
    // First paint with an existing session cookie: resolve identity/role so
    // scoped users never see admin panels flash before the first render.
    if (!mySession) {
      try {
        const me = await (await fetch('/api/me', { signal: AbortSignal.timeout(5000) })).json();
        if (me.authenticated) applyRole(me.role, me.owner);
      } catch { /* role resolves next poll */ }
    }
    render(data);
    byId('landing').hidden = true;
    byId('console').hidden = false;
    byId('signin').hidden = true;
    byId('connection').classList.remove('stale');
    setText('connection', 'Live');
  } catch (error) {
    if (epoch !== sessionEpoch) return;
    if (error.status === 401) {
      // The session ended under the console (a password reset, or signed
      // out elsewhere): say so on the sign-in card instead of dropping them
      // on the landing page with no reason. Already signed out (landing
      // page or sign-in card): leave the page alone, they may be typing.
      if (!byId('console').hidden) {
        loggedOut();
        showSignin();
        setText('login-error', 'You were signed out. Sign in again to continue.');
      }
    } else if (!byId('signin').hidden) {
      setText('login-error', 'Relay temporarily unavailable.');
    } else if (byId('console').hidden) {
      showLanding();
    } else {
      byId('connection').classList.add('stale');
      setText('connection', 'Reconnecting');
    }
  }
}

async function removeOwner(name) {
  if (!confirm(`Delete owner ${name}? Their workers will be detached.`)) return;
  try {
    await api(`/api/owners/${encodeURIComponent(name)}`, { method: 'DELETE' });
    setText('owner-feedback', '');
    await refresh();
  } catch (error) { setText('owner-feedback', error.message); }
}

async function resetPassword(name, currentEmail) {
  let email = currentEmail;
  if (!email) {
    email = prompt(`${name} has no email, so they cannot sign in. Email to sign in with:`)?.trim();
    if (!email) return;
  }
  const password = prompt(`New password for ${name} (8+ characters):`);
  if (!password) return;
  try {
    await api(`/api/owners/${encodeURIComponent(name)}/password`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(currentEmail ? { password } : { password, email }),
    });
    setText('owner-feedback', `Password reset for ${name}. They sign in as ${email}.`);
    if (!currentEmail) await refresh();
  } catch (error) { setText('owner-feedback', error.message); }
}

byId('login').addEventListener('submit', async event => {
  event.preventDefault();
  // submitter is null for form.requestSubmit() with no argument (some
  // password managers do this) and missing in Safari before 15.4.
  const button = event.submitter || byId('login-submit');
  button.disabled = true;
  setText('login-error', '');
  byId('signin-resend-verify').hidden = true;
  try {
    if (loginMode === 'signup') {
      const email = byId('login-email').value.trim();
      const password = byId('password').value;
      if (!email) { setText('login-error', 'Enter your email address.'); return; }
      if (password !== byId('signup-confirm').value) {
        setText('login-error', 'The two passwords do not match.'); return;
      }
      const result = await (await api('/api/signup', { method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ email, password }),
        signal: AbortSignal.timeout(30000) })).json();
      // Account created; email verification is required before first login.
      // Swap the form into a "check your inbox" state with a resend option.
      byId('login').hidden = true;
      const done = byId('signup-done') || (() => {
        const p = document.createElement('div');
        p.id = 'signup-done';
        p.innerHTML = '<p class="feedback" id="signup-done-msg" role="status"></p>'
          + '<button type="button" class="ghost" id="resend-verify">Resend verification email</button>';
        byId('login').after(p);
        return p;
      })();
      done.hidden = false;
      setText('signup-done-msg', result.message
        || 'Account created. Check your email and click the verification link to sign in.');
      // No session until the email is verified: stop here so the message
      // stays up. Polling /api/status now would 401 and show the landing page.
      byId('password').value = '';
      return;
    } else {
      // Sign in: email + password. When the password is the shared dashboard
      // password the server issues a full admin session regardless of email.
      const email = byId('login-email').value.trim();
      if (!email) { setText('login-error', 'Enter your email address.'); return; }
      await api('/api/login-owner', { method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ email, password: byId('password').value }),
        signal: AbortSignal.timeout(30000) });
    }
    byId('password').value = '';
    // Resolve identity/role before the first paint so the console never
    // flashes admin panels at a scoped user.
    try {
      const me = await (await fetch('/api/me')).json();
      if (me.authenticated) applyRole(me.role, me.owner);
    } catch { /* identity resolves on first status poll */ }
    // A load that began before this sign-in has no session to show. Let it
    // finish, then load the console with the new one.
    await refreshing;
    await refresh();
  } catch (error) {
    setText('login-error', error.message);
    // Right password, email not verified yet: offer a fresh link here.
    byId('signin-resend-verify').hidden = error.code !== 'email_not_verified';
  } finally {
    button.disabled = false;
  }
});

// Password visibility toggle (eye icon): one delegated handler for every
// .pw-toggle button; flips its input between password/text and keeps the
// ARIA state in sync. Works on the signin card (relay.js page) — the reset
// page carries its own copy of this handler since it doesn't load relay.js.
document.addEventListener('click', event => {
  const button = event.target.closest('.pw-toggle');
  if (!button) return;
  const input = button.parentElement.querySelector('input');
  if (!input) return;
  const reveal = input.type === 'password';
  input.type = reveal ? 'text' : 'password';
  button.setAttribute('aria-pressed', String(reveal));
  button.setAttribute('aria-label', reveal ? 'Hide password' : 'Show password');
});

// Dynamic signin-card buttons ("Resend verification email", "Back to sign in")
// are created after page load, so direct listeners never find them. The old
// byId('resend-verify')?.addEventListener() silently did nothing because the
// button did not exist yet, and "Back to sign in" had no handler at all.
// Both are handled by delegation (Dec 18). There are two resend buttons: one
// on the after-sign-up panel and one on the sign-in form, shown when a
// sign-in is refused because the email is not verified. Each reports into
// the message next to it.
document.addEventListener('click', async event => {
  const button = event.target.closest('button');
  if (!button) return;
  if (button.id === 'back-to-login') {
    const done = byId('forgot-done');
    if (done) done.hidden = true;
    byId('login').hidden = false;
    setText('login-error', '');
    return;
  }
  const feedback = { 'resend-verify': 'signup-done-msg',
    'signin-resend-verify': 'login-error' }[button.id];
  if (!feedback) return;
  // Resend verification: re-uses the email typed on the login form.
  button.disabled = true;
  try {
    const email = byId('login-email').value.trim();
    const result = await (await api('/api/resend-verification', { method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email }),
      signal: AbortSignal.timeout(30000) })).json();
    setText(feedback, result.message || 'Verification email sent.');
  } catch (error) {
    setText(feedback, error.message);
  } finally {
    button.disabled = false;
  }
});

// Forgot password: swap the signin card for an email prompt; the reset link
// arrives by email and lands on /reset-password?token=*** (handled below).
byId('forgot-link').addEventListener('click', async event => {
  event.preventDefault();
  const email = byId('login-email').value.trim();
  if (!email) {
    setText('login-error', 'Enter your email above first, then click "Forgot password?" again.');
    return;
  }
  try {
    const result = await (await api('/api/forgot-password', { method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email }),
      signal: AbortSignal.timeout(30000) })).json();
    setText('login-error', '');
    byId('login').hidden = true;
    let done = byId('forgot-done');
    if (!done) {
      done = document.createElement('div');
      done.id = 'forgot-done';
      done.innerHTML = '<p class="feedback" id="forgot-done-msg" role="status"></p>'
        + '<button type="button" class="ghost" id="back-to-login">Back to sign in</button>';
      byId('login').after(done);
    }
    done.hidden = false;
    setText('forgot-done-msg', result.message || 'Check your email for the reset link.');
  } catch (error) {
    setText('login-error', error.message);
  }
});

byId('logout').addEventListener('click', async () => {
  try { await api('/api/logout', { method: 'POST' }); } catch { /* ignore */ }
  loggedOut();
  showLanding();
});

byId('owner-form').addEventListener('submit', async event => {
  event.preventDefault();
  setText('owner-feedback', '');
  try {
    const email = byId('owner-email').value.trim();
    await api('/api/owners', { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ name: byId('owner-name').value, email,
        password: byId('owner-password').value }) });
    for (const id of ['owner-name', 'owner-email', 'owner-password']) byId(id).value = '';
    setText('owner-feedback', `Owner added. They sign in as ${email}.`);
    await refresh();
  } catch (error) { setText('owner-feedback', error.message); }
});

// "Get started with this key": per-client config snippets built at key
// creation time (the secret is only shown once). Pi is the default tab.
const KEY_FALLBACK_MODEL = 'qwen4-35b-a3b-ud-iq4_xs';

async function fetchKeyModels() {
  try {
    const response = await fetch('/v1/models', { signal: AbortSignal.timeout(10000) });
    if (!response.ok) return [];
    const body = await response.json();
    const data = Array.isArray(body?.data) ? body.data : [];
    return data.filter(model => model && typeof model.id === 'string' && model.id);
  } catch { return []; }
}

function piSnippet(models, secret) {
  const entries = models.length
    ? models.map(model => ({
        id: model.id,
        name: model.id,
        api: 'openai-completions',
        input: ['text'],
        contextWindow: Number(model.context_length) || 262144,
        maxTokens: 8192,
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      }))
    : [{
        id: KEY_FALLBACK_MODEL,
        name: KEY_FALLBACK_MODEL,
        api: 'openai-completions',
        input: ['text'],
        contextWindow: 262144,
        maxTokens: 8192,
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      }];
  return JSON.stringify({
    providers: {
      'custom-openmytoken': {
        baseUrl: `${location.origin}/v1`,
        apiKey: secret,
        models: entries,
      },
    },
  }, null, 2);
}

function hermesSnippet(modelId, secret) {
  return [
    'model:',
    `  default: ${modelId}`,
    '',
    'custom_providers:',
    '  - name: OpenMyToken',
    `    api_key: ${secret}`,
    '    api_mode: chat_completions',
    `    base_url: ${location.origin}/v1`,
  ].join('\n');
}

function genericSnippet(modelId, secret) {
  return [
    `curl ${location.origin}/v1/chat/completions \\`,
    `  -H "Authorization: Bearer ${secret}" \\`,
    '  -H "Content-Type: application/json" \\',
    `  -d '{"model": "${modelId}", "messages": [{"role": "user", "content": "hello"}]}'`,
  ].join('\n');
}

function selectKeyTab(name) {
  for (const button of document.querySelectorAll('#key-getstarted .key-gs-tab')) {
    const active = button.dataset.tab === name;
    button.setAttribute('aria-selected', active ? 'true' : 'false');
    button.classList.toggle('active', active);
  }
  for (const panel of document.querySelectorAll('#key-getstarted .key-gs-panel')) {
    panel.hidden = panel.dataset.tab !== name;
  }
}

async function renderKeySnippets(secret) {
  const models = await fetchKeyModels();
  const modelId = models[0]?.id || KEY_FALLBACK_MODEL;
  // textContent only — never innerHTML: the snippets contain the secret.
  setText('key-snippet-pi', piSnippet(models, secret));
  setText('key-snippet-hermes', hermesSnippet(modelId, secret));
  setText('key-snippet-generic', genericSnippet(modelId, secret));
  selectKeyTab('pi');
  byId('key-getstarted').hidden = false;
}

for (const button of document.querySelectorAll('#key-getstarted .key-gs-tab')) {
  button.addEventListener('click', () => selectKeyTab(button.dataset.tab));
}

// Snippet copy buttons are always in the DOM but their targets change per
// key, so delegate the click rather than binding each button at load time.
// (The generic .copy binding above only sees buttons present at load.)
document.addEventListener('click', async event => {
  const button = event.target instanceof Element ? event.target.closest('.copy-dyn') : null;
  if (!button) return;
  try {
    await navigator.clipboard.writeText(byId(button.dataset.target).textContent);
    button.textContent = 'Copied';
  } catch { button.textContent = 'Copy failed'; }
  setTimeout(() => { button.textContent = 'Copy'; }, 1600);
});

byId('key-form').addEventListener('submit', async event => {
  event.preventDefault();
  setText('key-feedback', '');
  try {
    // Scoped users: no owner field (the server creates the key for them).
    // Admins: pick the owner from the select.
    const payload = { label: byId('key-label').value };
    if (mySession && mySession.role === 'admin') payload.owner = byId('key-owner').value;
    const response = await api('/api/keys', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    const data = await response.json();
    const secret = data.secret || '';
    setText('key-secret-value', secret);
    byId('key-secret').hidden = false;
    byId('key-label').value = '';
    setText('key-feedback', 'API key created.');
    await renderKeySnippets(secret);
    await refresh();
  } catch (error) { setText('key-feedback', error.message); }
});

async function removeKey(keyId, label) {
  if (!confirm(`Revoke the API key${label ? ` "${label}"` : ''}? Its secret stops working immediately and its usage history is deleted.`)) return;
  try {
    await api(`/api/keys/${encodeURIComponent(keyId)}`, { method: 'DELETE' });
    byId('key-secret').hidden = true;
    byId('key-getstarted').hidden = true;
    setText('key-feedback', '');
    await refresh();
  } catch (error) { setText('key-feedback', error.message); }
}

byId('stop').addEventListener('click', () => generation?.abort());
byId('playground-form').addEventListener('submit', async event => {
  event.preventDefault();
  if (generation) return;
  generation = new AbortController();
  const epoch = sessionEpoch;
  byId('send').disabled = true;
  byId('stop').hidden = false;
  byId('completion').hidden = false;
  setText('completion', 'Waiting for model…');
  const headers = { 'Content-Type': 'application/json', 'X-Relay-Preference': byId('preference').value };
  const bearer = byId('bearer').value.trim();
  if (bearer) headers['Authorization'] = `Bearer ${bearer}`;
  const cacheKey = byId('cache-key').value.trim();
  if (cacheKey) headers['X-Relay-Cache-Key'] = cacheKey;
  try {
    const response = await fetch('/v1/chat/completions', {
      method: 'POST', signal: generation.signal, headers,
      body: JSON.stringify({ model: byId('model').value, max_tokens: 512, stream: false,
        messages: [{ role: 'user', content: byId('prompt').value }] }),
    });
    const body = await response.json().catch(() => null);
    if (!response.ok) throw new Error(errorMessage(body, `Request failed (${response.status}).`));
    if (epoch === sessionEpoch) {
      setText('completion', body?.choices?.[0]?.message?.content || '(Empty response)');
    }
  } catch (error) {
    if (epoch === sessionEpoch) setText('completion', error.name === 'AbortError' ? 'Stopped.' : error.message);
  } finally {
    generation = undefined;
    byId('stop').hidden = true;
    byId('send').disabled = false;
    if (epoch === sessionEpoch) refresh();
  }
});

byId('rediscover-vision').addEventListener('click', rediscoverVision);
byId('new-chat').addEventListener('click', () => openChatWindow('', ''));

for (const [id, path] of [['fast-url', '/fast/v1'], ['slow-url', '/slow/v1']]) {
  setText(id, `${location.origin}${path}`);
}
for (const button of document.querySelectorAll('.copy')) {
  button.addEventListener('click', async () => {
    try {
      await navigator.clipboard.writeText(byId(button.dataset.target).textContent);
      button.textContent = 'Copied';
    } catch { button.textContent = 'Copy failed'; }
    setTimeout(() => { button.textContent = 'Copy'; }, 1600);
  });
}

function showSection() {
  const selected = location.hash || '#overview';
  for (const link of document.querySelectorAll('nav a')) {
    if (link.hash === selected) link.setAttribute('aria-current', 'location');
    else link.removeAttribute('aria-current');
  }
}
window.addEventListener('hashchange', showSection);
showSection();

// Email-verification / reset redirects land here with ?verified=1 or
// ?error=<msg> (GET /verify-email). Surface them on the landing page and
// clean the query string so a reload does not repeat the message.
{
  const params = new URLSearchParams(location.search);
  const verified = params.get('verified');
  const error = params.get('error');
  if (verified || error) {
    const banner = document.createElement('div');
    banner.className = 'feedback';
    banner.setAttribute('role', 'status');
    banner.style.cssText = 'max-width:560px;margin:16px auto 0;padding:12px 16px;'
      + 'border-radius:10px;text-align:center;';
    if (verified) {
      banner.textContent = 'Email verified — you can sign in now.';
      banner.style.color = '#3ecf8e';
    } else {
      banner.textContent = error;
      banner.style.color = '#ff6b6b';
    }
    const landing = byId('landing');
    landing?.prepend(banner);
    history.replaceState(null, '', location.pathname);
  }
}

// Poll /api/status while the console is up. Each status build costs the hub
// lock time, so a hidden tab does not poll (it refreshes as soon as it is
// shown again), and a slow status build pushes the next poll further out.
// A refresh rebuilds the tables, which clears a text selection (a worker id
// being copied) and drops a click whose button is replaced between mouse
// down and up, so a tick waits while text is selected or the pointer is down.
function startPolling() {
  const POLL_MS = 3000;
  const POLL_MAX_MS = 30000;
  // A press whose release never arrives (it ended outside the window) holds
  // polling this long at most.
  const PRESS_MAX_MS = 10000;
  let timer = null;
  let polling = false;
  let pressedAt = null;
  const wanted = () => !byId('console').hidden;
  const selecting = () => document.getSelection?.()?.isCollapsed === false;
  const pressed = () => pressedAt !== null && Date.now() - pressedAt < PRESS_MAX_MS;
  document.addEventListener('pointerdown', () => { pressedAt = Date.now(); }, true);
  document.addEventListener('pointerup', () => { pressedAt = null; }, true);
  document.addEventListener('pointercancel', () => { pressedAt = null; }, true);
  const poll = async () => {
    clearTimeout(timer);
    timer = null;
    if (polling || document.hidden) return;
    polling = true;
    let delay = POLL_MS;
    try {
      if (wanted() && selecting()) {
        setText('connection', 'Paused while text is selected');
      } else if (wanted() && !pressed()) {
        const started = Date.now();
        await refresh();
        delay = Math.min(POLL_MAX_MS, Math.max(POLL_MS, (Date.now() - started) * 3));
      }
    } finally {
      polling = false;
      if (!document.hidden) timer = setTimeout(poll, delay);
    }
  };
  document.addEventListener('visibilitychange', () => {
    if (document.hidden) {
      clearTimeout(timer);
      timer = null;
    } else {
      poll();
    }
  });
  if (!document.hidden) timer = setTimeout(poll, POLL_MS);
}

// First load: ask who is signed in. /api/me answers 200 either way, so a
// signed-out visitor stays on the landing page without a 401 from
// /api/status. A signed-in one goes straight to the console.
async function start() {
  try {
    const me = await (await fetch('/api/me', { signal: AbortSignal.timeout(5000) })).json();
    if (!me.authenticated) return;
    applyRole(me.role, me.owner);
  } catch { /* hub unreachable: refresh() reports it */ }
  await refresh();
}

start();
startPolling();
