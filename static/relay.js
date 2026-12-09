const byId = id => document.getElementById(id);
const time = new Intl.DateTimeFormat(undefined, { timeStyle: 'medium' });
let sessionEpoch = 0;
let generation;
let refreshPending = false;
let lastStatus = null;

function setText(id, value) { byId(id).textContent = value; }

async function api(path, options) {
  const response = await fetch(path, options);
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    const error = new Error(body?.error?.message || `Request failed (${response.status}).`);
    error.status = response.status;
    throw error;
  }
  return response;
}

function loggedOut() {
  sessionEpoch += 1;
  generation?.abort();
  byId('console').hidden = true;
  byId('signin').hidden = false;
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

function renderOwners(owners) {
  const rows = owners.map(owner => {
    const reset = document.createElement('button');
    reset.className = 'secondary';
    reset.textContent = 'Reset password';
    reset.addEventListener('click', () => resetPassword(owner.name));
    const del = document.createElement('button');
    del.className = 'secondary danger';
    del.style.marginLeft = '6px';
    del.textContent = 'Delete';
    del.addEventListener('click', () => removeOwner(owner.name));
    const actions = document.createElement('span');
    actions.append(reset, del);
    return row([owner.name, time.format(owner.created_at * 1000), actions]);
  });
  if (!rows.length) rows.push(emptyRow('No owners yet. Add one below.', 3));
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
  const previous = select.value;
  const names = [...new Set(workers.flatMap(worker => worker.models))].sort();
  select.replaceChildren(...names.map(name => new Option(name, name)));
  if (!names.length) select.append(new Option('No models online', ''));
  if (names.includes(previous)) select.value = previous;
  byId('send').disabled = !names.length || Boolean(generation);
}

function render(data) {
  lastStatus = data;
  const workers = data.workers || [];
  setText('worker-count', workers.length);
  setText('waiting', data.waiting ?? 0);
  setText('succeeded', data.counts?.succeeded ?? 0);
  setText('preempts', data.counts?.preempts ?? 0);
  const workerRows = workers.map(worker => row([
    worker.name, worker.owner, worker.models.join(', '),
    `${worker.busy} / ${worker.slots}`, speed(worker.benchmark), speed(worker.average),
    time.format(worker.since * 1000),
  ]));
  if (!workerRows.length) workerRows.push(emptyRow('Start a worker CLI to connect a local model.', 7));
  byId('worker-rows').replaceChildren(...workerRows);
  renderOwners(data.owners || []);
  renderKeys(data.keys || [], data.owners || []);
  const activityRows = (data.activity || []).map(item => row([
    time.format(item.timestamp * 1000), item.model, item.preference,
    item.caller || 'guest', item.worker || '—',
    tag(String(item.status), item.status >= 300 ? 'warning' : ''),
    `${(item.ms || 0).toLocaleString()} ms`,
  ]));
  if (!activityRows.length) activityRows.push(emptyRow('Completed requests will appear here.', 7));
  byId('activity-rows').replaceChildren(...activityRows);
  updateModels();
}

async function refresh() {
  if (refreshPending) return;
  refreshPending = true;
  const epoch = sessionEpoch;
  try {
    const response = await api('/api/status', { signal: AbortSignal.timeout(5000) });
    const data = await response.json();
    if (epoch !== sessionEpoch) return;
    render(data);
    byId('console').hidden = false;
    byId('signin').hidden = true;
    byId('connection').classList.remove('stale');
    setText('connection', 'Live');
  } catch (error) {
    if (epoch !== sessionEpoch) return;
    if (error.status === 401) loggedOut();
    else if (byId('console').hidden) {
      byId('signin').hidden = false;
      setText('login-error', 'Relay temporarily unavailable.');
    } else {
      byId('connection').classList.add('stale');
      setText('connection', 'Reconnecting');
    }
  } finally {
    refreshPending = false;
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

async function resetPassword(name) {
  const password = prompt(`New password for ${name} (8+ characters):`);
  if (!password) return;
  try {
    await api(`/api/owners/${encodeURIComponent(name)}/password`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ password }),
    });
    setText('owner-feedback', `Password reset for ${name}.`);
  } catch (error) { setText('owner-feedback', error.message); }
}

byId('login').addEventListener('submit', async event => {
  event.preventDefault();
  const button = event.submitter;
  button.disabled = true;
  setText('login-error', '');
  try {
    await api('/api/login', { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ password: byId('password').value }), signal: AbortSignal.timeout(5000) });
    byId('password').value = '';
    await refresh();
  } catch (error) {
    setText('login-error', error.message);
  } finally {
    button.disabled = false;
  }
});

byId('logout').addEventListener('click', async () => {
  try { await api('/api/logout', { method: 'POST' }); } catch { /* ignore */ }
  loggedOut();
});

byId('owner-form').addEventListener('submit', async event => {
  event.preventDefault();
  setText('owner-feedback', '');
  try {
    await api('/api/owners', { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ name: byId('owner-name').value, password: byId('owner-password').value }) });
    byId('owner-name').value = '';
    byId('owner-password').value = '';
    setText('owner-feedback', 'Owner added.');
    await refresh();
  } catch (error) { setText('owner-feedback', error.message); }
});

byId('key-form').addEventListener('submit', async event => {
  event.preventDefault();
  setText('key-feedback', '');
  try {
    const response = await api('/api/keys', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ owner: byId('key-owner').value, label: byId('key-label').value }),
    });
    const data = await response.json();
    setText('key-secret-value', data.secret || '');
    byId('key-secret').hidden = false;
    byId('key-label').value = '';
    setText('key-feedback', 'API key created.');
    await refresh();
  } catch (error) { setText('key-feedback', error.message); }
});

async function removeKey(keyId, label) {
  if (!confirm(`Revoke the API key${label ? ` "${label}"` : ''}? Its secret stops working immediately and its usage history is deleted.`)) return;
  try {
    await api(`/api/keys/${encodeURIComponent(keyId)}`, { method: 'DELETE' });
    byId('key-secret').hidden = true;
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
    if (!response.ok) throw new Error(body?.error?.message || `Request failed (${response.status}).`);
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
refresh();
setInterval(() => { if (!byId('console').hidden || byId('signin').hidden) refresh(); }, 3000);