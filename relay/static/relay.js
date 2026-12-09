const byId = id => document.getElementById(id);
const time = new Intl.DateTimeFormat(undefined, { timeStyle: 'medium' });
let workers = [];
let generation;
let sessionEpoch = 0;
let refreshPending = false;

function setText(id, value) {
  byId(id).textContent = value;
}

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
  workers = [];
  byId('worker-rows').replaceChildren();
  byId('activity-rows').replaceChildren();
  byId('completion').replaceChildren();
  byId('completion').hidden = true;
  byId('prompt').value = '';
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
  for (const value of values) {
    const cell = element.insertCell();
    cell.append(value);
  }
  return element;
}

function table(id, rows, columns, emptyText) {
  if (!rows.length) {
    const empty = row([emptyText]);
    empty.firstChild.colSpan = columns;
    empty.firstChild.className = 'empty';
    rows.push(empty);
  }
  byId(id).replaceChildren(...rows);
}

function updateModels() {
  const select = byId('model');
  const previous = select.value;
  const route = byId('pool').value;
  const names = [...new Set(workers.filter(worker => route === 'fast' || worker.pool === route)
    .flatMap(worker => worker.models))].sort();
  select.replaceChildren(...names.map(name => new Option(name, name)));
  if (!names.length) select.append(new Option('No models online', ''));
  if (names.includes(previous)) select.value = previous;
  byId('send').disabled = !names.length || Boolean(generation);
}

function render(data) {
  workers = data.workers;
  setText('worker-count', workers.length);
  setText('waiting', data.waiting);
  setText('succeeded', data.counts.succeeded ?? 0);
  setText('fallbacks', data.counts.fallbacks ?? 0);
  for (const pool of ['fast', 'slow']) {
    const members = workers.filter(worker => worker.pool === pool);
    const slots = members.reduce((sum, worker) => sum + worker.slots, 0);
    const busy = members.reduce((sum, worker) => sum + worker.busy, 0);
    setText(`${pool}-capacity`, `${slots - busy} / ${slots} free`);
  }
  const workerRows = workers.map(worker => {
    const element = row([worker.name, tag(worker.pool, worker.pool), worker.models.join(', '),
      `${worker.busy} / ${worker.slots}`, time.format(worker.since * 1000)]);
    element.cells[2].className = 'models';
    return element;
  });
  table('worker-rows', workerRows, 5, 'Start a worker CLI to connect a local model.');
  const activityRows = data.activity.map(item => row([time.format(item.timestamp * 1000), item.model,
    item.fallback ? 'fast → slow' : item.pool, item.worker || '—',
    tag(String(item.status), item.status >= 300 ? 'warning' : ''), `${item.ms.toLocaleString()} ms`]));
  table('activity-rows', activityRows, 6, 'Completed requests will appear here.');
  updateModels();
}

async function refresh() {
  if (refreshPending) return;
  refreshPending = true;
  const epoch = sessionEpoch;
  try {
    const response = await api('/dashboard/status', { signal: AbortSignal.timeout(5000) });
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
    if (epoch !== sessionEpoch && byId('signin').hidden) refresh();
  }
}

byId('login').addEventListener('submit', async event => {
  event.preventDefault();
  const button = event.submitter;
  button.disabled = true;
  setText('login-error', '');
  try {
    await api('/dashboard/session', { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ password: byId('password').value }), signal: AbortSignal.timeout(5000) });
    byId('password').value = '';
    byId('signin').hidden = true;
    await refresh();
  } catch (error) {
    setText('login-error', error.message);
  } finally {
    button.disabled = false;
  }
});

byId('logout').addEventListener('click', async () => {
  try {
    await api('/dashboard/session', { method: 'DELETE', signal: AbortSignal.timeout(5000) });
    loggedOut();
  } catch {
    setText('connection', 'Sign-out failed');
  }
});

byId('pool').addEventListener('change', updateModels);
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
  try {
    const response = await api(`/dashboard/chat/${byId('pool').value}`, { method: 'POST',
      signal: generation.signal, headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ model: byId('model').value, max_tokens: 512,
        messages: [{ role: 'user', content: byId('prompt').value }] }) });
    const body = await response.json();
    if (epoch === sessionEpoch) setText('completion', body.choices?.[0]?.message?.content || '(Empty response)');
  } catch (error) {
    if (epoch === sessionEpoch) setText('completion', error.name === 'AbortError' ? 'Stopped.' : error.message);
  } finally {
    generation = undefined;
    byId('stop').hidden = true;
    updateModels();
    if (epoch === sessionEpoch) refresh();
  }
});

for (const pool of ['fast', 'slow']) setText(`${pool}-url`, `${location.origin}/${pool}/v1`);
for (const button of document.querySelectorAll('.copy')) {
  button.addEventListener('click', async () => {
    try {
      await navigator.clipboard.writeText(byId(button.dataset.target).textContent);
      button.textContent = 'Copied';
    } catch {
      button.textContent = 'Copy failed';
    }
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
