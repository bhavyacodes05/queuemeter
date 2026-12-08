const byId = (id) => document.getElementById(id);
const runtime = document.documentElement.dataset.runtime || 'local';
const browserStateKey = 'queuemeter-hosted:v1';
let hostedState = null;
let loaded = runtime === 'local';
let liveTimers = false;
try {
  if (runtime === 'browser') hostedState = JSON.parse(sessionStorage.getItem(browserStateKey));
} catch {
  // Retain in-memory state when the browser blocks session storage.
}
if (runtime !== 'local') {
  byId('runtime-label').textContent = runtime === 'postgres' ? 'HOSTED LAB / POSTGRES' : 'HOSTED LAB / THIS TAB';
  byId('runtime-detail').textContent = runtime === 'postgres'
    ? 'An isolated queue backed by Postgres. The worker runs only when you click; there is no background consumer.'
    : 'This demo lives in this tab. Reloading keeps the demo when session storage is available; tabs do not share a real queue. Nothing runs in the background.';
}
const states = ['ready', 'delayed', 'leased', 'done', 'dead'];
let busy = false;
let actionRevision = 0;
let selected = null;
let traceState = null;
let ledgerSignature = '';
let traceSignature = '';

function node(tag, text, className) {
  const element = document.createElement(tag);
  element.textContent = text;
  if (className) element.className = className;
  return element;
}

function viewQuery() {
  const query = new URLSearchParams({filter: byId('job-filter').value});
  if (selected !== null) query.set('inspect', selected);
  return '?' + query;
}

function renderMix(metrics) {
  const sum = states.reduce((total, name) => total + metrics[name], 0);
  const labels = {ready: 'ready', delayed: 'waiting', leased: 'leased', done: 'complete', dead: 'dead letter'};
  const segments = states.filter((name) => metrics[name]).map((name) => {
    const segment = node('span', '', name + '-segment');
    segment.style.width = (metrics[name] / sum * 100) + '%';
    return segment;
  });
  byId('mix').replaceChildren(...segments);
  byId('mix-caption').textContent = sum
    ? states.filter((name) => metrics[name]).map((name) => metrics[name] + ' ' + labels[name]).join(' · ')
    : 'No messages in the queue.';
}

function renderLedger(data) {
  const jobs = byId('jobs');
  const signature = JSON.stringify([selected, byId('job-filter').value, data.jobs]);
  // Keep clickable elements stable during background refreshes.
  if (signature !== ledgerSignature) {
    ledgerSignature = signature;
    const focus = document.activeElement?.dataset?.jobId;
    jobs.replaceChildren();
    if (!data.jobs.length) {
      const row = node('tr', '');
      const empty = byId('job-filter').value === 'dead' ? 'No dead letters.' : 'No messages yet.';
      const cell = node('td', empty);
      cell.colSpan = 4;
      row.append(cell);
      jobs.append(row);
    }
    for (const job of data.jobs) {
      const row = node('tr', '');
      const jobCell = node('td', '');
      const inspect = node('button', '#' + job.id, 'job-link');
      inspect.type = 'button';
      inspect.dataset.jobId = String(job.id);
      inspect.setAttribute('aria-label', 'Inspect job ' + job.id);
      inspect.setAttribute('aria-pressed', String(selected === job.id));
      inspect.onclick = () => {
        selected = job.id;
        actionRevision++;
        byId('repair').checked = true;
        traceState = null;
        updateButtons();
        refresh();
      };
      jobCell.append(inspect);
      const badge = node('span', '', 'badge');
      const stateCell = node('td', '');
      stateCell.append(badge);
      const note = node('td', '');
      note.dataset.note = '';
      row.append(jobCell, stateCell, node('td', job.attempts + '/' + job.max_attempts), note);
      jobs.append(row);
      if (focus === String(job.id)) inspect.focus({preventScroll: true});
    }
  }
  for (const [index, job] of data.jobs.entries()) {
    const row = jobs.rows[index];
    const delayed = job.state === 'queued' && job.available > data.now;
    const label = delayed ? 'delayed' : job.state === 'queued' ? 'ready' : job.state;
    const until = delayed ? job.available : job.state === 'running' ? job.lease_until : null;
    const badge = row.querySelector('.badge');
    badge.textContent = label.toUpperCase();
    badge.className = 'badge ' + label;
    row.querySelector('[data-note]').textContent = until === null
      ? job.note : job.note + ' · ' + Math.ceil(until - data.now) + 's left';
  }
}

function renderTrace(trace) {
  traceState = trace;
  const signature = JSON.stringify([selected, trace]);
  if (signature === traceSignature) return;
  traceSignature = signature;
  const events = byId('trace-events');
  events.replaceChildren();
  if (!trace) {
    byId('trace-title').textContent = 'Job trace';
    byId('trace-summary').textContent = selected === null
      ? 'Select a message in the ledger to see exactly how it moved through the queue.'
      : 'This message is no longer in the queue.';
    byId('replay-controls').hidden = true;
    return;
  }
  const {job, history, claims, redrives} = trace;
  byId('trace-title').textContent = 'Job #' + job.id;
  const total = claims === 1 ? ' lease across all runs' : ' leases across all runs';
  const replays = redrives === 1 ? ' manual replay' : ' manual replays';
  byId('trace-summary').textContent = claims + total + ' · ' + redrives + replays + ' · ' + job.state;
  byId('replay-controls').hidden = job.state !== 'dead';
  for (const event of history) {
    const item = node('li', '');
    item.append(node('time', new Date(event.at * 1000).toISOString().slice(11, 19), 'trace-time'),
      node('span', event.event.toUpperCase(), 'event-type'), document.createTextNode(event.detail));
    events.append(item);
  }
}

function stateView(data) {
  loaded = true;
  if (runtime === 'browser' && data.state) {
    hostedState = data.state;
    try {
      sessionStorage.setItem(browserStateKey, JSON.stringify(hostedState));
    } catch {
      // The current page still works without storage permissions.
    }
  }
  const metrics = data.metrics;
  liveTimers = metrics.delayed > 0 || metrics.leased > 0;
  for (const key of [...states, 'retries', 'redrives', 'recovered', 'stale_acks']) {
    byId(key).textContent = metrics[key];
  }
  renderMix(metrics);
  byId('clock').textContent = 'SIM ' + new Date(data.now * 1000).toISOString().slice(11, 19) + ' UTC';
  byId('oldest').textContent = 'Oldest ready message: ' + (metrics.ready ? Math.floor(metrics.oldest_ready_s) + 's' : 'none');
  renderLedger(data);
  renderTrace(data.trace);
  const events = byId('events');
  events.replaceChildren();
  if (!data.events.length) events.append(node('li', 'No events yet.'));
  for (const event of data.events) {
    const item = node('li', '');
    item.append(node('span', event.event.toUpperCase(), 'event-type'),
      document.createTextNode((event.job_id ? '#' + event.job_id + ' · ' : '') + event.detail));
    events.append(item);
  }
  updateButtons();
}

async function refresh() {
  if (busy) return;
  const revision = actionRevision;
  try {
    const options = runtime === 'local' ? {} : {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(runtime === 'browser' ? {state: hostedState} : {})
    };
    const response = await fetch('/api/state' + viewQuery(), options);
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Could not read queue state.');
    if (!busy && revision === actionRevision) stateView(data);
  } catch (error) {
    if (!busy && revision === actionRevision) show(error.message, true);
  }
}

function show(message, error = false) {
  byId('status').textContent = message;
  byId('status').classList.toggle('error', error);
}

function updateButtons() {
  document.querySelectorAll('button').forEach((button) => button.disabled = busy || !loaded);
  byId('reset').disabled = busy || (!loaded && runtime !== 'browser');
  byId('job-filter').disabled = busy || !loaded;
  byId('repair').disabled = busy;
  byId('replay').disabled = busy || traceState?.job.state !== 'dead' || traceState?.job.id !== selected;
}

async function run(action, body, message) {
  if (busy) return;
  busy = true;
  actionRevision++;
  updateButtons();
  try {
    const response = await fetch('/api/' + action + viewQuery(), {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(runtime === 'browser' && action !== 'reset' ? {...body, state: hostedState} : body)
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'The operation failed.');
    if (action === 'reset') {
      selected = null;
      byId('repair').checked = true;
    }
    stateView(data);
    show(typeof message === 'function' ? message(data) : message);
  } catch (error) {
    show(error.message, true);
  } finally {
    busy = false;
    updateButtons();
  }
}

byId('job-filter').onchange = () => {
  actionRevision++;
  refresh();
};
byId('replay').onclick = () => {
  const repair = byId('repair').checked;
  run('redrive', {job_id: selected, repair}, 'Replayed job #' + selected + '. Process ready jobs to verify recovery.');
};
byId('enqueue').addEventListener('submit', (event) => {
  event.preventDefault();
  const body = Object.fromEntries(Array.from(new FormData(event.currentTarget), ([key, value]) => [key, Number(value)]));
  run('enqueue', body, 'Enqueued ' + body.count + ' jobs.');
});
byId('work').onclick = () => run('work', {count: 50}, (data) => data.processed
  ? 'Worker processed ' + data.processed + ' attempts. Check the ledger for results.' : 'No ready jobs. Advance the clock if jobs are delayed.');
byId('crash').onclick = () => run('crash', {}, (data) => data.processed
  ? 'Worker crashed after claim. The job stays leased until the clock passes its deadline.' : 'No ready job to claim.');
byId('advance').onclick = () => run('advance', {seconds: 20}, 'Clock advanced by 20 seconds.');
byId('reset').onclick = () => run('reset', {}, 'Reset the local demo queue.');
updateButtons();
refresh();
setInterval(() => {
  if (runtime === 'local' || (liveTimers && !document.hidden)) refresh();
}, runtime === 'local' ? 1100 : 4000);
