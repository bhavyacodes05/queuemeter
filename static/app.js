const byId = (id) => document.getElementById(id);
let busy = false;
let actionRevision = 0;

function node(tag, text, className) {
  const element = document.createElement(tag);
  element.textContent = text;
  if (className) element.className = className;
  return element;
}

function stateView(data) {
  const metrics = data.metrics;
  for (const key of ['ready', 'delayed', 'leased', 'done', 'dead']) {
    byId(key).textContent = metrics[key];
  }
  byId('clock').textContent = 'SIM ' + new Date(data.now * 1000).toISOString().slice(11, 19) + ' UTC';
  byId('oldest').textContent = 'Oldest ready message: ' + (metrics.ready ? Math.floor(metrics.oldest_ready_s) + 's' : 'none');
  const jobs = byId('jobs');
  jobs.replaceChildren();
  if (!data.jobs.length) {
    const row = node('tr', '');
    const cell = node('td', 'No messages yet.');
    cell.colSpan = 4;
    row.append(cell);
    jobs.append(row);
  }
  for (const job of data.jobs) {
    const row = node('tr', '');
    const delayed = job.state === 'queued' && job.available > data.now;
    const label = delayed ? 'delayed' : job.state === 'queued' ? 'ready' : job.state;
    const until = delayed ? job.available : job.state === 'running' ? job.lease_until : null;
    const note = until === null ? job.note : `${job.note} · ${Math.ceil(until - data.now)}s left`;
    const stateCell = node('td', '');
    stateCell.append(node('span', label.toUpperCase(), 'badge ' + label));
    row.append(node('td', '#' + job.id), stateCell, node('td', `${job.attempts}/${job.max_attempts}`), node('td', note));
    jobs.append(row);
  }
  const events = byId('events');
  events.replaceChildren();
  if (!data.events.length) events.append(node('li', 'No events yet.'));
  for (const event of data.events) {
    const item = node('li', '');
    item.append(node('span', event.event.toUpperCase(), 'event-type'),
      document.createTextNode((event.job_id ? '#' + event.job_id + ' · ' : '') + event.detail));
    events.append(item);
  }
}

async function refresh() {
  if (busy) return;
  const revision = actionRevision;
  try {
    const response = await fetch('/api/state');
    if (!response.ok) throw new Error('Could not read queue state.');
    const data = await response.json();
    if (!busy && revision === actionRevision) stateView(data);
  } catch (error) {
    show(error.message, true);
  }
}

function show(message, error = false) {
  byId('status').textContent = message;
  byId('status').classList.toggle('error', error);
}

async function run(action, body, message) {
  if (busy) return;
  busy = true;
  actionRevision++;
  document.querySelectorAll('button').forEach((button) => button.disabled = true);
  try {
    const response = await fetch('/api/' + action, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(body)
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'The operation failed.');
    stateView(data);
    show(typeof message === 'function' ? message(data) : message);
  } catch (error) {
    show(error.message, true);
  } finally {
    busy = false;
    document.querySelectorAll('button').forEach((button) => button.disabled = false);
  }
}

byId('enqueue').addEventListener('submit', (event) => {
  event.preventDefault();
  const body = Object.fromEntries(Array.from(new FormData(event.currentTarget), ([key, value]) => [key, Number(value)]));
  run('enqueue', body, `Enqueued ${body.count} jobs.`);
});
byId('work').onclick = () => run('work', {count: 50}, (data) => data.processed
  ? `Worker processed ${data.processed} attempts. Check the ledger for results.` : 'No ready jobs. Advance the clock if jobs are delayed.');
byId('crash').onclick = () => run('crash', {}, (data) => data.processed
  ? 'Worker crashed after claim. The job stays leased until the clock passes its deadline.' : 'No ready job to claim.');
byId('advance').onclick = () => run('advance', {seconds: 20}, 'Clock advanced by 20 seconds.');
byId('reset').onclick = () => run('reset', {}, 'Reset the local demo queue.');
refresh();
setInterval(refresh, 1100);
