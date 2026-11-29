const rows = document.getElementById('rows');
const connection = document.getElementById('connection');
const empty = document.getElementById('empty');
const count = document.getElementById('count');
const selection = document.getElementById('selection');
const pause = document.getElementById('pause');
let socket;
let stopped = false;
let received = 0;
let selected;
let frame;
let retry;
const pending = [];
const slots = new Map();
const ms = us => (us / 1000).toFixed(3);
const duration = us => us === undefined ? '—' : `${ms(us)} ms`;
const describe = slot => `Slot ${slot.slot} · Agave ${duration(slot.agave)} · Firedancer ${duration(slot.firedancer)}`;

function clear() {
  pending.length = 0;
  rows.replaceChildren();
  slots.clear();
  empty.hidden = false;
  received = 0;
  count.textContent = '0 results';
  selection.textContent = 'Select a slot to inspect its durations.';
  selected = null;
}

function render() {
  frame = null;
  for (const sample of pending.splice(0)) {
    let slot = slots.get(sample.slot);
    if (!slot) {
      if (rows.children.length === 18 && sample.slot < Number(rows.lastElementChild.dataset.slot)) continue;
      const row = document.createElement('button');
      row.type = 'button';
      row.className = 'row sample';
      row.dataset.slot = sample.slot;
      row.setAttribute('aria-pressed', 'false');
      row.innerHTML = '<span class="slot"></span><span class="pair"><span class="track"><span class="bar agave" style="width:0"></span></span><span class="track"><span class="bar firedancer" style="width:0"></span></span></span><span class="values"><span class="agave-value">A —</span><span class="firedancer-value">F —</span></span>';
      row.querySelector('.slot').textContent = sample.slot;
      slot = { slot: sample.slot, row };
      slots.set(sample.slot, slot);
      row.addEventListener('click', () => {
        selected?.row.setAttribute('aria-pressed', 'false');
        selected = slot;
        row.setAttribute('aria-pressed', 'true');
        selection.textContent = describe(slot);
      });
      let before = rows.firstElementChild;
      while (before && Number(before.dataset.slot) > sample.slot) before = before.nextElementSibling;
      rows.insertBefore(row, before);
      if (rows.children.length > 18) {
        slots.delete(Number(rows.lastElementChild.dataset.slot));
        rows.lastElementChild.remove();
      }
    }
    slot[sample.client] = sample.replay_us;
    const bar = slot.row.querySelector(`.bar.${sample.client}`);
    bar.style.width = `${Math.min(sample.replay_us / 200, 100)}%`;
    bar.classList.toggle('overflow', sample.replay_us > 20000);
    slot.row.querySelector(`.${sample.client}-value`).textContent = `${sample.client === 'agave' ? 'A' : 'F'} ${ms(sample.replay_us)}`;
    slot.row.setAttribute('aria-label', describe(slot));
    if (selected === slot) selection.textContent = describe(slot);
    received++;
  }
  empty.hidden = rows.children.length > 0;
  count.textContent = `${received.toLocaleString()} results`;
}

function connect() {
  if (stopped) return;
  clearTimeout(retry);
  if (socket && socket.readyState <= WebSocket.OPEN) return;
  clear();
  connection.textContent = 'Connecting';
  const url = new URL('/live', window.location.href);
  url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
  const peer = new WebSocket(url);
  socket = peer;
  peer.addEventListener('open', () => {
    if (!stopped) connection.textContent = 'Connected · waiting for results';
  });
  peer.addEventListener('message', event => {
    if (stopped || document.hidden) return;
    const sample = JSON.parse(event.data);
    if (connection.textContent !== 'Live') connection.textContent = 'Live';
    pending.push(sample);
    if (frame === null || frame === undefined) frame = requestAnimationFrame(render);
  });
  peer.addEventListener('error', () => peer.close());
  peer.addEventListener('close', () => {
    if (peer !== socket) return;
    clear();
    connection.textContent = stopped ? 'Paused' : 'Disconnected';
    if (!stopped) retry = setTimeout(connect, 1000);
  });
}

pause.addEventListener('click', () => {
  stopped = !stopped;
  pause.textContent = stopped ? 'Resume' : 'Pause';
  if (stopped) {
    pending.length = 0;
    connection.textContent = 'Paused';
  } else if (socket.readyState === WebSocket.OPEN) {
    clear();
    connection.textContent = 'Live';
  } else {
    connect();
  }
});

document.addEventListener('visibilitychange', () => {
  pending.length = 0;
  if (!document.hidden) clear();
});
connect();
