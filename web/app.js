// Page logic for the nexus_cluster demo: loads the Python sources into Pyodide,
// advances the simulated cluster every frame, and draws its snapshot.
const $ = (id) => document.getElementById(id);
const N = 5, CX = 260, CY = 215, R = 160, NODE_R = 38;
const TERM_COLORS = ['#8fb8e8', '#d9b98a', '#7fd1a8', '#c79be0', '#ef8a8a', '#e6d27a', '#7fc8d1', '#b4c07a'];
const termColor = (t) => (t === 0 ? '#3a4a5e' : TERM_COLORS[(t - 1) % TERM_COLORS.length]);
const pos = (id) => {
  const a = -Math.PI / 2 + ((id - 1) / N) * 2 * Math.PI;
  return [CX + R * Math.cos(a), CY + R * Math.sin(a)];
};

let py, cluster, paused = false, speed = 1, last = performance.now(), snap = null;

async function boot() {
  if (typeof loadPyodide !== 'function') throw new Error('the Pyodide script did not load');
  py = await loadPyodide();
  for (const f of ['core/__init__.py', 'core/raft.py', 'core/raft_rpc.py', 'core/state_machine.py', 'core/storage.py', 'sim.py']) {
    const text = await (await fetch('py/' + f)).text();
    py.FS.mkdirTree('/app/core');
    py.FS.writeFile('/app/' + f, text);
  }
  py.runPython("import sys; sys.path.insert(0, '/app')");
  cluster = py.runPython('import sim; sim.Cluster()');
  $('loading').hidden = true;
  $('ring').hidden = false;
  $('write').disabled = false;
  $('read').disabled = false;
  buildActions();
  // Pressing a node crashes it, or restarts it if it is down. The SVG is redrawn
  // every frame, so a press and its release usually hit different elements and
  // "click" lands on the <svg> itself; pointerdown still has the real target.
  $('ring').addEventListener('pointerdown', (e) => {
    if (e.button !== 0) return;
    const g = e.target.closest('[data-node]');
    if (!g || !snap) return;
    const id = Number(g.dataset.node);
    snap.nodes[id - 1].down ? cluster.recover(id) : cluster.crash(id);
    tick(0);
  });
  loop();
}

function reset() {
  cluster.destroy();
  cluster = py.runPython('sim.Cluster()');
}

function buildActions() {
  const box = $('actions');
  box.textContent = '';
  for (let id = 1; id <= N; id++) {
    const col = document.createElement('div');
    col.innerHTML = `<span class="mono small" style="text-align:center">node ${id}</span>
      <button data-a="crash">crash</button><button data-a="cut" class="ghost">partition</button>
      <span class="kv" id="kv${id}"></span>`;
    col.querySelector('[data-a=crash]').onclick = () => {
      const n = snap.nodes[id - 1];
      n.down ? cluster.recover(id) : cluster.crash(id);
      tick(0);
    };
    col.querySelector('[data-a=cut]').onclick = () => { cluster.toggle_cut(id); tick(0); };
    box.append(col);
  }
}

function tick(dt) {
  if (dt > 0) {
    // Fixed small steps, so message ordering does not depend on the frame rate.
    let remaining = Math.min(dt, 0.25);
    while (remaining > 0) { const s = Math.min(remaining, 1 / 60); cluster.step(s); remaining -= s; }
  }
  snap = JSON.parse(cluster.snapshot());
  draw();
}

function loop() {
  const now = performance.now();
  const dt = ((now - last) / 1000) * speed;
  last = now;
  if (!paused) tick(dt);
  requestAnimationFrame(loop);
}

function draw() {
  const svg = $('ring');
  const parts = [];
  // links
  for (let a = 1; a <= N; a++) for (let b = a + 1; b <= N; b++) {
    const [x1, y1] = pos(a), [x2, y2] = pos(b);
    const na = snap.nodes[a - 1], nb = snap.nodes[b - 1];
    const broken = na.down || nb.down || na.cut || nb.cut;
    parts.push(`<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="${broken ? 'rgba(239,138,138,.12)' : 'rgba(143,184,232,.10)'}" stroke-dasharray="${broken ? '4 6' : ''}"/>`);
  }
  // messages
  for (const m of snap.flight) {
    const [x1, y1] = pos(m.from), [x2, y2] = pos(m.to);
    const p = Math.min(1, m.progress);
    const x = x1 + (x2 - x1) * p, y = y1 + (y2 - y1) * p;
    let color = m.type.startsWith('vote') || m.type.startsWith('pre') ? '#8fb8e8' : m.heartbeat ? '#4b5b6e' : '#d9b98a';
    if (m.doomed) color = '#ef8a8a';
    const r = m.kind === 'request' ? 5 : 3.5;
    parts.push(`<circle cx="${x}" cy="${y}" r="${r}" fill="${color}" opacity="${m.doomed ? 0.55 : 0.95}"/>`);
  }
  // nodes
  for (const n of snap.nodes) {
    const [x, y] = pos(n.id);
    const leader = n.state === 'leader' && !n.down;
    const pre = n.state === 'pre-candidate';
    const fill = n.down ? '#141a22' : leader ? 'rgba(217,185,138,.18)' : n.state === 'candidate' ? 'rgba(143,184,232,.18)' : pre ? 'rgba(143,184,232,.07)' : '#0d131d';
    const stroke = n.down ? '#3a4a5e' : leader ? '#d9b98a' : n.state === 'candidate' ? '#8fb8e8' : pre ? 'rgba(143,184,232,.55)' : '#2a3a4c';
    const frac = n.down || leader ? 0 : Math.max(0, Math.min(1, n.timeout / n.timeoutSpan));
    const arc = 2 * Math.PI * (NODE_R + 7);
    parts.push(`<g class="node" data-node="${n.id}" role="button" aria-label="node ${n.id}, ${n.down ? 'crashed, click to restart' : n.state + ', click to crash'}">
      <circle cx="${x}" cy="${y}" r="${NODE_R + 7}" fill="none" stroke="rgba(143,184,232,.35)" stroke-width="3"
        stroke-dasharray="${arc * frac} ${arc}" transform="rotate(-90 ${x} ${y})"/>
      <circle class="body" cx="${x}" cy="${y}" r="${NODE_R}" fill="${fill}" stroke="${stroke}" ${n.cut ? 'stroke-dasharray="5 4"' : ''}/>
      <text x="${x}" y="${y - 8}" font-size="15" fill="${n.down ? '#3a4a5e' : '#dfe7f2'}">${n.id}</text>
      <text x="${x}" y="${y + 8}" font-size="9.5" fill="#7a8ca0">${n.down ? 'crashed' : n.state}</text>
      <text x="${x}" y="${y + 20}" font-size="9.5" fill="${termColor(n.term)}">term ${n.term}</text>
      ${n.cut && !n.down ? `<text x="${x}" y="${y + NODE_R + 22}" font-size="9.5" fill="#ef8a8a">partitioned</text>` : ''}
    </g>`);
  }
  svg.innerHTML = parts.join('');
  $('clock').textContent = `t = ${snap.now.toFixed(1)} s · leader: ${snap.leader ?? 'none'}`;

  // logs
  const maxLen = Math.max(...snap.nodes.map((n) => n.log.length));
  const logs = $('logs');
  logs.innerHTML = snap.nodes.map((n) => {
    const cells = n.log.map((e) => {
      const label = e.op === 'SET' ? `${e.key}=${e.value}` : e.op === 'NOOP' ? 'no-op' : e.op;
      return `<span class="cell ${e.index > n.commit ? 'uncommitted' : ''}" style="background:${termColor(e.term)}" title="#${e.index} term ${e.term}: ${label}">${label}</span>`;
    }).join('');
    // Entries a snapshot replaced are gone from the log; the state they produced
    // is in the store instead.
    const compacted = n.snapshot ? `<span class="cell compacted" title="entries 1 to ${n.snapshot} were compacted into a snapshot">snapshot ≤${n.snapshot}</span>` : '';
    return `<div class="logrow"><span class="mono small ${n.down ? 'muted' : ''}">node ${n.id}</span><div class="cells">${compacted}${cells || (compacted ? '' : '<span class="muted small">empty</span>')}</div></div>`;
  }).join('') + `<p class="small muted" style="margin:6px 0 0">${maxLen} entries in the longest log, after compaction</p>`;

  for (const n of snap.nodes) {
    const kv = $('kv' + n.id);
    if (kv) kv.textContent = Object.entries(n.store).map(([k, v]) => `${k}=${v}`).join(' ') || '{}';
    const btn = kv?.parentElement.querySelector('[data-a=crash]');
    if (btn) btn.textContent = n.down ? 'restart' : 'crash';
    const cut = kv?.parentElement.querySelector('[data-a=cut]');
    if (cut) cut.textContent = n.cut ? 'reconnect' : 'partition';
  }

  const ev = $('events');
  const html = snap.events.slice().reverse().map((e) => `<div class="${e.kind}"><span class="muted">${e.t.toFixed(1)}s</span> ${e.text}</div>`).join('');
  if (ev.dataset.html !== html) { ev.innerHTML = html; ev.dataset.html = html; }
}

$('write').onclick = () => { cluster.write($('key').value, $('value').value); tick(0); };
$('read').onclick = () => { cluster.read($('key').value); tick(0); };
$('speed').oninput = (e) => { speed = Number(e.target.value); $('speedV').textContent = speed + '×'; };
$('drop').oninput = (e) => { cluster.drop = Number(e.target.value); $('dropV').textContent = Math.round(e.target.value * 100) + '%'; };
$('pause').onclick = () => { paused = !paused; $('pause').textContent = paused ? 'resume' : 'pause'; last = performance.now(); };
$('reset').onclick = () => { reset(); tick(0); };
boot().catch((err) => {
  $('loading').textContent = `could not start Python in this browser: ${err.message || err}. ` +
    'The Raft code and tests are in the repository.';
  $('loading').style.color = 'var(--err)';
});
