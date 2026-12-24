const $ = (id) => document.getElementById(id);
const SPEEDS = [['Slow', 0.01], ['Medium', 0.025], ['Fast', 0.05]];
const CENTER = { x: 320, y: 222 };
const RING = 158;
const DISC = 38;
const COUNT = 46;
const MAX_FRAMES = 20000;
const SPLIT_VOTE_SEED = 355;
const SAMPLES = [['city', 'Cairo'], ['drink', 'mint tea'], ['team', 'Al Ahly'], ['city', 'Giza'], ['lunch', 'koshari'], ['river', 'Nile']];

let live;
let frames = [];
let feed = [];
let past = null; // the moment being looked at, or null when live
let running = true;
let speed;
let carry = 0;
let split = null;
let guide = null;
let sample = 0;

const svg = (tag, attrs = {}, parent) => {
  const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
  parent?.append(el);
  return el;
};
const el = (tag, props = {}, ...children) => {
  const node = Object.assign(document.createElement(tag), props);
  node.append(...children);
  return node;
};
const hue = (term) => (term > 0 ? `t${(term - 1) % 5}` : 'tn');

// ---------- cluster ----------

const place = {};
const parts = {};

function buildNodes(ids) {
  $('nodes').replaceChildren();
  $('links').replaceChildren();
  ids.forEach((id, i) => {
    const angle = -Math.PI / 2 + (i * 2 * Math.PI) / ids.length;
    place[id] = { x: CENTER.x + RING * Math.cos(angle), y: CENTER.y + RING * Math.sin(angle) };
  });
  ids.forEach((a, i) => ids.slice(i + 1).forEach((b) =>
    svg('line', { class: 'link', x1: place[a].x, y1: place[a].y, x2: place[b].x, y2: place[b].y }, $('links'))));
  for (const id of ids) {
    const g = svg('g', { transform: `translate(${place[id].x} ${place[id].y})`, tabindex: 0, role: 'button' }, $('nodes'));
    svg('circle', { class: 'halo', r: COUNT + 9 }, g);
    svg('circle', { class: 'track', r: COUNT }, g);
    const count = svg('circle', { class: 'count', r: COUNT, transform: 'rotate(-90)', pathLength: 100 }, g);
    svg('circle', { class: 'disc', r: DISC }, g);
    svg('text', { class: 'num', y: 3 }, g).textContent = id.split('-')[1];
    const term = svg('text', { class: 'term', y: 20 }, g);
    const role = svg('text', { class: 'role', y: COUNT + 21 }, g);
    g.addEventListener('click', () => toggle(id));
    g.addEventListener('keydown', (e) => {
      if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); e.stopPropagation(); toggle(id); }
    });
    parts[id] = { g, count, term, role };
  }
}

const SHAPES = {
  ask: () => svg('circle', { class: 'm-ask', r: 7 }),
  yes: () => svg('path', { class: 'm-yes', d: 'M-6 0l4 5L6-5' }),
  no: () => svg('path', { class: 'm-no', d: 'M-5-5L5 5M5-5L-5 5' }),
  reject: () => svg('path', { class: 'm-no', d: 'M-4-4L4 4M4-4L-4 4' }),
  entries: () => svg('rect', { class: 'm-entries', x: -7, y: -7, width: 14, height: 14, rx: 2.5 }),
  heartbeat: () => svg('circle', { class: 'm-heartbeat', r: 4 }),
  ack: () => svg('circle', { class: 'm-heartbeat', r: 2.8 }),
};

const side = (cut, p) => Math.sign((cut.x2 - cut.x1) * (p.y - cut.y1) - (cut.y2 - cut.y1) * (p.x - cut.x1));

// How far along a→b the message meets the tear, or null if it doesn't.
function crossing(cut, a, b) {
  if (!cut || side(cut, a) === side(cut, b)) return null;
  const d = (p) => (cut.x2 - cut.x1) * (p.y - cut.y1) - (cut.y2 - cut.y1) * (p.x - cut.x1);
  return d(a) / (d(a) - d(b));
}

function drawMessages(frame, now) {
  const shapes = [];
  for (const f of frame.flights) {
    const progress = (now - f.sent) / (f.arrives - f.sent);
    if (progress < 0 || progress > 1) continue;
    const a = place[f.from], b = place[f.to];
    const length = Math.hypot(b.x - a.x, b.y - a.y);
    const pad = COUNT / length;
    const at = pad + progress * (1 - 2 * pad);
    const cross = crossing(frame.split, a, b);
    const blocked = cross !== null && at > cross - 0.03;
    if (blocked && at > cross + 0.12) continue;
    const u = blocked ? cross - 0.03 : at;
    const shape = blocked ? svg('path', { class: 'lost', d: 'M-4-4L4 4M4-4L-4 4' }) : SHAPES[f.kind]();
    if (!blocked) shape.classList.add(hue(f.term));
    shape.setAttribute('transform', `translate(${a.x + (b.x - a.x) * u} ${a.y + (b.y - a.y) * u})`);
    shapes.push(shape);
  }
  $('messages').replaceChildren(...shapes);
}

let tornFor;
function drawTear(cut) {
  if (cut === tornFor) return;
  tornFor = cut;
  $('tear').replaceChildren();
  $('split').textContent = cut ? 'Reconnect network' : 'Split network';
  if (!cut) return;
  const dx = cut.x2 - cut.x1, dy = cut.y2 - cut.y1, len = Math.hypot(dx, dy);
  const mid = { x: (cut.x1 + cut.x2) / 2, y: (cut.y1 + cut.y2) / 2 };
  let d = '';
  for (let s = -420, i = 0; s <= 420; s += 13, i++) {
    const jag = Math.sin(i * 2.4) * 5 + (i % 2 ? 4 : -4);
    d += `${i ? 'L' : 'M'}${(mid.x + (dx / len) * s - (dy / len) * jag).toFixed(1)} ${(mid.y + (dy / len) * s + (dx / len) * jag).toFixed(1)}`;
  }
  svg('path', { class: 'tear-edge', d }, $('tear'));
  svg('path', { class: 'tear', d }, $('tear'));
}

function drawNodes(frame, now) {
  for (const n of frame.nodes) {
    const p = parts[n.id];
    const role = !n.up ? 'down' : n.role.toLowerCase();
    const cls = `node ${role} ${hue(n.term)}`;
    if (p.cls !== cls) p.g.setAttribute('class', (p.cls = cls));
    const left = role === 'leader' ? 100 : Math.max(0, Math.min(1, (n.standsAt - now) / (n.standsAt - n.heard))) * 100;
    p.count.setAttribute('stroke-dasharray', `${left} 100`);
    p.count.style.opacity = left > 0.5 ? 1 : 0;
    const label = { down: 'Crashed', leader: 'Leader', candidate: 'Asking for votes', follower: '' }[role];
    if (p.label !== label) {
      p.role.textContent = p.label = label;
    }
    p.term.textContent = `term ${n.term}`;
    p.g.setAttribute('aria-label', `${n.id}, ${label || 'Follower'}, term ${n.term}. ${n.up ? 'Crash' : 'Restart'}`);
  }
}

// ---------- logs ----------

let logKey;
function drawLogs(frame) {
  const key = JSON.stringify(frame.nodes.map((n) => [n.up, n.commit, n.log]));
  if (key === logKey) return;
  logKey = key;
  const box = $('logs');
  const atEnd = box.scrollLeft + box.clientWidth >= box.scrollWidth - 30;
  const longest = Math.max(...frame.nodes.map((n) => n.log.length));
  const wide = Array.from({ length: longest }, (_, i) => frame.nodes.some((n) => n.log[i]?.key));
  box.replaceChildren(...frame.nodes.map((n) => {
    const known = n.up ? n.commit : 0;
    return el('div', { className: `row${n.up ? '' : ' down'}` },
      el('span', { className: 'name' }, n.id),
      ...n.log.map((e, i) => el('span', {
        className: `cell ${wide[i] ? 'wide' : 'slim'} ${hue(e.term)}${i < known ? ' done' : ''}`,
        title: `${e.key ? `${e.key} = ${e.value}` : 'Marks the start of a leader’s term'}, term ${e.term}${i < known ? ', committed' : ''}`,
      }, e.key ? `${e.key} = ${e.value}` : wide[i] ? 'new leader' : '★')));
  }));
  if (atEnd) box.scrollLeft = box.scrollWidth;
}

// ---------- words ----------

const leaders = (v) => v.nodes.filter((n) => n.up && n.role === 'Leader').sort((a, b) => b.term - a.term);
const majority = (v) => Math.floor(v.nodes.length / 2) + 1;
const group = (cut, id) => (cut ? side(cut, place[id]) : 0);

function describe(frame) {
  const up = frame.nodes.filter((n) => n.up);
  const need = majority(frame);
  const size = (n) => up.filter((m) => group(frame.split, m.id) === group(frame.split, n.id)).length;
  const [lead, stale] = leaders(frame);
  if (up.length < need) return `Only ${up.length} of ${frame.nodes.length} nodes are running. It takes ${need} to agree, so nothing new can be saved.`;
  if (lead && stale) {
    return size(stale) < need
      ? `Two nodes think they lead. ${stale.id} is cut off from the majority, so nothing it accepts can commit.`
      : `${lead.id} just won. ${stale.id} hasn’t heard yet that it was replaced.`;
  }
  if (lead && size(lead) < need) return `${lead.id} can only reach ${size(lead) - 1} other ${size(lead) === 2 ? 'node' : 'nodes'}. The other side will elect its own leader.`;
  const asking = up.filter((n) => n.role === 'Candidate');
  if (lead) return `${lead.id} leads. Its heartbeats keep restarting the others’ countdowns.`;
  if (frame.split && !up.some((n) => size(n) >= need)) return `No side of the split has ${need} running nodes, so nobody can win an election.`;
  if (asking.length > 1) return `${asking.map((n) => n.id).join(' and ')} are competing for votes. It takes ${need} to win.`;
  if (asking.length) return `${asking[0].id} is asking for votes. It needs ${need}, counting its own.`;
  return 'No leader yet. The first countdown to run out asks for votes.';
}

function sentence(e) {
  switch (e.kind) {
    case 'election-started': return `${e.node} heard from no leader, so it asks for votes in term ${e.term}.`;
    case 'vote-granted': return `${e.node} votes for ${e.peer}.`;
    case 'vote-refused':
      if (e.reason.startsWith('already')) return `${e.node} turns down ${e.peer}: it already voted${e.reason.endsWith(e.node) ? ' for itself' : ''}.`;
      return `${e.node} turns down ${e.peer}: ${e.reason}.`;
    case 'leader-elected': return `${e.node} becomes leader with ${e.reason}.`;
    case 'stepped-down': return `${e.node} steps down: ${e.reason}.`;
    case 'append-refused': return `${e.node} can’t accept data from ${e.peer} yet: ${e.reason}.`;
    case 'log-truncated': return `${e.node} drops an entry that never committed.`;
    case 'entry-committed': {
      const n = live.nodes.find((x) => x.id === e.node);
      const entry = n?.log[e.index - 1];
      if (n?.role !== 'Leader' || !entry?.key) return null;
      return `${entry.key} = ${entry.value} is committed: a majority saved it.`;
    }
  }
  return null;
}

function say(at, text, kind) {
  if (text) feed.push({ at, text, kind });
}

let feedKey;
function drawFeed(now) {
  const visible = feed.filter((f) => f.at <= now + 0.001);
  const key = `${feed.length}/${visible.length}`;
  if (key === feedKey) return;
  feedKey = key;
  $('feed').replaceChildren(...visible.slice(-60).reverse().map((f) =>
    el('li', { className: f.kind === 'you' ? 'you' : '' }, el('time', {}, `${(f.at / 1000).toFixed(2)} s`), el('span', {}, f.text))));
}

// ---------- time ----------

function refresh() {
  const before = live;
  live = JSON.parse(cluster.view());
  // Reuse unchanged nodes so a long history stays small.
  live.nodes = live.nodes.map((n, i) => {
    const old = before?.nodes[i];
    return old && JSON.stringify(old) === JSON.stringify(n) ? old : n;
  });
  live.split = split;
  for (const e of live.events) say(e.at, sentence(e), e.kind);
  if (frames.at(-1)?.now === live.now) frames.pop();
  frames.push(live);
  if (frames.length > MAX_FRAMES) frames.shift();
}

function frameAt(t) {
  let lo = 0, hi = frames.length - 1;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (frames[mid].now <= t) lo = mid; else hi = mid - 1;
  }
  return frames[lo];
}

// Acting on the past makes it the present.
function fork() {
  if (past === null) return;
  const at = frameAt(past);
  cluster.rewind(at.now);
  frames = frames.filter((f) => f.now <= at.now);
  feed = feed.filter((f) => f.at <= at.now);
  split = at.split;
  past = null;
  carry = 0;
  refresh();
}

function act(text, change) {
  leavePast();
  change();
  refresh();
  if (text) say(live.now, text, 'you');
}
function leavePast() { if (past !== null) { stopGuide(); fork(); } }

function toggle(id) {
  leavePast();
  const up = live.nodes.find((n) => n.id === id).up;
  act(`You ${up ? 'crashed' : 'restarted'} ${id}.`, () => (up ? cluster.crash(id) : cluster.restart(id)));
}

function write(id, key, value) {
  leavePast();
  if (!cluster.write(id, key, value)) return false;
  refresh();
  say(live.now, `You wrote ${key} = ${value} to ${id}.`, 'you');
  return true;
}

function cutAlong(cut) {
  const ids = live.nodes.map((n) => n.id);
  const left = ids.filter((id) => side(cut, place[id]) > 0);
  const right = ids.filter((id) => side(cut, place[id]) <= 0);
  if (!left.length || !right.length) return false;
  act(`You split ${left.join(', ')} from ${right.join(', ')}.`, () => { cluster.split(left, right); split = cut; });
  return true;
}

// A cut that leaves the leader and one neighbor in the minority.
function cutOffLeader() {
  const ids = live.nodes.map((n) => n.id);
  const i = Math.max(0, ids.indexOf(leaders(live)[0]?.id));
  const a = place[ids[i]], b = place[ids[(i + 1) % ids.length]];
  const dir = { x: (a.x + b.x) / 2 - CENTER.x, y: (a.y + b.y) / 2 - CENTER.y };
  const len = Math.hypot(dir.x, dir.y);
  const n = { x: dir.x / len, y: dir.y / len };
  const m = { x: CENTER.x + n.x * 42, y: CENTER.y + n.y * 42 };
  cutAlong({ x1: m.x - n.y * 200, y1: m.y + n.x * 200, x2: m.x + n.y * 200, y2: m.y - n.x * 200 });
}

function heal() {
  act('You reconnected the network.', () => { cluster.heal(); split = null; });
}

function start(seed) {
  cluster.start(5, seed);
  frames = []; feed = []; past = null; split = null; carry = 0; live = undefined;
  refresh();
}

// Open on a working cluster. The election is still there to rewind to.
function startWithLeader() {
  start(1 + Math.floor(Math.random() * 1e6));
  while (!settled() && live.now < 5000) {
    cluster.advance(4);
    refresh();
  }
}

// ---------- walkthroughs ----------

const lead = () => leaders(live)[0];
const settled = () => lead() && live.nodes.every((n) => n.commit > 0);
const has = (n, key, value) => n.log.slice(0, n.commit).some((e) => e.key === key && e.value === value);
const everyone = (key, value) => live.nodes.filter((n) => n.up).every((n) => has(n, key, value));
const elected = { text: () => 'Each ring is a countdown. The first node to reach zero asks the others for votes.', until: settled };

const GUIDES = {
  'crash-the-leader': {
    title: 'Crash the leader', about: 'Does saved data survive?', seed: 11,
    steps: [
      elected,
      { text: () => `${lead().id} won and now leads. Save something, so there’s data to lose.`, button: () => 'Write city = Cairo', run: () => write(lead().id, 'city', 'Cairo'), until: () => everyone('city', 'Cairo') },
      { text: () => 'All five nodes have it. Now take out the leader.', button: () => `Crash ${lead().id}`, run: (m) => { m.old = lead().id; m.term = lead().term; toggle(m.old); }, until: (m) => lead()?.term > m.term && lead().commit === lead().log.length },
      { text: (m) => `The heartbeats stopped, a countdown ran out, and ${lead().id} took over. Cairo is still there. Bring ${m.old} back.`, button: (m) => `Restart ${m.old}`, run: (m) => toggle(m.old), until: (m) => live.nodes.find((n) => n.id === m.old).commit >= lead().commit },
      { text: (m) => `${m.old} saw a newer term, so it follows ${lead().id} instead of fighting it. No data was lost.` },
    ],
  },
  'split-the-network': {
    title: 'Split the network', about: 'Two leaders, one truth.', seed: 11,
    steps: [
      elected,
      { text: () => `${lead().id} leads. Cut it off with just one other node.`, button: () => 'Split the network', run: (m) => { m.old = lead().id; m.term = lead().term; cutOffLeader(); }, until: (m) => lead()?.term > m.term && leaders(live).length > 1 && lead().commit === lead().log.length },
      { text: (m) => `The other three elected ${lead().id}, but ${m.old} doesn’t know. Try writing to ${m.old}.`, button: (m) => `Write city = Luxor to ${m.old}`, run: (m) => write(m.old, 'city', 'Luxor'), until: () => live.nodes.filter((n) => n.log.some((e) => e.value === 'Luxor')).length === 2 },
      { text: () => 'Only two nodes have Luxor. That isn’t a majority, so it stays dashed: not committed. Now write to the other side.', button: () => `Write city = Aswan to ${lead().id}`, run: () => write(lead().id, 'city', 'Aswan'), until: () => live.nodes.filter((n) => has(n, 'city', 'Aswan')).length >= 3 },
      { text: () => 'Three nodes have Aswan, so it’s committed. Put the network back together.', button: () => 'Reconnect', run: heal, until: () => everyone('city', 'Aswan') },
      { text: () => 'Everyone agrees on Aswan. Luxor is gone, but it was never confirmed as saved. That’s the promise: committed data stays, and uncommitted data may not.' },
    ],
  },
  'split-vote': {
    title: 'Force a tied election', about: 'What if nobody wins?', seed: SPLIT_VOTE_SEED,
    steps: [
      { text: () => 'I picked a start where three countdowns end almost together. Watch the rings.', until: () => live.nodes.filter((n) => n.role === 'Candidate').length >= 3 },
      { text: () => 'Three nodes are asking at once, and each voted for itself. Two votes are left, so nobody can reach three.', until: () => lead() },
      { text: () => `Each one drew a new random countdown. This time ${lead().id} went first and won. That randomness is how Raft breaks ties.` },
    ],
  },
  'catch-up': {
    title: 'Fall behind, then catch up', about: 'How a node repairs itself.', seed: 11,
    steps: [
      elected,
      { text: () => `${lead().id} leads. Take one of the followers offline.`, button: () => 'Crash a follower', run: (m) => { m.id = live.nodes.find((n) => n.role !== 'Leader').id; toggle(m.id); }, until: () => true },
      { text: () => 'Four of five is still a majority, so writes keep working. Save a few.', button: () => 'Write three values', run: () => { for (const [k, v] of [['drink', 'mint tea'], ['lunch', 'koshari'], ['river', 'Nile']]) write(lead().id, k, v); }, until: () => everyone('river', 'Nile') },
      { text: (m) => `${m.id} has missed all three. Bring it back and watch its row below.`, button: (m) => `Restart ${m.id}`, run: (m) => toggle(m.id), until: (m) => has(live.nodes.find((n) => n.id === m.id), 'river', 'Nile') },
      { text: (m) => `${m.id} told the leader where its log ends, and the leader sent what was missing.` },
    ],
  },
};

function drawGuide() {
  const box = $('guide');
  if (!guide) {
    box.replaceChildren(el('h2', {}, 'Try to break it'), el('ul', {}, ...Object.entries(GUIDES).map(([id, g]) =>
      el('li', {}, el('button', { type: 'button', onclick: () => startGuide(id) }, el('strong', {}, g.title), el('span', {}, g.about))))));
    return;
  }
  const g = GUIDES[guide.id];
  const step = g.steps[guide.step];
  const last = guide.step === g.steps.length - 1;
  const buttons = el('div');
  if (step.button && !guide.waiting) {
    buttons.append(el('button', { className: 'primary', type: 'button', onclick: () => {
      if (past !== null) { fork(); }
      guide.waiting = true;
      step.run(guide.memory);
      setRunning(true);
      drawGuide();
    } }, step.button(guide.memory)));
  }
  buttons.append(el('button', { type: 'button', onclick: stopGuide }, last ? 'Keep playing' : 'Leave walkthrough'));
  box.replaceChildren(el('div', { className: 'step' }, el('h2', {}, g.title), el('p', {}, guide.text), buttons));
}

function enterStep(i) {
  guide.step = i;
  const step = GUIDES[guide.id].steps[i];
  guide.waiting = !step.button;
  guide.text = step.text(guide.memory);
  setRunning(!step.button);
  drawGuide();
}

function startGuide(id) {
  start(GUIDES[id].seed);
  guide = { id, memory: {} };
  history.replaceState(null, '', `?try=${id}`);
  enterStep(0);
}

function stopGuide() {
  if (!guide) return;
  guide = null;
  history.replaceState(null, '', location.pathname);
  setRunning(true);
  drawGuide();
}

function followGuide() {
  if (!guide?.waiting || past !== null) return;
  const { until } = GUIDES[guide.id].steps[guide.step];
  if (until?.(guide.memory)) enterStep(guide.step + 1);
}

// ---------- controls ----------

function setRunning(on) {
  running = on;
  $('play').textContent = on ? 'Pause' : 'Play';
}

function drawControls(now) {
  $('scrub').min = frames[0].now;
  $('scrub').max = live.now;
  if (document.activeElement !== $('scrub') || past === null) $('scrub').value = now;
  $('clock').textContent = `Cluster time ${(now / 1000).toFixed(2)} s`;
  $('fork').hidden = past === null;
  const candidates = past === null ? leaders(live) : [];
  $('target-row').hidden = candidates.length < 2;
  const ids = candidates.map((n) => n.id).join();
  if ($('target').dataset.ids !== ids) {
    $('target').dataset.ids = ids;
    $('target').replaceChildren(...candidates.map((n) => el('option', {}, n.id)));
  }
}

function setSpeed(i) {
  const [name, rate] = SPEEDS[i];
  speed = rate;
  $('speed-label').textContent = name;
  $('speed').setAttribute('aria-valuetext', name);
}

function bind() {
  $('play').onclick = () => setRunning(!running);
  $('restart-all').onclick = () => {
    if (guide) return startGuide(guide.id);
    startWithLeader();
    setRunning(true);
  };
  $('split').onclick = () => { leavePast(); if (split) heal(); else cutOffLeader(); };
  $('fork').onclick = () => { stopGuide(); fork(); setRunning(true); };
  $('scrub').oninput = () => {
    const t = Number($('scrub').value);
    past = t >= live.now - 0.5 ? null : t;
    setRunning(false);
  };
  $('speed').oninput = () => setSpeed($('speed').value);
  $('write').onsubmit = (e) => {
    e.preventDefault();
    leavePast();
    const [first, second] = leaders(live);
    const id = second ? $('target').value : first?.id;
    const ok = id && write(id, $('key').value.trim(), $('value').value.trim());
    $('write-note').textContent = ok ? '' : 'There’s no leader right now to take the write. Wait for an election, or restart more nodes.';
    if (ok) {
      sample = (sample + 1) % SAMPLES.length;
      [$('key').value, $('value').value] = SAMPLES[sample];
    }
  };
  document.addEventListener('keydown', (e) => {
    if (e.key === ' ' && !e.target.closest('button, input, select, a')) { e.preventDefault(); setRunning(!running); }
  });

  const stage = $('cluster');
  const cut = $('cut');
  let from = null;
  const point = (e) => new DOMPoint(e.clientX, e.clientY).matrixTransform(stage.getScreenCTM().inverse());
  stage.addEventListener('pointerdown', (e) => {
    if (e.target.closest('.node')) return;
    from = point(e);
    stage.setPointerCapture(e.pointerId);
  });
  stage.addEventListener('pointermove', (e) => {
    if (!from) return;
    const to = point(e);
    for (const [k, v] of Object.entries({ x1: from.x, y1: from.y, x2: to.x, y2: to.y })) cut.setAttribute(k, v);
    cut.removeAttribute('hidden');
  });
  const finish = (e) => {
    if (!from) return;
    const a = from, b = point(e);
    from = null;
    cut.setAttribute('hidden', '');
    if (e.type === 'pointercancel' || Math.hypot(b.x - a.x, b.y - a.y) < 60) return;
    leavePast();
    if (!cutAlong({ x1: a.x, y1: a.y, x2: b.x, y2: b.y })) $('hint').textContent = 'That line missed: draw it so there are nodes on both sides.';
  };
  stage.addEventListener('pointerup', finish);
  stage.addEventListener('pointercancel', finish);
}

let statusText;
let previous;
function loop(at) {
  const dt = Math.min(at - (previous ?? at), 100) * speed;
  previous = at;
  if (running && past !== null) {
    past += dt;
    if (past >= live.now) past = null;
  } else if (running) {
    carry += dt;
    const whole = Math.floor(carry);
    if (whole > 0) {
      carry -= whole;
      cluster.advance(whole);
      refresh();
      followGuide();
    }
  }
  const now = past ?? live.now + carry;
  const frame = past === null ? live : frameAt(past);
  drawTear(frame.split);
  drawNodes(frame, now);
  drawMessages(frame, now);
  drawLogs(frame);
  drawFeed(now);
  drawControls(now);
  const text = describe(frame);
  if (text !== statusText) $('status').textContent = statusText = text;
  requestAnimationFrame(loop);
}

async function boot() {
  const go = new Go();
  const ready = new Promise((done) => { globalThis.clusterReady = done; });
  const { instance } = await WebAssembly.instantiateStreaming(fetch('raft.wasm'), go.importObject);
  go.run(instance);
  await ready;

  bind();
  setSpeed(1);
  startWithLeader();
  buildNodes(live.nodes.map((n) => n.id));
  const wanted = new URLSearchParams(location.search).get('try');
  if (GUIDES[wanted]) startGuide(wanted); else drawGuide();
  if (matchMedia('(prefers-reduced-motion: reduce)').matches && !guide) setRunning(false);
  requestAnimationFrame(loop);
}

boot().catch((err) => {
  console.error(err);
  $('status').textContent = 'The cluster couldn’t start. This page needs a browser with WebAssembly turned on.';
});
