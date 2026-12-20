use instant_admin::ephemeral::create_ephemeral_app;
use serde_json::json;

fn uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[tokio::main]
async fn main() {
    println!("=== rust-instantdb live demo ===\n");

    // Step 1: Create ephemeral app
    println!("1. Creating ephemeral InstantDB app...");
    let app = create_ephemeral_app("rust-instantdb-showcase").await.unwrap();
    println!("   App ID: {}", app.id);

    // Step 2: Create admin client
    let client = instant_admin::AdminClient::new(&app.id, &app.admin_token);

    // Step 3: Seed data from Rust
    println!("\n2. Seeding data from Rust...");
    let counter_id = uuid();
    let tx_steps = json!([
        ["update", "messages", uuid(), {"text": "Hello from Rust! 🦀", "sender": "rust-instantdb", "ts": 1}],
        ["update", "messages", uuid(), {"text": "This data was written by the Rust admin client", "sender": "rust-instantdb", "ts": 2}],
        ["update", "messages", uuid(), {"text": "Open this page in two tabs to see real-time sync", "sender": "rust-instantdb", "ts": 3}],
        ["update", "counters", counter_id, {"count": 0, "label": "Global Counter"}],
        ["update", "todos", uuid(), {"text": "Try the collaborative drawing canvas", "done": false, "ts": 1}],
        ["update", "todos", uuid(), {"text": "Click the emoji reactions", "done": false, "ts": 2}],
        ["update", "todos", uuid(), {"text": "Open in two tabs to see cursors", "done": false, "ts": 3}],
    ]);
    let result = client.transact(&tx_steps).await.unwrap();
    println!("   Transact OK (tx-id: {})", result.get("tx-id").unwrap_or(&json!("?")));

    // Step 4: Verify
    println!("\n3. Verifying data...");
    let data = client.query(&json!({"messages": {}, "counters": {}, "todos": {}})).await.unwrap();
    let msg_count = data.get("messages").and_then(|v| v.as_array()).map(|a| a.len()).unwrap_or(0);
    let todo_count = data.get("todos").and_then(|v| v.as_array()).map(|a| a.len()).unwrap_or(0);
    println!("   {} messages, 1 counter, {} todos", msg_count, todo_count);

    // Step 5: Generate HTML
    println!("\n4. Generating demo...");
    let html = generate_html(&app.id, &counter_id);
    std::fs::write("demo.html", &html).unwrap();
    println!("   Written: demo.html");

    println!("\n5. Opening in browser...");
    let _ = std::process::Command::new("open").arg("demo.html").spawn();
    println!("\n   Open demo.html in multiple browser tabs to see real-time sync!");
    println!("   App expires in 14 days.");
}

fn generate_html(app_id: &str, counter_id: &str) -> String {
    format!(r##"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>rust-instantdb Showcase</title>
<style>
* {{ margin:0; padding:0; box-sizing:border-box; }}
body {{ font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif; background:#0a0a0a; color:#e0e0e0; }}

/* -- Nav tabs -- */
.tab-bar {{ display:flex; background:#111; border-bottom:2px solid #e94560; position:sticky; top:0; z-index:100; overflow-x:auto; }}
.tab-bar button {{ background:none; border:none; color:#888; padding:0.8rem 1.2rem; cursor:pointer; font-size:0.9rem; white-space:nowrap; border-bottom:2px solid transparent; margin-bottom:-2px; }}
.tab-bar button.active {{ color:#e94560; border-bottom-color:#e94560; }}
.tab-bar button:hover {{ color:#ff6b6b; }}

/* -- Status badge -- */
.status {{ position:fixed; top:0.6rem; right:1rem; padding:0.3rem 0.7rem; border-radius:6px; font-size:0.75rem; z-index:200; }}
.status.ok {{ background:#1b4332; color:#52b788; }}
.status.no {{ background:#4a1525; color:#e94560; }}

/* -- Page sections -- */
.page {{ display:none; padding:2rem; max-width:900px; margin:0 auto; }}
.page.active {{ display:block; }}
.page h2 {{ color:#ff6b35; margin-bottom:0.3rem; }}
.page .desc {{ color:#888; margin-bottom:1.5rem; font-size:0.9rem; }}

/* -- Cards -- */
.card {{ background:#1a1a2e; border:1px solid #333; border-radius:12px; padding:1.5rem; margin-bottom:1.5rem; }}
.card h3 {{ color:#e94560; margin-bottom:1rem; font-size:1rem; }}

/* -- Counter -- */
.counter-row {{ display:flex; align-items:center; gap:1rem; justify-content:center; }}
.counter-row .num {{ font-size:4rem; font-weight:bold; color:#e94560; min-width:120px; text-align:center; font-variant-numeric:tabular-nums; }}
.counter-row button {{ background:#e94560; color:white; border:none; width:50px; height:50px; border-radius:50%; cursor:pointer; font-size:1.5rem; }}
.counter-row button:hover {{ background:#ff6b6b; }}
.counter-row button:active {{ transform:scale(0.9); }}

/* -- Chat -- */
.msg {{ background:#16213e; padding:0.6rem 1rem; border-radius:8px; margin-bottom:0.4rem; }}
.msg .who {{ color:#ff6b35; font-weight:600; font-size:0.8rem; }}
.msg .txt {{ margin-top:0.2rem; }}
.input-row {{ display:flex; gap:0.5rem; margin-top:1rem; }}
.input-row input {{ flex:1; background:#16213e; border:1px solid #333; color:#e0e0e0; padding:0.6rem; border-radius:8px; font-size:1rem; }}
.input-row button {{ background:#ff6b35; color:white; border:none; padding:0.6rem 1.2rem; border-radius:8px; cursor:pointer; font-size:0.9rem; }}
.typing-ind {{ color:#888; font-size:0.8rem; min-height:1.2rem; margin-top:0.4rem; }}

/* -- Todos -- */
.todo {{ display:flex; align-items:center; gap:0.6rem; padding:0.5rem 0; border-bottom:1px solid #222; }}
.todo input[type=checkbox] {{ width:18px; height:18px; accent-color:#e94560; }}
.todo.done span {{ text-decoration:line-through; color:#666; }}
.todo .del {{ margin-left:auto; background:none; border:none; color:#e94560; cursor:pointer; font-size:1.1rem; opacity:0.5; }}
.todo .del:hover {{ opacity:1; }}

/* -- Avatars -- */
.avatars {{ display:flex; gap:-8px; margin-bottom:1rem; }}
.avatar {{ width:36px; height:36px; border-radius:50%; display:flex; align-items:center; justify-content:center; font-size:0.9rem; font-weight:bold; border:2px solid #0a0a0a; margin-left:-8px; }}
.avatar:first-child {{ margin-left:0; }}
.peer-count {{ color:#888; font-size:0.85rem; margin-left:0.5rem; line-height:36px; }}

/* -- Reactions -- */
.reaction-zone {{ min-height:200px; display:flex; align-items:center; justify-content:center; position:relative; overflow:hidden; border-radius:8px; background:#16213e; }}
.emoji-btn-row {{ display:flex; gap:0.5rem; margin-top:1rem; flex-wrap:wrap; }}
.emoji-btn {{ font-size:1.5rem; background:#16213e; border:1px solid #333; border-radius:8px; padding:0.5rem 0.8rem; cursor:pointer; }}
.emoji-btn:hover {{ background:#1a1a2e; border-color:#e94560; }}
.flying-emoji {{ position:absolute; font-size:2rem; pointer-events:none; animation:flyUp 2s ease-out forwards; }}
@keyframes flyUp {{ 0% {{ opacity:1; transform:translateY(0) scale(1) rotate(0deg); }} 100% {{ opacity:0; transform:translateY(-200px) scale(1.5) rotate(var(--rot)); }} }}

/* -- Canvas -- */
.canvas-wrap {{ position:relative; border-radius:8px; overflow:hidden; background:#16213e; }}
.canvas-wrap canvas {{ display:block; cursor:crosshair; }}
.canvas-tools {{ display:flex; gap:0.5rem; margin-top:0.8rem; align-items:center; flex-wrap:wrap; }}
.canvas-tools button {{ background:#16213e; border:1px solid #333; color:#e0e0e0; padding:0.4rem 0.8rem; border-radius:6px; cursor:pointer; font-size:0.85rem; }}
.canvas-tools button:hover {{ border-color:#e94560; }}
.color-dot {{ width:24px; height:24px; border-radius:50%; cursor:pointer; border:2px solid transparent; }}
.color-dot.active {{ border-color:white; }}

/* -- Cursors overlay -- */
#cursor-layer {{ position:fixed; top:0; left:0; width:100%; height:100%; pointer-events:none; z-index:150; }}
.peer-cursor {{ position:absolute; pointer-events:none; transition:left 80ms linear, top 80ms linear; }}
.peer-cursor .arrow {{ font-size:1.2rem; }}
.peer-cursor .label {{ font-size:0.7rem; padding:0.15rem 0.4rem; border-radius:4px; color:white; white-space:nowrap; margin-left:12px; margin-top:-4px; }}

/* -- Tic-tac-toe -- */
.ttt-board {{ display:grid; grid-template-columns:repeat(3,100px); grid-template-rows:repeat(3,100px); gap:4px; margin:1rem auto; width:fit-content; }}
.ttt-cell {{ background:#16213e; display:flex; align-items:center; justify-content:center; font-size:2.5rem; cursor:pointer; border-radius:8px; }}
.ttt-cell:hover {{ background:#1f2b4d; }}
.ttt-status {{ text-align:center; font-size:1.1rem; margin-bottom:1rem; min-height:1.5rem; }}

code {{ background:#16213e; padding:0.15rem 0.4rem; border-radius:4px; font-size:0.8rem; color:#ff6b35; }}
</style>
</head>
<body>

<div class="status no" id="status">connecting...</div>
<div id="cursor-layer"></div>

<nav class="tab-bar" id="tabs">
  <button class="active" data-tab="home">Home</button>
  <button data-tab="counter">Counter</button>
  <button data-tab="chat">Chat</button>
  <button data-tab="todos">Todos</button>
  <button data-tab="reactions">Reactions</button>
  <button data-tab="canvas">Drawing</button>
  <button data-tab="ttt">Tic-Tac-Toe</button>
</nav>

<!-- ==================== HOME ==================== -->
<section class="page active" id="p-home">
  <h2>rust-instantdb Showcase</h2>
  <p class="desc">All data seeded by Rust, synced live via InstantDB. Open in multiple tabs!</p>
  <div class="card">
    <h3>Who's Here</h3>
    <div id="avatars" class="avatars"></div>
    <p style="color:#888; font-size:0.85rem;">Each tab gets a random color. Open more tabs to see the avatar stack grow.</p>
  </div>
  <div class="card">
    <h3>How It Works</h3>
    <p style="line-height:1.6;">
      <code>cargo run -p hello-world-demo</code> creates an ephemeral InstantDB app,
      writes seed data via the <strong>Rust admin HTTP client</strong>, then generates this HTML.
      The browser connects to the <strong>same app</strong> via the InstantDB JS SDK over WebSocket.
      Everything syncs in real-time across all connected clients.
    </p>
    <p style="margin-top:0.8rem; line-height:1.6;">
      <strong>Persistent data</strong> (messages, todos, counter, drawings, game state) uses <code>db.transact()</code>.<br>
      <strong>Ephemeral data</strong> (cursors, typing, reactions, presence) uses <strong>rooms</strong>.
    </p>
  </div>
  <div class="card">
    <h3>App Info</h3>
    <p>App ID: <code>{app_id}</code></p>
    <p style="margin-top:0.3rem;">Expires in 14 days. All data is real, hitting the InstantDB cloud.</p>
  </div>
</section>

<!-- ==================== COUNTER ==================== -->
<section class="page" id="p-counter">
  <h2>Synced Counter</h2>
  <p class="desc">Click +/- in one tab, watch it update in another instantly.</p>
  <div class="card">
    <div class="counter-row">
      <button onclick="changeCount(-10)">-10</button>
      <button onclick="changeCount(-1)">-1</button>
      <div class="num" id="count">0</div>
      <button onclick="changeCount(1)">+1</button>
      <button onclick="changeCount(10)">+10</button>
    </div>
    <p style="text-align:center; margin-top:1rem; color:#888;">
      Uses <code>db.transact()</code> — persisted to InstantDB.
    </p>
  </div>
</section>

<!-- ==================== CHAT ==================== -->
<section class="page" id="p-chat">
  <h2>Live Chat</h2>
  <p class="desc">Messages persist. Typing indicator is ephemeral (rooms/presence).</p>
  <div class="card">
    <div id="messages" style="max-height:400px; overflow-y:auto;"></div>
    <div class="typing-ind" id="typing"></div>
    <div class="input-row">
      <input id="chatInput" placeholder="Type a message..." autocomplete="off" />
      <button onclick="sendChat()">Send</button>
    </div>
  </div>
</section>

<!-- ==================== TODOS ==================== -->
<section class="page" id="p-todos">
  <h2>Collaborative Todos</h2>
  <p class="desc">Add, check off, and delete — all synced in real-time.</p>
  <div class="card">
    <div id="todoList"></div>
    <div class="input-row">
      <input id="todoInput" placeholder="Add a todo..." autocomplete="off" />
      <button onclick="addTodo()">Add</button>
    </div>
  </div>
</section>

<!-- ==================== REACTIONS ==================== -->
<section class="page" id="p-reactions">
  <h2>Emoji Reactions</h2>
  <p class="desc">Fire-and-forget broadcasts via rooms/topics. Not persisted — just fun.</p>
  <div class="card">
    <div class="reaction-zone" id="reactionZone"></div>
    <div class="emoji-btn-row">
      <button class="emoji-btn" onclick="sendReaction('🔥')">🔥</button>
      <button class="emoji-btn" onclick="sendReaction('❤️')">❤️</button>
      <button class="emoji-btn" onclick="sendReaction('🎉')">🎉</button>
      <button class="emoji-btn" onclick="sendReaction('🦀')">🦀</button>
      <button class="emoji-btn" onclick="sendReaction('👀')">👀</button>
      <button class="emoji-btn" onclick="sendReaction('🚀')">🚀</button>
      <button class="emoji-btn" onclick="sendReaction('💯')">💯</button>
      <button class="emoji-btn" onclick="sendReaction('⚡')">⚡</button>
    </div>
  </div>
</section>

<!-- ==================== CANVAS ==================== -->
<section class="page" id="p-canvas">
  <h2>Collaborative Drawing</h2>
  <p class="desc">Draw together. Strokes are persisted — reload and they're still there.</p>
  <div class="card">
    <div class="canvas-wrap">
      <canvas id="drawCanvas" width="850" height="450"></canvas>
    </div>
    <div class="canvas-tools">
      <span style="color:#888; font-size:0.85rem;">Color:</span>
      <div class="color-dot active" style="background:#e94560" onclick="pickColor('#e94560',this)"></div>
      <div class="color-dot" style="background:#ff6b35" onclick="pickColor('#ff6b35',this)"></div>
      <div class="color-dot" style="background:#52b788" onclick="pickColor('#52b788',this)"></div>
      <div class="color-dot" style="background:#4cc9f0" onclick="pickColor('#4cc9f0',this)"></div>
      <div class="color-dot" style="background:#f72585" onclick="pickColor('#f72585',this)"></div>
      <div class="color-dot" style="background:#fff" onclick="pickColor('#ffffff',this)"></div>
      <span style="color:#888; font-size:0.85rem; margin-left:0.5rem;">Size:</span>
      <button onclick="setBrush(2)" style="font-size:0.7rem;">S</button>
      <button onclick="setBrush(5)">M</button>
      <button onclick="setBrush(12)" style="font-size:1.1rem;">L</button>
      <button onclick="clearCanvas()" style="margin-left:auto; color:#e94560;">Clear All</button>
    </div>
  </div>
</section>

<!-- ==================== TIC-TAC-TOE ==================== -->
<section class="page" id="p-ttt">
  <h2>Tic-Tac-Toe</h2>
  <p class="desc">Play against someone in another tab. Game state persisted.</p>
  <div class="card">
    <div class="ttt-status" id="tttStatus">Loading...</div>
    <div class="ttt-board" id="tttBoard"></div>
    <div style="text-align:center; margin-top:1rem;">
      <button onclick="resetGame()" style="background:#e94560; color:white; border:none; padding:0.5rem 1.2rem; border-radius:8px; cursor:pointer;">New Game</button>
    </div>
  </div>
</section>

<script type="module">
import {{ init, tx, id }} from 'https://esm.sh/@instantdb/core@0.17.4';

const APP_ID = '{app_id}';
const COUNTER_ID = '{counter_id}';
const db = init({{ appId: APP_ID }});
const myId = crypto.randomUUID();
const COLORS = ['#e94560','#ff6b35','#52b788','#4cc9f0','#f72585','#b5179e','#7209b7','#3a0ca3'];
const myColor = COLORS[Math.floor(Math.random()*COLORS.length)];
const myName = 'User-' + myId.slice(0,4);
let connected = false;

// ─── Tab switching ───
document.querySelectorAll('.tab-bar button').forEach(btn => {{
  btn.addEventListener('click', () => {{
    document.querySelectorAll('.tab-bar button').forEach(b => b.classList.remove('active'));
    document.querySelectorAll('.page').forEach(p => p.classList.remove('active'));
    btn.classList.add('active');
    document.getElementById('p-' + btn.dataset.tab).classList.add('active');
  }});
}});

// ─── Room for ephemeral features ───
const room = db.room('demo', 'main-room');

// ─── Presence (who's online + cursors) ───
room.publishPresence({{ name: myName, color: myColor, cursor: null }});

room.getPresence({{}}, (data) => {{
  if (!connected) {{
    connected = true;
    document.getElementById('status').className = 'status ok';
    document.getElementById('status').textContent = '● live';
  }}
  renderAvatars(data);
  renderCursors(data);
}});

function renderAvatars(data) {{
  const all = Object.values(data.peers || {{}});
  if (data.user) all.push(data.user);
  const el = document.getElementById('avatars');
  el.innerHTML = all.map(p =>
    `<div class="avatar" style="background:${{p.color || '#555'}}">${{(p.name||'?').slice(0,2)}}</div>`
  ).join('') + `<span class="peer-count">${{all.length}} online</span>`;
}}

// ─── Cursors ───
document.addEventListener('mousemove', (e) => {{
  room.publishPresence({{ cursor: {{ x: e.clientX, y: e.clientY }} }});
}});
document.addEventListener('mouseleave', () => {{
  room.publishPresence({{ cursor: null }});
}});

function renderCursors(data) {{
  const layer = document.getElementById('cursor-layer');
  const peers = data.peers || {{}};
  // Remove stale cursors
  layer.querySelectorAll('.peer-cursor').forEach(el => {{
    if (!peers[el.dataset.pid]) el.remove();
  }});
  for (const [pid, peer] of Object.entries(peers)) {{
    if (!peer.cursor) {{
      const old = layer.querySelector(`[data-pid="${{pid}}"]`);
      if (old) old.remove();
      continue;
    }}
    let el = layer.querySelector(`[data-pid="${{pid}}"]`);
    if (!el) {{
      el = document.createElement('div');
      el.className = 'peer-cursor';
      el.dataset.pid = pid;
      el.innerHTML = `<div class="arrow">↖</div><div class="label" style="background:${{peer.color||'#555'}}">${{peer.name||'?'}}</div>`;
      layer.appendChild(el);
    }}
    el.style.left = peer.cursor.x + 'px';
    el.style.top = peer.cursor.y + 'px';
  }}
}}

// ═══════════════════════ COUNTER ═══════════════════════
db.subscribeQuery({{ counters: {{}} }}, (r) => {{
  if (r.error) return;
  const c = (r.data?.counters||[]).find(c=>c.id===COUNTER_ID) || r.data?.counters?.[0];
  document.getElementById('count').textContent = c?.count ?? 0;
}});
window.changeCount = (d) => {{
  const cur = parseInt(document.getElementById('count').textContent)||0;
  db.transact(tx.counters[COUNTER_ID].update({{ count: cur+d }}));
}};

// ═══════════════════════ CHAT ═══════════════════════
db.subscribeQuery({{ messages: {{}} }}, (r) => {{
  if (r.error) return;
  const msgs = (r.data?.messages||[]).sort((a,b)=>(a.ts||0)-(b.ts||0));
  const el = document.getElementById('messages');
  el.innerHTML = msgs.map(m =>
    `<div class="msg"><span class="who">${{m.sender||'anon'}}</span><div class="txt">${{escHtml(m.text||'')}}</div></div>`
  ).join('') || '<p style="color:#888">No messages yet</p>';
  el.scrollTop = el.scrollHeight;
}});

// Typing indicator via presence
let typingTimeout;
document.getElementById('chatInput').addEventListener('input', () => {{
  room.publishPresence({{ isTyping: true }});
  clearTimeout(typingTimeout);
  typingTimeout = setTimeout(() => room.publishPresence({{ isTyping: false }}), 1500);
}});

room.getPresence({{}}, (data) => {{
  const typers = Object.values(data.peers||{{}}).filter(p => p.isTyping);
  const el = document.getElementById('typing');
  if (typers.length === 0) el.textContent = '';
  else if (typers.length === 1) el.textContent = typers[0].name + ' is typing...';
  else el.textContent = typers.length + ' people are typing...';
}});

window.sendChat = () => {{
  const input = document.getElementById('chatInput');
  const text = input.value.trim();
  if (!text) return;
  db.transact(tx.messages[id()].update({{ text, sender: myName, ts: Date.now() }}));
  input.value = '';
  room.publishPresence({{ isTyping: false }});
}};
document.getElementById('chatInput').addEventListener('keydown', e => {{ if (e.key==='Enter') window.sendChat(); }});

// ═══════════════════════ TODOS ═══════════════════════
db.subscribeQuery({{ todos: {{}} }}, (r) => {{
  if (r.error) return;
  const todos = (r.data?.todos||[]).sort((a,b)=>(a.ts||0)-(b.ts||0));
  document.getElementById('todoList').innerHTML = todos.map(t => `
    <div class="todo ${{t.done?'done':''}}">
      <input type="checkbox" ${{t.done?'checked':''}} onchange="toggleTodo('${{t.id}}', this.checked)" />
      <span>${{escHtml(t.text||'')}}</span>
      <button class="del" onclick="delTodo('${{t.id}}')">&times;</button>
    </div>
  `).join('') || '<p style="color:#888">No todos yet</p>';
}});
window.addTodo = () => {{
  const input = document.getElementById('todoInput');
  const text = input.value.trim();
  if (!text) return;
  db.transact(tx.todos[id()].update({{ text, done: false, ts: Date.now() }}));
  input.value = '';
}};
window.toggleTodo = (tid, done) => db.transact(tx.todos[tid].update({{ done }}));
window.delTodo = (tid) => db.transact(tx.todos[tid].delete());
document.getElementById('todoInput').addEventListener('keydown', e => {{ if(e.key==='Enter') window.addTodo(); }});

// ═══════════════════════ REACTIONS ═══════════════════════
room.subscribeTopic('emoji', (event, peer) => {{
  spawnEmoji(event.emoji, event.x, event.y, event.rot);
}});

window.sendReaction = (emoji) => {{
  const zone = document.getElementById('reactionZone');
  const rect = zone.getBoundingClientRect();
  const x = Math.random()*rect.width;
  const y = rect.height - 20;
  const rot = (Math.random()-0.5)*60;
  room.publishTopic('emoji', {{ emoji, x, y, rot }});
  spawnEmoji(emoji, x, y, rot);
}};

function spawnEmoji(emoji, x, y, rot) {{
  const zone = document.getElementById('reactionZone');
  const el = document.createElement('div');
  el.className = 'flying-emoji';
  el.textContent = emoji;
  el.style.left = x + 'px';
  el.style.bottom = '10px';
  el.style.setProperty('--rot', (rot||0)+'deg');
  zone.appendChild(el);
  setTimeout(() => el.remove(), 2100);
}}

// ═══════════════════════ DRAWING CANVAS ═══════════════════════
const canvas = document.getElementById('drawCanvas');
const ctx = canvas.getContext('2d');
let drawing = false;
let brushColor = '#e94560';
let brushSize = 5;
let currentStroke = [];

ctx.fillStyle = '#16213e';
ctx.fillRect(0, 0, canvas.width, canvas.height);

// Load persisted strokes
db.subscribeQuery({{ strokes: {{}} }}, (r) => {{
  if (r.error) return;
  ctx.fillStyle = '#16213e';
  ctx.fillRect(0, 0, canvas.width, canvas.height);
  const strokes = (r.data?.strokes||[]).sort((a,b)=>(a.ts||0)-(b.ts||0));
  for (const s of strokes) {{
    drawStroke(s.points, s.color, s.size);
  }}
}});

function drawStroke(points, color, size) {{
  if (!points || points.length < 2) return;
  ctx.strokeStyle = color || '#e94560';
  ctx.lineWidth = size || 5;
  ctx.lineCap = 'round';
  ctx.lineJoin = 'round';
  ctx.beginPath();
  ctx.moveTo(points[0], points[1]);
  for (let i = 2; i < points.length; i += 2) {{
    ctx.lineTo(points[i], points[i+1]);
  }}
  ctx.stroke();
}}

canvas.addEventListener('pointerdown', (e) => {{
  drawing = true;
  const rect = canvas.getBoundingClientRect();
  currentStroke = [e.clientX - rect.left, e.clientY - rect.top];
  canvas.setPointerCapture(e.pointerId);
}});

canvas.addEventListener('pointermove', (e) => {{
  if (!drawing) return;
  const rect = canvas.getBoundingClientRect();
  const x = e.clientX - rect.left;
  const y = e.clientY - rect.top;
  currentStroke.push(x, y);
  // Draw locally immediately
  const len = currentStroke.length;
  if (len >= 4) {{
    ctx.strokeStyle = brushColor;
    ctx.lineWidth = brushSize;
    ctx.lineCap = 'round';
    ctx.beginPath();
    ctx.moveTo(currentStroke[len-4], currentStroke[len-3]);
    ctx.lineTo(currentStroke[len-2], currentStroke[len-1]);
    ctx.stroke();
  }}
}});

canvas.addEventListener('pointerup', () => {{
  if (!drawing) return;
  drawing = false;
  if (currentStroke.length >= 4) {{
    db.transact(tx.strokes[id()].update({{
      points: currentStroke,
      color: brushColor,
      size: brushSize,
      ts: Date.now(),
      author: myName,
    }}));
  }}
  currentStroke = [];
}});

window.pickColor = (c, el) => {{
  brushColor = c;
  document.querySelectorAll('.color-dot').forEach(d => d.classList.remove('active'));
  el.classList.add('active');
}};
window.setBrush = (s) => {{ brushSize = s; }};
window.clearCanvas = () => {{
  if (!confirm('Clear ALL drawings? This deletes them for everyone.')) return;
  db.subscribeQuery({{ strokes: {{}} }}, (r) => {{
    if (r.error) return;
    const strokes = r.data?.strokes || [];
    if (strokes.length > 0) {{
      const ops = strokes.map(s => tx.strokes[s.id].delete());
      db.transact(ops);
    }}
  }});
}};

// ═══════════════════════ TIC-TAC-TOE ═══════════════════════
const GAME_ID = 'game-1';
db.subscribeQuery({{ games: {{}} }}, (r) => {{
  if (r.error) return;
  let game = (r.data?.games||[]).find(g=>g.id===GAME_ID);
  if (!game) {{
    // Initialize game
    db.transact(tx.games[GAME_ID].update({{
      board: ',,,,,,,,,',
      turn: 'X',
      winner: '',
      ts: Date.now(),
    }}));
    return;
  }}
  renderTTT(game);
}});

function renderTTT(game) {{
  const board = (game.board||',,,,,,,,,').split(',');
  const boardEl = document.getElementById('tttBoard');
  boardEl.innerHTML = '';
  for (let i = 0; i < 9; i++) {{
    const cell = document.createElement('div');
    cell.className = 'ttt-cell';
    cell.textContent = board[i] || '';
    cell.style.color = board[i]==='X' ? '#4cc9f0' : '#e94560';
    cell.addEventListener('click', () => playCell(i, board, game.turn, game.winner));
    boardEl.appendChild(cell);
  }}
  const st = document.getElementById('tttStatus');
  if (game.winner === 'draw') st.textContent = "It's a draw!";
  else if (game.winner) st.innerHTML = `<span style="color:${{game.winner==='X'?'#4cc9f0':'#e94560'}}">${{game.winner}}</span> wins!`;
  else st.innerHTML = `Turn: <span style="color:${{game.turn==='X'?'#4cc9f0':'#e94560'}}">${{game.turn}}</span>`;
}}

function playCell(i, board, turn, winner) {{
  if (winner || board[i]) return;
  board[i] = turn;
  const w = checkWinner(board);
  const full = board.every(c => c);
  db.transact(tx.games[GAME_ID].update({{
    board: board.join(','),
    turn: turn === 'X' ? 'O' : 'X',
    winner: w || (full ? 'draw' : ''),
  }}));
}}

function checkWinner(b) {{
  const lines = [[0,1,2],[3,4,5],[6,7,8],[0,3,6],[1,4,7],[2,5,8],[0,4,8],[2,4,6]];
  for (const [a,c,d] of lines) {{
    if (b[a] && b[a]===b[c] && b[a]===b[d]) return b[a];
  }}
  return null;
}}

window.resetGame = () => {{
  db.transact(tx.games[GAME_ID].update({{
    board: ',,,,,,,,,',
    turn: 'X',
    winner: '',
    ts: Date.now(),
  }}));
}};

// ─── Utility ───
function escHtml(s) {{ return s.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;'); }}
</script>
</body>
</html>"##,
    app_id = app_id,
    counter_id = counter_id,
    )
}
