import fs from "fs";
import path from "path";
import express from "express";
import QRCode from "qrcode";
import pino from "pino";
import {
  makeWASocket,
  useMultiFileAuthState,
  DisconnectReason,
  fetchLatestBaileysVersion
} from "@whiskeysockets/baileys";

const app = express();
app.use(express.json({ limit: "4mb" }));

const PORT = Number(process.env.PORT || 3000);
const DATA_DIR = path.resolve(process.env.AUTH_DIR || "./auth_session");
const ACCOUNTS_FILE = path.join(DATA_DIR, "accounts.json");
const CONFIG_FILE = path.join(DATA_DIR, "panel_state.json");

fs.mkdirSync(DATA_DIR, { recursive: true });

const runtime = new Map();

function readJson(file, fallback) {
  try {
    if (!fs.existsSync(file)) return fallback;
    return JSON.parse(fs.readFileSync(file, "utf8"));
  } catch {
    return fallback;
  }
}

function writeJsonAtomic(file, data) {
  const tmp = `${file}.tmp`;
  fs.writeFileSync(tmp, JSON.stringify(data, null, 2), "utf8");
  fs.renameSync(tmp, file);
}

let accountsMeta = readJson(ACCOUNTS_FILE, []);
let panelState = readJson(CONFIG_FILE, {
  selectedAccountId: null,
  selectedGroupJid: "",
  delayMs: 3500,
  messagesText: "",
  tasks: [],
  rows: [],
  logs: []
});
if (!Array.isArray(panelState.tasks)) panelState.tasks = [];

function saveMeta() { writeJsonAtomic(ACCOUNTS_FILE, accountsMeta); }
function savePanelState() {
  writeJsonAtomic(CONFIG_FILE, {
    ...panelState,
    logs: (panelState.logs || []).slice(0, 200)
  });
}

function pushLog(msg) {
  const line = `[${new Date().toLocaleTimeString("tr-TR")}] ${msg}`;
  panelState.logs = [line, ...(panelState.logs || [])].slice(0, 200);
  savePanelState();
  console.log(line);
}

function ensureRuntime(id) {
  if (!runtime.has(id)) {
    runtime.set(id, {
      sock: null, qr: null, pairingCode: null, status: "disconnected",
      user: null, groups: [], reconnectTimer: null, retryCount: 0,
      queue: Promise.resolve(),
      taskTimer: null, taskRunning: false, taskIndex: 0
    });
  }
  return runtime.get(id);
}

function enqueue(id, fn) {
  const rt = ensureRuntime(id);
  const task = rt.queue.then(fn, fn);
  rt.queue = task.catch(() => {});
  return task;
}

async function refreshGroups(accountId) {
  const rt = ensureRuntime(accountId);
  if (!rt.sock || rt.status !== "connected") return rt.groups;
  try {
    const res = await rt.sock.groupFetchAllParticipating();
    const list = Object.values(res || {})
      .map((g) => ({ jid: g.id, subject: g.subject || g.id, size: g.participants?.length || 0 }))
      .sort((a, b) => a.subject.localeCompare(b.subject, "tr"));
    rt.groups = list;
    return list;
  } catch (err) {
    pushLog(`[${accountId}] Grup listesi alınamadı: ${err.message}`);
    return rt.groups;
  }
}

function scheduleReconnect(accountId) {
  const rt = ensureRuntime(accountId);
  if (rt.reconnectTimer) clearTimeout(rt.reconnectTimer);
  rt.retryCount = Math.min((rt.retryCount || 0) + 1, 8);
  const delay = Math.min(2000 * Math.pow(1.5, rt.retryCount - 1), 30000);
  pushLog(`[${accountId}] ${Math.round(delay / 1000)}sn içinde yeniden bağlanacak...`);
  rt.reconnectTimer = setTimeout(() => {
    connectAccount(accountId).catch((e) => pushLog(`[${accountId}] Reconnect hatası: ${e.message}`));
  }, delay);
}

async function connectAccount(accountId) {
  const meta = accountsMeta.find((a) => a.id === accountId);
  if (!meta) throw new Error("Hesap bulunamadı.");

  const rt = ensureRuntime(accountId);
  if (rt.reconnectTimer) { clearTimeout(rt.reconnectTimer); rt.reconnectTimer = null; }

  const authPath = path.join(DATA_DIR, `session_${accountId}`);
  fs.mkdirSync(authPath, { recursive: true });

  rt.status = "connecting";
  rt.pairingCode = null;

  const { state, saveCreds } = await useMultiFileAuthState(authPath);
  const { version } = await fetchLatestBaileysVersion();

  if (rt.sock?.ws) { try { rt.sock.ws.close(); } catch {} }

  const sock = makeWASocket({
    version, auth: state,
    logger: pino({ level: "silent" }),
    browser: ["WazerMulti", "Chrome", "1.0.0"],
    markOnlineOnConnect: false,
    keepAliveIntervalMs: 25000,
    syncFullHistory: false
  });
  rt.sock = sock;

  sock.ev.on("creds.update", async () => {
    try { await saveCreds(); } catch (err) { pushLog(`[${meta.name}] creds hatası: ${err.message}`); }
  });

  sock.ev.on("connection.update", async ({ connection, lastDisconnect, qr }) => {
    if (qr) {
      rt.qr = await QRCode.toDataURL(qr);
      rt.status = "qr_ready";
      pushLog(`[${meta.name}] QR hazır.`);
    }
    if (connection === "open") {
      rt.qr = null; rt.pairingCode = null; rt.status = "connected"; rt.retryCount = 0;
      rt.user = sock?.user?.id || meta.name;
      meta.connectedAt = new Date().toISOString();
      saveMeta();
      pushLog(`[${meta.name}] Bağlandı (${rt.user}).`);
      await refreshGroups(accountId);
    }
    if (connection === "close") {
      rt.status = "disconnected";
      const code = lastDisconnect?.error?.output?.statusCode;
      const loggedOut = code === DisconnectReason.loggedOut;
      pushLog(`[${meta.name}] Bağlantı kapandı (kod: ${code || "?"}).`);
      if (!loggedOut) scheduleReconnect(accountId);
      else pushLog(`[${meta.name}] Oturum çıkış yaptı; hesabı silip yeniden ekleyin.`);
    }
  });
}

function parseLines(text) {
  return String(text || "").split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
}

/* ================= GÖREV (TASK) SİSTEMİ ================= */

function stopTask(taskId) {
  const task = panelState.tasks.find((t) => t.id === taskId);
  if (!task) return;
  task.enabled = false;
  const rt = ensureRuntime(task.accountId);
  if (rt.taskTimer) { clearTimeout(rt.taskTimer); rt.taskTimer = null; }
  savePanelState();
}

function stopAllTasks() {
  for (const t of panelState.tasks) t.enabled = false;
  for (const [, rt] of runtime.entries()) {
    rt.taskRunning = false;
    if (rt.taskTimer) { clearTimeout(rt.taskTimer); rt.taskTimer = null; }
  }
  savePanelState();
}

async function tickTask(taskId) {
  const task = panelState.tasks.find((t) => t.id === taskId);
  if (!task || !task.enabled) return;

  const rt = ensureRuntime(task.accountId);
  const lines = parseLines(task.messagesText);
  const delayMs = Math.max(800, Number(task.delayMs || 3500));

  if (!task.accountId || !task.groupJid || lines.length === 0) {
    pushLog(`[Görev:${task.name}] Durdu: hesap/grup/mesaj eksik.`);
    task.enabled = false;
    savePanelState();
    return;
  }

  if (rt.status !== "connected" || !rt.sock?.user) {
    pushLog(`[Görev:${task.name}] Seçili hesap bağlı değil, 3sn sonra tekrar denenecek.`);
    rt.taskTimer = setTimeout(() => tickTask(taskId), 3000);
    return;
  }

  const idx = (rt.taskIndex || 0) % lines.length;
  const text = lines[idx];
  rt.taskIndex = idx + 1;

  const row = {
    id: `${Date.now()}-${idx}`,
    time: new Date().toLocaleTimeString("tr-TR"),
    accountId: task.accountId,
    groupJid: task.groupJid,
    text,
    status: "gönderiliyor"
  };
  panelState.rows = [row, ...(panelState.rows || [])].slice(0, 100);
  savePanelState();

  try {
    await enqueue(task.accountId, async () => {
      await rt.sock.sendMessage(task.groupJid, { text });
    });
    row.status = "gönderildi";
    pushLog(`[Görev:${task.name}] [${idx + 1}/${lines.length}] -> ${task.groupJid}`);
  } catch (err) {
    row.status = `hata: ${err.message}`;
    pushLog(`[Görev:${task.name}] Hata: ${err.message}`);
  }
  savePanelState();

  if (task.enabled) {
    rt.taskTimer = setTimeout(() => tickTask(taskId), delayMs);
  }
}

function startTask(taskId) {
  const task = panelState.tasks.find((t) => t.id === taskId);
  if (!task) throw new Error("Görev bulunamadı.");
  const lines = parseLines(task.messagesText);
  if (!task.accountId || !task.groupJid || lines.length === 0) {
    throw new Error("Hesap, grup ve en az 1 satır mesaj gerekli.");
  }
  const rt = ensureRuntime(task.accountId);
  if (rt.taskTimer) { clearTimeout(rt.taskTimer); rt.taskTimer = null; }
  task.enabled = true;
  savePanelState();
  pushLog(`[Görev:${task.name}] Başlatıldı (${lines.length} mesaj, ${task.delayMs}ms).`);
  tickTask(taskId);
}

/* ================= API ================= */

function getSnapshot() {
  const accounts = accountsMeta.map((m) => {
    const rt = ensureRuntime(m.id);
    return {
      id: m.id, name: m.name, status: rt.status, user: rt.user,
      qr: rt.qr, pairingCode: rt.pairingCode, groups: rt.groups
    };
  });
  return { accounts, state: panelState };
}

app.get("/api/state", (_req, res) => res.json(getSnapshot()));

app.post("/api/accounts", async (req, res) => {
  try {
    const name = String(req.body?.name || "").trim() || `Hesap-${accountsMeta.length + 1}`;
    const id = `acc_${Date.now().toString(36)}`;
    const meta = { id, name, createdAt: new Date().toISOString() };
    accountsMeta.push(meta);
    saveMeta();
    panelState.selectedAccountId = id;
    savePanelState();
    await connectAccount(id);
    res.json({ ok: true, account: meta });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post("/api/accounts/:id/connect", async (req, res) => {
  try { await connectAccount(req.params.id); res.json({ ok: true }); }
  catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

app.delete("/api/accounts/:id", (req, res) => {
  const id = req.params.id;
  const rt = runtime.get(id);
  if (rt?.taskTimer) clearTimeout(rt.taskTimer);
  if (rt?.reconnectTimer) clearTimeout(rt.reconnectTimer);
  try { rt?.sock?.ws?.close(); } catch {}
  runtime.delete(id);
  accountsMeta = accountsMeta.filter((a) => a.id !== id);
  saveMeta();
  fs.rmSync(path.join(DATA_DIR, `session_${id}`), { recursive: true, force: true });
  panelState.tasks = panelState.tasks.filter((t) => t.accountId !== id);
  if (panelState.selectedAccountId === id) {
    panelState.selectedAccountId = accountsMeta[0]?.id || null;
  }
  savePanelState();
  res.json({ ok: true });
});

app.post("/api/accounts/:id/pair", async (req, res) => {
  try {
    const rt = ensureRuntime(req.params.id);
    if (!rt.sock) return res.status(400).json({ ok: false, error: "Soket hazır değil." });
    const phone = String(req.body?.phone || "").replace(/\D/g, "");
    const code = await rt.sock.requestPairingCode(phone);
    rt.pairingCode = code;
    res.json({ ok: true, code });
  } catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

app.post("/api/accounts/:id/groups", async (req, res) => {
  const groups = await refreshGroups(req.params.id);
  res.json({ ok: true, groups });
});

app.post("/api/config", (req, res) => {
  const { selectedAccountId, selectedGroupJid, delayMs, messagesText } = req.body || {};
  if (selectedAccountId !== undefined) panelState.selectedAccountId = selectedAccountId;
  if (selectedGroupJid !== undefined) panelState.selectedGroupJid = selectedGroupJid;
  if (delayMs !== undefined) panelState.delayMs = Math.max(800, Number(delayMs) || 3500);
  if (messagesText !== undefined) panelState.messagesText = String(messagesText);
  savePanelState();
  res.json({ ok: true });
});

app.post("/api/tasks", (req, res) => {
  try {
    const { name, accountId, groupJid, delayMs, messagesText } = req.body || {};
    if (!accountId || !groupJid) return res.status(400).json({ ok: false, error: "Hesap ve grup seç." });
    const task = {
      id: `task_${Date.now().toString(36)}`,
      name: String(name || "").trim() || `Görev-${panelState.tasks.length + 1}`,
      accountId,
      groupJid,
      delayMs: Math.max(800, Number(delayMs) || 3500),
      messagesText: String(messagesText || ""),
      enabled: false,
      createdAt: new Date().toISOString()
    };
    panelState.tasks.push(task);
    savePanelState();
    res.json({ ok: true, task });
  } catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

app.post("/api/tasks/:id/update", (req, res) => {
  const task = panelState.tasks.find((t) => t.id === req.params.id);
  if (!task) return res.status(404).json({ ok: false, error: "Görev bulunamadı." });
  const b = req.body || {};
  if (b.name !== undefined) task.name = String(b.name).trim() || task.name;
  if (b.accountId !== undefined) task.accountId = b.accountId;
  if (b.groupJid !== undefined) task.groupJid = b.groupJid;
  if (b.delayMs !== undefined) task.delayMs = Math.max(800, Number(b.delayMs) || 3500);
  if (b.messagesText !== undefined) task.messagesText = String(b.messagesText);
  savePanelState();
  res.json({ ok: true, task });
});

app.post("/api/tasks/:id/start", (req, res) => {
  try { startTask(req.params.id); res.json({ ok: true }); }
  catch (err) { res.status(400).json({ ok: false, error: err.message }); }
});

app.post("/api/tasks/:id/stop", (req, res) => {
  stopTask(req.params.id);
  res.json({ ok: true });
});

app.delete("/api/tasks/:id", (req, res) => {
  const task = panelState.tasks.find((t) => t.id === req.params.id);
  if (task) {
    const rt = ensureRuntime(task.accountId);
    if (rt.taskTimer) { clearTimeout(rt.taskTimer); rt.taskTimer = null; }
  }
  panelState.tasks = panelState.tasks.filter((t) => t.id !== req.params.id);
  savePanelState();
  res.json({ ok: true });
});

app.get("/", (_req, res) => {
  res.type("html").send(HTML_PAGE);
});
const HTML_PAGE = `<!doctype html>
<html lang="tr">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>WAZER BAILEYS MULTI</title>
<style>
  :root{--bg:#060607;--card:#101114;--border:#23262d;--text:#f3f4f6;--muted:#9ca3af;--ok:#16a34a;--stop:#dc2626;--pair:#2563eb}
  *{box-sizing:border-box}
  body{margin:0;background:var(--bg);color:var(--text);font-family:system-ui,-apple-system,sans-serif;padding:12px}
  .wrap{max-width:760px;margin:0 auto}
  .card{background:var(--card);border:1px solid var(--border);border-radius:14px;padding:14px;margin-bottom:12px}
  .row{display:flex;gap:8px;flex-wrap:wrap;margin-top:8px}
  input,select,textarea,button{border-radius:10px;border:1px solid var(--border);background:#0a0b0e;color:var(--text);font-size:14px;padding:10px 12px}
  input,select{flex:1;min-width:160px}
  textarea{width:100%;min-height:80px;resize:vertical;margin-top:8px}
  button{cursor:pointer;font-weight:700}
  .ok{background:var(--ok);border-color:var(--ok)}
  .stop{background:var(--stop);border-color:var(--stop)}
  .pair{background:var(--pair);border-color:var(--pair)}
  .qr{display:block;margin:10px auto;max-width:210px;background:#fff;padding:8px;border-radius:10px}
  .code{text-align:center;font-size:22px;font-weight:800;letter-spacing:4px;color:#60a5fa}
  table{width:100%;border-collapse:collapse;font-size:12px;margin-top:8px}
  th,td{border-top:1px solid #1c1f26;padding:7px 6px;text-align:left;word-break:break-word}
  .pill{display:inline-block;padding:3px 8px;border-radius:999px;font-size:11px;font-weight:700;background:#1f2937}
  .pill.connected{background:#052e16;color:#4ade80}
  .muted{color:var(--muted);font-size:12px}
  .task{border:1px solid var(--border);border-radius:12px;padding:10px;margin-top:10px}
  .task.on{border-color:#166534}
</style>
</head>
<body>
<div class="wrap">
  <div class="card">
    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">
      <strong>Hesap Yönetimi (Kalıcı)</strong>
    </div>
    <div class="row">
      <input id="accName" placeholder="Yeni hesap adı (örn. Ana Hat)" />
      <button class="pair" onclick="addAccount()">Hesap Ekle & Bağla</button>
    </div>
    <div class="row">
      <select id="accSelect" onchange="onAccountChange()"></select>
      <button onclick="refreshGroups()">Grupları Çek</button>
      <button class="stop" onclick="deleteAccount()">Sil</button>
    </div>
    <div class="row">
      <input id="pairPhone" placeholder="Kod ile bağlan: 905xxxxxxxxx" />
      <button class="pair" onclick="pairPhone()">Kod Al</button>
    </div>
    <div id="pairCode" class="code"></div>
    <img id="qrImg" class="qr" style="display:none" alt="QR" />
  </div>

  <div class="card">
    <strong>Gönderim Tablosu</strong>
    <table><thead><tr><th>Saat</th><th>Grup</th><th>Durum</th><th>Mesaj</th></tr></thead><tbody id="rows"></tbody></table>
  </div>

  <div class="card">
    <strong>Kayıtlar</strong>
    <table><tbody id="logs"></tbody></table>
  </div>

  <div class="card">
    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">
      <strong>Görevler (Kalıcı & Çoklu Hesap)</strong>
      <span class="muted">Her hesap kendi görevini bağımsız çalıştırır</span>
    </div>

    <div class="task">
      <div class="muted" style="margin-bottom:6px">Yeni görev oluştur</div>
      <div class="row">
        <input id="tName" placeholder="Görev adı (örn. Sabah spam)" />
        <select id="tAcc"></select>
        <select id="tGrp"></select>
      </div>
      <div class="row">
        <input id="tDelay" type="number" min="800" step="100" value="3500" placeholder="Gecikme (ms)" />
      </div>
      <textarea id="tMsg" placeholder="Her satıra bir mesaj..."></textarea>
      <div class="row">
        <button class="pair" onclick="createTask()">Görev Ekle</button>
      </div>
    </div>

    <div id="taskList"></div>
  </div>
</div>

<script>
const esc = s => String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');

async function api(url, method='GET', body=null){
  const r = await fetch(url, {method, headers:{'Content-Type':'application/json'}, body: body ? JSON.stringify(body) : null});
  return r.json();
}

async function addAccount(){
  await api('/api/accounts','POST',{name: document.getElementById('accName').value.trim()});
  document.getElementById('accName').value = '';
  poll(true);
}
async function deleteAccount(){
  const id = document.getElementById('accSelect').value;
  if(!id) return;
  if(!confirm('Hesap ve oturumu silinsin mi?')) return;
  await api('/api/accounts/'+id,'DELETE');
  poll(true);
}
async function pairPhone(){
  const id = document.getElementById('accSelect').value;
  const phone = document.getElementById('pairPhone').value.trim();
  const d = await api('/api/accounts/'+id+'/pair','POST',{phone});
  if(!d.ok) alert(d.error);
  poll(true);
}
async function refreshGroups(){
  const id = document.getElementById('accSelect').value;
  if(!id) return;
  await api('/api/accounts/'+id+'/groups','POST');
  poll(true);
}
function onAccountChange(){ poll(true); }

function fillGroupSelect(sel, groups, current){
  sel.innerHTML = '<option value="">Grup seç...</option>' + (groups||[]).map(g =>
    '<option value="'+esc(g.jid)+'" '+(g.jid===current?'selected':'')+'>'+esc(g.subject)+' ('+g.size+')</option>'
  ).join('');
}

async function createTask(){
  const name = document.getElementById('tName').value.trim();
  const accountId = document.getElementById('tAcc').value;
  const groupJid = document.getElementById('tGrp').value;
  const delayMs = Number(document.getElementById('tDelay').value || 3500);
  const messagesText = document.getElementById('tMsg').value;
  const d = await api('/api/tasks','POST',{ name, accountId, groupJid, delayMs, messagesText });
  if(!d.ok) return alert(d.error);
  document.getElementById('tName').value = '';
  document.getElementById('tMsg').value = '';
  poll(true);
}

async function toggleTask(id, enabled){
  const d = await api('/api/tasks/'+id+(enabled?'/start':'/stop'),'POST');
  if(!d.ok) alert(d.error);
  poll(true);
}
async function deleteTask(id){
  if(!confirm('Görev silinsin mi?')) return;
  await api('/api/tasks/'+id,'DELETE');
  poll(true);
}

async function poll(force=false){
  try{
    const data = await api('/api/state');
    const st = data.state || {};
    const accs = data.accounts || [];

    const accSel = document.getElementById('accSelect');
    const curAccId = st.selectedAccountId || accs[0]?.id || '';
    accSel.innerHTML = accs.map(a => '<option value="'+a.id+'" '+(a.id===curAccId?'selected':'')+'>'+esc(a.name)+' ('+esc(a.status)+')</option>').join('');

    const activeAcc = accs.find(a => a.id === curAccId);

    document.getElementById('pairCode').textContent = activeAcc?.pairingCode ? ('Kod: ' + activeAcc.pairingCode) : '';
    const qr = document.getElementById('qrImg');
    if(activeAcc?.qr){ qr.src = activeAcc.qr; qr.style.display = 'block'; } else { qr.style.display = 'none'; }

    const tAcc = document.getElementById('tAcc');
    const prevTAcc = tAcc.value;
    tAcc.innerHTML = accs.map(a => '<option value="'+a.id+'">'+esc(a.name)+' ('+esc(a.status)+')</option>').join('');
    if(prevTAcc && accs.some(a=>a.id===prevTAcc)) tAcc.value = prevTAcc;
    const selectedTAcc = tAcc.value;
    const tAccData = accs.find(a => a.id === selectedTAcc);
    const tGrp = document.getElementById('tGrp');
    const prevTGrp = tGrp.value;
    fillGroupSelect(tGrp, tAccData?.groups || [], prevTGrp);

    const tasks = st.tasks || [];
    const listEl = document.getElementById('taskList');
    listEl.innerHTML = tasks.map(t => {
      const acc = accs.find(a=>a.id===t.accountId);
      const grp = (acc?.groups||[]).find(g=>g.jid===t.groupJid);
      const title = esc(t.name);
      const info = esc(acc?.name || t.accountId) + ' → ' + esc(grp?.subject || t.groupJid) + ' · ' + t.delayMs + 'ms';
      return '<div class="task '+(t.enabled?'on':'')+'">'
        + '<div style="display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap;align-items:center">'
        +   '<div><strong>'+title+'</strong> <span class="pill '+(t.enabled?'connected':'')+'">'+(t.enabled?'ÇALIŞIYOR':'Kapalı')+'</span>'
        +   '<div class="muted">'+info+'</div></div>'
        +   '<div class="row" style="margin-top:0">'
        +     (t.enabled
                ? '<button class="stop" onclick="toggleTask(\\''+t.id+'\\',false)">Durdur</button>'
                : '<button class="ok" onclick="toggleTask(\\''+t.id+'\\',true)">Başlat</button>')
        +     '<button onclick="deleteTask(\\''+t.id+'\\')">Sil</button>'
        +   '</div>'
        + '</div>'
        + '<div class="muted" style="margin-top:6px;white-space:pre-wrap">'+esc((t.messagesText||'').split('\\n').slice(0,3).join(' | '))+'</div>'
        + '</div>';
    }).join('') || '<div class="muted" style="margin-top:8px">Henüz görev yok.</div>';

    document.getElementById('rows').innerHTML = (st.rows||[]).slice(0,25).map(r =>
      '<tr><td>'+esc(r.time)+'</td><td>'+esc(r.groupJid)+'</td><td>'+esc(r.status)+'</td><td>'+esc(r.text)+'</td></tr>'
    ).join('');
    document.getElementById('logs').innerHTML = (st.logs||[]).slice(0,40).map(l =>
      '<tr><td>'+esc(l)+'</td></tr>'
    ).join('');
  }catch(e){}
}

setInterval(()=>poll(false), 2500);
poll(true);
</script>
</body>
</html>`;

// Başlangıçta kayıtlı hesapları otomatik bağla, açık görevleri sürdür
(async () => {
  for (const acc of accountsMeta) {
    connectAccount(acc.id).catch((e) => pushLog(`[${acc.name}] İlk bağlantı hatası: ${e.message}`));
  }
  const enabledTasks = panelState.tasks.filter(t => t.enabled);
  if (enabledTasks.length) {
    pushLog(`${enabledTasks.length} açık görev sürdürülüyor...`);
    setTimeout(() => {
      for (const t of enabledTasks) tickTask(t.id);
    }, 2500);
  }
})();

app.listen(PORT, () => pushLog(`Panel http://0.0.0.0:${PORT} üzerinde hazır.`));