'use strict';
/*
 * remote-browser: 共有 Chromium 1プロセス + 端末ごとの独立 BrowserContext
 * - 同時アクティブは MAX_CONTEXTS (既定3)。超過分は FIFO キュー (上限 QUEUE_MAX 既定20)。
 * - 切断後 GRACE_MS (既定60秒) は同じ token で再接続すれば同じコンテキストに復帰。
 * - 無操作 IDLE_MS (既定10分) で storageState + 開いているURLを保存して枠を解放。
 * - 営業時間ゲート: JST で OPEN_HOUR (既定7) 〜 CLOSE_HOUR (既定23)。
 * - 描画: CDP Page.startScreencast (JPEG) を WebSocket バイナリで配信 (実効 ~6.6fps 上限)。
 * - 履歴: token ごとにサーバー側で保持 (最新100件)。data/db.json に永続化 (メモリ+ファイル)。
 * - 管理: /admin + /api/admin/* (ADMIN_KEY 必須)。サムネイル・キック機能付き。管理は枠を消費しない。
 * - 乱用対策: IPごと接続/枠制限、HTTPレート制限、WSメッセージレート制限、総接続数上限、
 *   キュー生存確認 (30秒ping / 90秒無応答で除去)、WSペイロード上限、プロキシSSRF遮断+サイズ上限。
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const dns = require('dns').promises;
const net = require('net');
const express = require('express');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 3000);
const OPEN_HOUR = Number(process.env.OPEN_HOUR ?? 7);
const CLOSE_HOUR = Number(process.env.CLOSE_HOUR ?? 23);
const MAX_CONTEXTS = Number(process.env.MAX_CONTEXTS || 3);
const GRACE_MS = Number(process.env.GRACE_MS || 60_000);
const IDLE_MS = Number(process.env.IDLE_MS || 10 * 60_000);
const SESSION_MINUTES = Number(process.env.SESSION_MINUTES || 10); // 1人あたりの固定利用時間 (分)。0で無制限、管理者は対象外
const SESSION_MS = SESSION_MINUTES * 60_000;
const ACCESS_CODE = process.env.ACCESS_CODE || ''; // 任意: 公開URLの主な乱用ゲート
const ADMIN_KEY = process.env.ADMIN_KEY || '';     // 未設定なら管理機能は無効
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_DIR, 'db.json');
const VIEWPORT = { width: 1280, height: 800 };
const JPEG_QUALITY = 45;
// フレーム配信は実効 ~6.6fps 上限。描画サイズも落として、無料枠 (0.1CPU) の
// JPEG エンコード負荷と転送量を抑える (レイアウト解像度 1280x800 は不変)。
const FRAME_MAX_W = 1024;
const FRAME_MAX_H = 640;
const FRAME_MIN_INTERVAL_MS = 150;
// 乱用対策パラメータ
const QUEUE_MAX = Number(process.env.QUEUE_MAX || 20);
const WS_TOTAL_MAX = Number(process.env.WS_TOTAL_MAX || 24);
const WS_PER_IP_MAX = Number(process.env.WS_PER_IP_MAX || 3);
const ACTIVE_PER_IP_MAX = Number(process.env.ACTIVE_PER_IP_MAX || 1);
const QUEUE_PER_IP_MAX = Number(process.env.QUEUE_PER_IP_MAX || 1);
const HTTP_RATE_MAX = Number(process.env.HTTP_RATE_MAX || 300);       // / 5分 / IP
const PROXY_RATE_MAX = Number(process.env.PROXY_RATE_MAX || 60);      // / 5分 / IP
const WS_MSG_RATE_MAX = 100;        // msg/sec (超過が3秒続いたら切断)
const WS_MAX_PAYLOAD = 64 * 1024;   // クライアント→サーバーの1メッセージ上限
const PROXY_MAX_BYTES = Number(process.env.PROXY_MAX_BYTES || 3 * 1024 * 1024);
const HISTORY_MAX = 100;

// ---------- 営業時間 (Asia/Tokyo) ----------
function jstNow() { return new Date(new Date().toLocaleString('en-US', { timeZone: 'Asia/Tokyo' })); }
function jstHour() {
  return Number(new Intl.DateTimeFormat('en-US', { timeZone: 'Asia/Tokyo', hour: 'numeric', hourCycle: 'h23' }).format(new Date()));
}
function isOpen(nowHour = jstHour()) {
  if (OPEN_HOUR === CLOSE_HOUR) return true;
  if (OPEN_HOUR < CLOSE_HOUR) return nowHour >= OPEN_HOUR && nowHour < CLOSE_HOUR;
  return nowHour >= OPEN_HOUR || nowHour < CLOSE_HOUR;
}

// ---------- 永続ストア (履歴 + 保存済み storageState) ----------
let db = { history: {}, saved: {} }; // token -> [{url,title,ts}] / {storageState, urls, savedAt, reason}
try {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  if (fs.existsSync(DB_FILE)) db = { history: {}, saved: {}, ...JSON.parse(fs.readFileSync(DB_FILE, 'utf8')) };
} catch (e) { console.warn('db load failed:', e.message); }
let dbSaveTimer = null;
function persistDb() {
  clearTimeout(dbSaveTimer);
  dbSaveTimer = setTimeout(() => {
    fs.writeFile(DB_FILE, JSON.stringify(db), (e) => { if (e) console.warn('db save failed:', e.message); });
  }, 500);
}
const savedStates = { // 旧インターフェース互換: db.saved への参照ラッパ
  get: (t) => db.saved[t], set: (t, v) => { db.saved[t] = v; persistDb(); },
};

// ---------- 状態 ----------
let browserPromise = null;
const sessions = new Map();   // token -> session (context を持つものだけ)
const queue = [];              // FIFO: { token, ws, ip, label, joinedAt, lastSeen }
const wsByIp = new Map();      // ip -> 同時WS接続数
let wsTotal = 0;

function clientIp(req) {
  const xff = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim();
  const raw = xff || req.socket.remoteAddress || '';
  return raw.replace(/^::ffff:/, '');
}
function shortId(token) { return token.slice(0, 6); }
function activeCount() { let n = 0; for (const s of sessions.values()) if (s.context) n++; return n; }
function activeFromIp(ip, exceptToken) {
  for (const s of sessions.values()) if (s.context && s.ip === ip && s.token !== exceptToken) return s;
  return null;
}
function queuedFromIp(ip, exceptToken) { return queue.find((q) => q.ip === ip && q.token !== exceptToken) || null; }

async function getBrowser() {
  if (!browserPromise) {
    const { chromium } = require('playwright');
    const launchOpts = {
      headless: true,
      args: ['--no-sandbox', '--disable-dev-shm-usage', '--disable-gpu', '--disable-extensions',
        '--disable-background-networking', '--disable-sync', '--mute-audio', '--no-first-run', '--hide-scrollbars'],
    };
    // 任意: 出口がプロキシ必須の環境用 (Render では不要)。例 CHROMIUM_PROXY=http://host:3128
    if (process.env.CHROMIUM_PROXY) {
      try {
        const p = new URL(process.env.CHROMIUM_PROXY);
        launchOpts.proxy = { server: `${p.protocol}//${p.host}` };
        if (p.username) { launchOpts.proxy.username = decodeURIComponent(p.username); launchOpts.proxy.password = decodeURIComponent(p.password || ''); }
      } catch { /* 不正な値は無視 */ }
    }
    browserPromise = chromium.launch(launchOpts).catch((e) => { browserPromise = null; throw e; });
  }
  return browserPromise;
}

// ---------- 履歴 ----------
function recordHistory(session, url, title) {
  if (!/^https?:\/\//i.test(url || '')) return;
  const list = db.history[session.token] || (db.history[session.token] = []);
  const last = list[list.length - 1];
  if (last && last.url === url) { if (title) { last.title = title; persistDb(); sendHistory(session); } return; }
  list.push({ url, title: title || '', ts: Date.now() });
  while (list.length > HISTORY_MAX) list.shift();
  persistDb();
  sendHistory(session);
}
function sendHistory(session) {
  send(session.ws, { type: 'history', entries: db.history[session.token] || [] });
}

// ---------- セッション ----------
function send(ws, obj) { if (ws && ws.readyState === 1) { try { ws.send(JSON.stringify(obj)); } catch { /* ignore */ } } }
function broadcastQueuePositions() {
  queue.forEach((q, i) => send(q.ws, { type: 'queued', position: i + 1, ahead: i, active: activeCount(), max: MAX_CONTEXTS }));
}
function touch(session) { session.lastActivity = Date.now(); }

async function admit(token, ws, meta = {}) {
  const browser = await getBrowser();
  const saved = savedStates.get(token);
  const opts = { viewport: VIEWPORT, locale: 'ja-JP', timezoneId: 'Asia/Tokyo' };
  if (saved && saved.storageState) opts.storageState = saved.storageState;
  const context = await browser.newContext(opts);
  const page = await context.newPage();
  const session = {
    token, context, page, ws, cdp: null, ip: meta.ip || '', label: meta.label || '',
    admin: Boolean(meta.admin),
    connectedAt: Date.now(), lastActivity: Date.now(), graceTimer: null,
    lastFrameSent: 0, lastThumbAt: 0, lastThumb: null, msgWindow: [], ackTimer: null,
    expiresAt: 0, expireTimer: null, warnTimer: null,
  };
  sessions.set(token, session);
  if (!session.admin && SESSION_MS > 0) {
    session.expiresAt = Date.now() + SESSION_MS;
    if (SESSION_MS > 60_000) {
      session.warnTimer = setTimeout(() => {
        send(session.ws, { type: 'warn', secondsLeft: 60, message: `あと1分で利用時間 (${SESSION_MINUTES}分) が終わります` });
      }, SESSION_MS - 60_000);
    }
    session.expireTimer = setTimeout(() => { expireSession(session); }, SESSION_MS);
  }

  page.on('framenavigated', (frame) => {
    if (frame !== page.mainFrame()) return;
    send(session.ws, { type: 'url', url: page.url(), title: '' });
    recordHistory(session, page.url(), '');
  });
  page.on('load', async () => {
    try {
      const title = await page.title();
      send(session.ws, { type: 'url', url: page.url(), title });
      recordHistory(session, page.url(), title);
    } catch { /* ignore */ }
  });

  const startUrl = (saved && saved.urls && saved.urls[0]) || 'https://example.com/';
  await page.goto(startUrl, { waitUntil: 'domcontentloaded', timeout: 30_000 }).catch(() => {});
  await startScreencast(session);
  send(ws, { type: 'admitted', resumed: Boolean(saved), url: page.url(), expiresAt: session.expiresAt || null, sessionMinutes: SESSION_MINUTES });
  sendHistory(session);
  return session;
}

async function startScreencast(session) {
  if (session.cdp) { try { await session.cdp.detach(); } catch { /* ignore */ } session.cdp = null; }
  const cdp = await session.context.newCDPSession(session.page);
  session.cdp = cdp;
  await cdp.send('Page.enable');
  cdp.on('Page.screencastFrame', ({ data, sessionId }) => {
    const now = Date.now();
    if (now - session.lastThumbAt >= 1000) { session.lastThumbAt = now; session.lastThumb = data; } // 管理用 ~1fps
    // ack を返すまで Chromium は次のフレームを作らない。間引きしたフレームを即 ack すると
    // 「捨てるフレームのエンコード」で無料枠の CPU を食い潰すので、配信間隔が空くまで ack を遅らせる。
    const wait = session.lastFrameSent + FRAME_MIN_INTERVAL_MS - now;
    const deliver = () => {
      session.ackTimer = null;
      session.lastFrameSent = Date.now();
      if (session.ws && session.ws.readyState === 1) {
        try { session.ws.send(Buffer.from(data, 'base64'), { binary: true }); } catch { /* ignore */ }
      }
      cdp.send('Page.screencastFrameAck', { sessionId }).catch(() => {});
    };
    if (wait <= 0) deliver();
    else {
      if (session.ackTimer) clearTimeout(session.ackTimer);
      session.ackTimer = setTimeout(deliver, wait);
    }
  });
  await cdp.send('Page.startScreencast', {
    format: 'jpeg', quality: JPEG_QUALITY, maxWidth: FRAME_MAX_W, maxHeight: FRAME_MAX_H, everyNthFrame: 1,
  });
}

// 固定利用時間の終了: 状態を保存して本人に通知し、枠を次に回す
async function expireSession(session) {
  if (!session.context || sessions.get(session.token) !== session) return;
  send(session.ws, {
    type: 'expired',
    message: `利用時間 (${SESSION_MINUTES}分) が終わりました。状態は保存されています。再接続すると順番待ちから再開できます。`,
  });
  await saveAndClose(session, 'timeup');
  await promoteQueue();
}

async function saveAndClose(session, reason) {
  try {
    const storageState = await session.context.storageState().catch(() => null);
    const urls = session.context.pages().map((p) => p.url()).filter((u) => u && u !== 'about:blank');
    savedStates.set(session.token, { storageState, urls, savedAt: Date.now(), reason });
  } catch { /* ignore */ }
  if (session.graceTimer) { clearTimeout(session.graceTimer); session.graceTimer = null; }
  if (session.ackTimer) { clearTimeout(session.ackTimer); session.ackTimer = null; }
  if (session.expireTimer) { clearTimeout(session.expireTimer); session.expireTimer = null; }
  if (session.warnTimer) { clearTimeout(session.warnTimer); session.warnTimer = null; }
  try { await session.context.close(); } catch { /* ignore */ }
  session.context = null; session.page = null; session.cdp = null;
  sessions.delete(session.token);
}

async function promoteQueue() {
  while (queue.length && activeCount() < MAX_CONTEXTS) {
    if (!isOpen() && !queue[0].isAdmin) break; // 時間外は管理者のみ入場可
    const next = queue.shift();
    if (!next.ws || next.ws.readyState !== 1) continue;
    if (Date.now() - next.lastSeen > 90_000) continue; // 死んだ行列は捨てる
    try {
      const session = await admit(next.token, next.ws, { ip: next.ip, label: next.label, admin: next.isAdmin });
      bindInput(next.ws, session);
    } catch (e) {
      send(next.ws, { type: 'error', message: 'ブラウザ起動に失敗しました: ' + e.message });
    }
  }
  broadcastQueuePositions();
}

// 管理者キック: 状態を保存し、本人に通知し、次を即入場させる
async function kickSession(token) {
  const session = sessions.get(token);
  if (!session || !session.context) return false;
  const ws = session.ws;
  send(ws, { type: 'kicked', message: '管理者に切断されました。これまでの状態は保存されています。' });
  await saveAndClose(session, 'kicked');
  setTimeout(() => { try { ws && ws.close(); } catch { /* ignore */ } }, 150);
  await promoteQueue();
  return true;
}
function kickQueue(token) {
  const i = queue.findIndex((q) => q.token === token);
  if (i < 0) return false;
  const [entry] = queue.splice(i, 1);
  send(entry.ws, { type: 'kicked', message: '管理者に切断されました。' });
  setTimeout(() => { try { entry.ws.close(); } catch { /* ignore */ } }, 150);
  broadcastQueuePositions();
  return true;
}

// 無操作チェック (30秒ごと)
setInterval(async () => {
  const now = Date.now();
  for (const session of [...sessions.values()]) {
    if (!session.context || session.graceTimer) continue;
    if (now - session.lastActivity > IDLE_MS) {
      const ws = session.ws;
      await saveAndClose(session, 'idle');
      send(ws, { type: 'idle_timeout', message: '10分間操作がなかったため枠を解放しました。再接続すると続きから再開できます。' });
      try { ws && ws.close(); } catch { /* ignore */ }
      await promoteQueue();
    }
  }
}, 30_000);

// キュー生存確認: 30秒ごとに ping を送り、90秒無応答の行列を除去
setInterval(() => {
  const now = Date.now();
  for (const q of [...queue]) {
    if (now - q.lastSeen > 90_000) {
      queue.splice(queue.indexOf(q), 1);
      send(q.ws, { type: 'error', message: '応答がなかったため順番待ちを取り消しました' });
      try { q.ws.close(); } catch { /* ignore */ }
    } else {
      send(q.ws, { type: 'queue_ping', ts: now });
    }
  }
  broadcastQueuePositions();
}, 30_000);

// ---------- HTTP レート制限 ----------
function rateLimiter(max, windowMs = 5 * 60_000) {
  const buckets = new Map();
  setInterval(() => { const t = Date.now(); for (const [k, v] of buckets) if (t > v.resetAt) buckets.delete(k); }, 60_000).unref();
  return (req, res, next) => {
    const ip = clientIp(req);
    const now = Date.now();
    let b = buckets.get(ip);
    if (!b || now > b.resetAt) { b = { count: 0, resetAt: now + windowMs }; buckets.set(ip, b); }
    if (++b.count > max) return res.status(429).json({ error: 'リクエストが多すぎます。しばらく待ってください。' });
    next();
  };
}

const app = express();
app.use(rateLimiter(HTTP_RATE_MAX));
app.use(express.json({ limit: '16kb' }));
app.use(express.static(path.join(__dirname, 'public')));
app.get('/admin', (req, res) => res.sendFile(path.join(__dirname, 'public', 'admin.html')));

app.get('/api/status', (req, res) => {
  res.json({
    ok: true, open: isOpen(), openHour: OPEN_HOUR, closeHour: CLOSE_HOUR,
    jst: jstNow().toISOString(), jstHour: jstHour(),
    active: activeCount(), max: MAX_CONTEXTS, queued: queue.length,
    authRequired: Boolean(ACCESS_CODE), adminEnabled: Boolean(ADMIN_KEY),
    sessionMinutes: SESSION_MINUTES,
  });
});

// ---------- 管理API (ADMIN_KEY 必須) ----------
function requireAdmin(req, res, next) {
  if (!ADMIN_KEY) return res.status(503).json({ error: '管理機能は無効です (ADMIN_KEY 未設定)' });
  if (req.headers['x-admin-key'] !== ADMIN_KEY) return res.status(401).json({ error: '管理キーが違います' });
  next();
}
app.get('/api/admin/state', requireAdmin, (req, res) => {
  const now = Date.now();
  res.json({
    open: isOpen(), jstHour: jstHour(), openHour: OPEN_HOUR, closeHour: CLOSE_HOUR,
    max: MAX_CONTEXTS, wsTotal,
    active: [...sessions.values()].filter((s) => s.context).map((s) => ({
      token: s.token, shortId: shortId(s.token), label: s.label, ip: s.ip, admin: Boolean(s.admin),
      url: s.page ? s.page.url() : '', // title は履歴の最新から補完
      title: (db.history[s.token] || []).slice(-1)[0]?.title || '',
      connectedAt: s.connectedAt, lastActivity: s.lastActivity,
      idleSec: Math.round((now - s.lastActivity) / 1000),
      thumb: s.lastThumb ? 'data:image/jpeg;base64,' + s.lastThumb : null,
      historyCount: (db.history[s.token] || []).length,
    })),
    queue: queue.map((q, i) => ({
      token: q.token, shortId: shortId(q.token), label: q.label, ip: q.ip,
      position: i + 1, joinedAt: q.joinedAt, lastSeen: q.lastSeen,
    })),
  });
});
app.post('/api/admin/kick', requireAdmin, async (req, res) => {
  const token = String((req.body || {}).token || '');
  if (!token) return res.status(400).json({ error: 'token が必要です' });
  const done = (await kickSession(token)) || kickQueue(token);
  res.json({ ok: done });
});

// ---------- 軽量プロキシ (簡易版・同時数制限なし / SSRF遮断 / サイズ上限) ----------
function isPrivateIp(ip) {
  if (net.isIPv4(ip)) {
    const [a, b] = ip.split('.').map(Number);
    return a === 0 || a === 10 || a === 127 || (a === 169 && b === 254) ||
      (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168) || a >= 224;
  }
  if (net.isIPv6(ip)) {
    const v = ip.toLowerCase();
    return v === '::1' || v === '::' || v.startsWith('fc') || v.startsWith('fd') || v.startsWith('fe8') ||
      v.startsWith('fe9') || v.startsWith('fea') || v.startsWith('feb') || v.startsWith('::ffff:127.') ||
      v.startsWith('::ffff:10.') || v.startsWith('::ffff:192.168.');
  }
  return false;
}
async function assertPublicUrl(url) {
  const host = url.hostname.toLowerCase();
  if (host === 'localhost' || host.endsWith('.local') || host.endsWith('.internal')) throw new Error('そのホストには接続できません');
  if (net.isIP(host)) { if (isPrivateIp(host)) throw new Error('プライベートIPには接続できません'); return; }
  const records = await dns.lookup(host, { all: true }).catch(() => []);
  if (!records.length) throw new Error('ホストが解決できません');
  for (const r of records) if (isPrivateIp(r.address)) throw new Error('プライベートIPには接続できません');
}

app.get('/proxy', rateLimiter(PROXY_RATE_MAX), async (req, res) => {
  const adminBypass = Boolean(ADMIN_KEY) && (req.query.ak === ADMIN_KEY || req.headers['x-admin-key'] === ADMIN_KEY);
  if (!isOpen() && !adminBypass) return res.status(403).send(`現在は営業時間外です (${OPEN_HOUR}:00-${CLOSE_HOUR}:00 JST)`);
  let target = String(req.query.url || '');
  if (!target) return res.status(400).send('url パラメータが必要です');
  if (!/^https?:\/\//i.test(target)) target = 'https://' + target;
  let url;
  try { url = new URL(target); } catch { return res.status(400).send('URLが不正です'); }
  if (!/^https?:$/.test(url.protocol)) return res.status(400).send('http/https のみ対応です');
  try {
    // リダイレクトは手動でたどり、毎回 SSRF チェックする
    let current = url, upstream = null;
    for (let hop = 0; hop <= 5; hop++) {
      await assertPublicUrl(current);
      upstream = await fetch(current, {
        redirect: 'manual',
        headers: {
          'user-agent': 'Mozilla/5.0 (iPad; CPU OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15',
          'accept-language': 'ja,en;q=0.8',
        },
      });
      if ([301, 302, 303, 307, 308].includes(upstream.status) && upstream.headers.get('location')) {
        if (hop === 5) throw new Error('リダイレクトが多すぎます');
        current = new URL(upstream.headers.get('location'), current);
        continue;
      }
      break;
    }
    const declared = Number(upstream.headers.get('content-length') || 0);
    if (declared > PROXY_MAX_BYTES) return res.status(413).send('ページが大きすぎます');
    const buf = Buffer.from(await upstream.arrayBuffer());
    if (buf.length > PROXY_MAX_BYTES) return res.status(413).send('ページが大きすぎます');
    const type = upstream.headers.get('content-type') || 'application/octet-stream';
    res.status(upstream.status);
    if (!/text\/html/i.test(type)) { res.set('content-type', type); return res.send(buf); }
    let html = buf.toString('utf8');
    const finalUrl = current;
    const toProxy = (raw) => { try { return '/proxy?url=' + encodeURIComponent(new URL(raw, finalUrl).href); } catch { return raw; } };
    const toDirect = (raw) => { try { return new URL(raw, finalUrl).href; } catch { return raw; } };
    html = html.replace(/\bhref\s*=\s*(["'])(?!https?:|data:|mailto:|javascript:|#)(.*?)\1/gi,
      (m, q, v) => `href=${q}${toProxy(v)}${q}`);
    html = html.replace(/\bsrc\s*=\s*(["'])(?!https?:|data:)(.*?)\1/gi,
      (m, q, v) => `src=${q}${toDirect(v)}${q}`);
    html = html.replace(/<head([^>]*)>/i, '<head$1><meta name="referrer" content="no-referrer">');
    res.set('content-type', 'text/html; charset=utf-8');
    return res.send(html);
  } catch (e) {
    return res.status(502).send('取得に失敗しました: ' + e.message);
  }
});

const server = http.createServer(app);

// ---------- WebSocket ----------
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: WS_MAX_PAYLOAD });

// メッセージレート制限: 100msg/sec 超過が3秒続いたら切断
function rateGuard(ws) {
  const state = { sec: Math.floor(Date.now() / 1000), count: 0, strikes: 0 };
  return () => {
    const s = Math.floor(Date.now() / 1000);
    if (s !== state.sec) { state.sec = s; state.count = 0; }
    if (++state.count > WS_MSG_RATE_MAX) {
      if (++state.strikes >= 3) { try { ws.close(1008, 'message flood'); } catch { /* ignore */ } return false; }
    } else if (state.count <= WS_MSG_RATE_MAX) state.strikes = 0;
    return true;
  };
}

wss.on('connection', async (ws, req) => {
  const ip = clientIp(req);
  // 総接続数 / IPごと接続数の上限
  if (wsTotal >= WS_TOTAL_MAX || (wsByIp.get(ip) || 0) >= WS_PER_IP_MAX) {
    send(ws, { type: 'error', message: '混雑しています。しばらくしてからお試しください。' });
    return ws.close();
  }
  wsTotal++; wsByIp.set(ip, (wsByIp.get(ip) || 0) + 1);
  ws.on('close', () => { wsTotal--; wsByIp.set(ip, Math.max(0, (wsByIp.get(ip) || 1) - 1)); });

  const q = new URL(req.url, 'http://localhost').searchParams;
  const token = (q.get('token') || '').slice(0, 64);
  const label = (q.get('label') || '').slice(0, 80);
  if (!token) { send(ws, { type: 'error', message: 'token が必要です' }); return ws.close(); }
  if (ACCESS_CODE && q.get('code') !== ACCESS_CODE) {
    send(ws, { type: 'error', message: 'アクセスコードが違います' }); return ws.close();
  }
  // 管理者は時間外でも利用可 (管理画面・管理API は元々ゲート対象外)
  const isAdminUser = Boolean(ADMIN_KEY) && q.get('adminKey') === ADMIN_KEY;
  if (!isOpen() && !isAdminUser) {
    send(ws, { type: 'closed', openHour: OPEN_HOUR, closeHour: CLOSE_HOUR, jstHour: jstHour() });
    return ws.close();
  }

  // 既存セッションへの再接続 (グレース期間内) — 同一 token は IP 制限の対象外
  const existing = sessions.get(token);
  if (existing && existing.context) {
    if (existing.graceTimer) { clearTimeout(existing.graceTimer); existing.graceTimer = null; }
    existing.ws = ws; existing.ip = ip; if (label) existing.label = label;
    if (isAdminUser && !existing.admin) { // 管理者化したら時間制限を解除
      existing.admin = true;
      if (existing.expireTimer) { clearTimeout(existing.expireTimer); existing.expireTimer = null; }
      if (existing.warnTimer) { clearTimeout(existing.warnTimer); existing.warnTimer = null; }
      existing.expiresAt = 0;
    }
    touch(existing);
    bindInput(ws, existing);
    try { await startScreencast(existing); } catch { /* ignore */ }
    send(ws, { type: 'admitted', resumed: true, url: existing.page ? existing.page.url() : '', expiresAt: existing.expiresAt || null, sessionMinutes: SESSION_MINUTES });
    sendHistory(existing);
    return;
  }
  const queuedEntry = queue.find((e) => e.token === token);
  if (queuedEntry) { queuedEntry.ws = ws; queuedEntry.lastSeen = Date.now(); if (isAdminUser) queuedEntry.isAdmin = true; bindQueue(ws, queuedEntry); broadcastQueuePositions(); return; }

  // IPごとの枠制限: アクティブ1 + キュー1 (別 token の場合)
  if (activeCount() < MAX_CONTEXTS) {
    if (!isAdminUser && activeFromIp(ip, token)) {
      send(ws, { type: 'error', message: '同じIPアドレスからは同時に1台まで利用できます。' });
      return ws.close();
    }
    try {
      const session = await admit(token, ws, { ip, label, admin: isAdminUser });
      bindInput(ws, session);
    } catch (e) {
      send(ws, { type: 'error', message: 'ブラウザ起動に失敗しました: ' + e.message });
      ws.close();
    }
  } else {
    if (queue.length >= QUEUE_MAX) {
      send(ws, { type: 'error', message: '混雑しています。しばらくしてからお試しください。' });
      return ws.close();
    }
    if (!isAdminUser && (queuedFromIp(ip, token) || activeFromIp(ip, token))) {
      send(ws, { type: 'error', message: '同じIPアドレスからは同時に1台まで利用できます。' });
      return ws.close();
    }
    const entry = { token, ws, ip, label, isAdmin: isAdminUser, joinedAt: Date.now(), lastSeen: Date.now() };
    queue.push(entry);
    bindQueue(ws, entry);
    broadcastQueuePositions();
  }
});

function bindQueue(ws, entry) {
  const guard = rateGuard(ws);
  ws.on('message', (raw, isBinary) => {
    if (!guard()) return;
    entry.lastSeen = Date.now(); // ping応答など、あらゆるメッセージを生存とみなす
  });
  ws.on('close', () => {
    const i = queue.findIndex((e) => e.token === entry.token && e.ws === ws);
    if (i >= 0) { queue.splice(i, 1); broadcastQueuePositions(); }
  });
}

function bindInput(ws, session) {
  const guard = rateGuard(ws);
  ws.on('message', async (raw, isBinary) => {
    if (isBinary || !guard()) return;
    let msg; try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!session.context || !session.page) return;
    touch(session);
    const page = session.page;
    try {
      switch (msg.type) {
        case 'navigate': {
          let u = String(msg.url || '').trim();
          if (!u) break;
          if (!/^https?:\/\//i.test(u)) {
            u = /[.][a-z]{2,}/i.test(u) ? 'https://' + u
              : 'https://html.duckduckgo.com/html/?q=' + encodeURIComponent(u); // Google検索はデータセンターIPでreCAPTCHAに引っかかるため DuckDuckGo に変更
          }
          await page.goto(u, { waitUntil: 'domcontentloaded', timeout: 30_000 }).catch(() => {});
          const title = await page.title().catch(() => '');
          send(ws, { type: 'url', url: page.url(), title });
          recordHistory(session, page.url(), title);
          break;
        }
        case 'back': await page.goBack({ timeout: 10_000 }).catch(() => {}); break;
        case 'forward': await page.goForward({ timeout: 10_000 }).catch(() => {}); break;
        case 'reload': await page.reload({ timeout: 15_000 }).catch(() => {}); break;
        case 'mouse': {
          if (!session.cdp) break;
          const base = { type: msg.event, x: Math.round(msg.x) || 0, y: Math.round(msg.y) || 0, modifiers: msg.modifiers || 0 };
          if (msg.event === 'mouseWheel') {
            await session.cdp.send('Input.dispatchMouseEvent', { ...base, deltaX: msg.deltaX || 0, deltaY: msg.deltaY || 0 });
          } else {
            await session.cdp.send('Input.dispatchMouseEvent', { ...base, button: msg.button || 'left', clickCount: msg.clickCount || 1 });
          }
          break;
        }
        case 'key': {
          if (!session.cdp) break;
          await session.cdp.send('Input.dispatchKeyEvent', {
            type: msg.event === 'keyUp' ? 'keyUp' : (msg.text && msg.event === 'char' ? 'char' : 'keyDown'),
            key: String(msg.key || '').slice(0, 32), code: String(msg.code || '').slice(0, 32),
            text: String(msg.text || '').slice(0, 8), modifiers: msg.modifiers || 0, windowsVirtualKeyCode: msg.keyCode || 0,
          });
          break;
        }
        case 'text':
          if (session.cdp && msg.text) await session.cdp.send('Input.insertText', { text: String(msg.text).slice(0, 2000) });
          break;
        case 'ping': send(ws, { type: 'pong' }); break;
      }
    } catch { /* 入力エラーは無視して継続 */ }
  });

  ws.on('close', () => {
    if (session.ws !== ws) return;
    session.ws = null;
    session.graceTimer = setTimeout(async () => {
      session.graceTimer = null;
      if (sessions.get(session.token) === session && session.context) {
        await saveAndClose(session, 'disconnect');
        await promoteQueue();
      }
    }, GRACE_MS);
  });
}

server.listen(PORT, () => {
  console.log(`remote-browser listening on :${PORT} (open ${OPEN_HOUR}:00-${CLOSE_HOUR}:00 JST, max ${MAX_CONTEXTS}, admin ${ADMIN_KEY ? 'on' : 'off'})`);
});
