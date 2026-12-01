'use strict';
/* 管理機能スモーク: ADMIN_KEY認証 / 状態取得 / 履歴記録 / 強制キック を確認する
 * サーバーを子プロセスで起動する (ADMIN_KEY=admin-test, 常時営業, テスト用DATA_DIR)。
 * 遷移先はローカルに立てたテスト用ページ (このVMでは Chromium から外部サイトへ
 * 直接出られないため。Render 上では通常のサイトで同じ流れになる)。
 * 注意: IPごとの枠制限 (同時アクティブ1/IP) があるため、このテストは1セッションだけ使う。
 */
const { spawn } = require('child_process');
const fs = require('fs');
const http = require('http');
const os = require('os');
const path = require('path');
const WebSocket = require('ws');

const PORT = 3212;
const TARGET_PORT = 3299;
const BASE = `http://127.0.0.1:${PORT}`;
const KEY = 'admin-test';
const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'rb-data-'));

function waitMsg(ws, pred, timeout = 45_000) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('timeout waiting message')), timeout);
    const on = (data, isBinary) => {
      if (isBinary) return;
      let m; try { m = JSON.parse(data.toString()); } catch { return; }
      if (pred(m)) { clearTimeout(t); ws.off('message', on); resolve(m); }
    };
    ws.on('message', on);
  });
}

async function main() {
  const target = http.createServer((req, res) => {
    res.setHeader('content-type', 'text/html; charset=utf-8');
    res.end(`<title>テストページ${req.url}</title><h1>target ${req.url}</h1>`);
  });
  await new Promise((r) => target.listen(TARGET_PORT, '127.0.0.1', r));

  const child = spawn('node', ['server.js'], {
    cwd: path.join(__dirname, '..'),
    env: { ...process.env, PORT: String(PORT), ADMIN_KEY: KEY, OPEN_HOUR: '0', CLOSE_HOUR: '0', DATA_DIR: dataDir },
    stdio: 'inherit',
  });
  try {
    for (let i = 0; i < 40; i++) {
      await new Promise((r) => setTimeout(r, 500));
      try { await fetch(BASE + '/api/status'); break; } catch { /* 起動待ち */ }
    }
    const noKey = await fetch(BASE + '/api/admin/state');
    console.log('admin without key ->', noKey.status);
    if (noKey.status !== 401) throw new Error('expected 401');

    const token = 'admintest-' + Date.now();
    const ws = new WebSocket(BASE.replace('http', 'ws') + `/ws?token=${token}&label=SmokeTest`);
    await waitMsg(ws, (m) => m.type === 'admitted');
    console.log('client admitted');

    ws.send(JSON.stringify({ type: 'navigate', url: `http://127.0.0.1:${TARGET_PORT}/a` }));
    const hist = await waitMsg(ws, (m) => m.type === 'history' && m.entries.some((e) => e.url.endsWith('/a')));
    console.log('history after /a:', hist.entries.map((e) => `${e.url} [${e.title}]`).join(', '));
    ws.send(JSON.stringify({ type: 'navigate', url: `http://127.0.0.1:${TARGET_PORT}/b` }));
    const hist2 = await waitMsg(ws, (m) => m.type === 'history' && m.entries.some((e) => e.url.endsWith('/b')));
    console.log('history after /b:', hist2.entries.map((e) => e.url).join(', '));
    if (hist2.entries.length < 2) throw new Error('expected >=2 history entries');

    // フレーム (サムネイル元) が届いていること
    const st = await (await fetch(BASE + '/api/admin/state', { headers: { 'x-admin-key': KEY } })).json();
    console.log('admin active:', st.active.length, 'thumb:', Boolean(st.active[0] && st.active[0].thumb),
      'label:', st.active[0] && st.active[0].label, 'url:', st.active[0] && st.active[0].url,
      'title:', st.active[0] && st.active[0].title);
    if (st.active.length !== 1) throw new Error('expected 1 active session');

    const kickedP = waitMsg(ws, (m) => m.type === 'kicked', 15_000);
    const kr = await (await fetch(BASE + '/api/admin/kick', {
      method: 'POST', headers: { 'x-admin-key': KEY, 'content-type': 'application/json' },
      body: JSON.stringify({ token }),
    })).json();
    console.log('kick result:', JSON.stringify(kr));
    const kicked = await kickedP;
    console.log('client got kicked:', kicked.message);
    await new Promise((r) => setTimeout(r, 500));
    const st2 = await (await fetch(BASE + '/api/admin/state', { headers: { 'x-admin-key': KEY } })).json();
    console.log('admin active after kick:', st2.active.length);
    if (st2.active.length !== 0) throw new Error('session not removed after kick');

    const dbFile = path.join(dataDir, 'db.json');
    for (let i = 0; i < 10 && !fs.existsSync(dbFile); i++) await new Promise((r) => setTimeout(r, 300));
    const db = JSON.parse(fs.readFileSync(dbFile, 'utf8'));
    console.log('persisted history for token:', (db.history[token] || []).length, 'entries; savedState:', Boolean(db.saved[token]));
    if ((db.history[token] || []).length < 2) throw new Error('history not persisted');
    ws.close();
    console.log('ADMIN SMOKE OK');
  } finally {
    child.kill();
    target.close();
    fs.rmSync(dataDir, { recursive: true, force: true });
  }
}
main().catch((e) => { console.error('ADMIN SMOKE FAIL:', e.message); process.exit(1); });
