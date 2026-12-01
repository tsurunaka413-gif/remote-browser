'use strict';
/* スモークテスト: ページ配信 + /api/status + WebSocket接続を確認する
 * 使い方: 先に別ターミナルで `npm start` しておくか、このスクリプトが自動起動する。
 */
const { spawn } = require('child_process');
const WebSocket = require('ws');

const BASE = process.env.BASE || 'http://127.0.0.1:3210';
const PORT = new URL(BASE).port;

async function main() {
  let child = null;
  try { await fetch(BASE + '/api/status'); }
  catch {
    child = spawn('node', ['server.js'], {
      cwd: require('path').join(__dirname, '..'),
      env: { ...process.env, PORT },
      stdio: 'inherit',
    });
    for (let i = 0; i < 30; i++) {
      await new Promise((r) => setTimeout(r, 500));
      try { await fetch(BASE + '/api/status'); break; } catch { /* 起動待ち */ }
    }
  }

  const page = await fetch(BASE + '/');
  console.log('GET / ->', page.status, (page.headers.get('content-type') || ''));
  const html = await page.text();
  console.log('page contains title:', html.includes('リモートブラウザ'));

  const st = await (await fetch(BASE + '/api/status')).json();
  console.log('status:', JSON.stringify(st));

  const token = 'smoke-' + Date.now();
  const ws = new WebSocket(BASE.replace('http', 'ws') + '/ws?token=' + token);
  const first = await new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('WS first message timeout')), 60_000);
    ws.on('message', (data, isBinary) => {
      if (isBinary) { clearTimeout(t); resolve({ type: 'frame', bytes: data.length }); return; }
      const msg = JSON.parse(data.toString());
      if (['admitted', 'queued', 'closed', 'error'].includes(msg.type)) { clearTimeout(t); resolve(msg); }
    });
    ws.on('error', reject);
  });
  console.log('WS first event:', JSON.stringify(first));
  // admitted の場合はフレームが届くか少し待つ
  if (first.type === 'admitted') {
    const gotFrame = await new Promise((resolve) => {
      const t = setTimeout(() => resolve(false), 15_000);
      ws.on('message', (data, isBinary) => { if (isBinary) { clearTimeout(t); resolve(true); } });
    });
    console.log('received screencast frame:', gotFrame);
  }
  ws.close();
  if (child) child.kill();
  console.log('SMOKE OK');
}
main().catch((e) => { console.error('SMOKE FAIL:', e.message); process.exit(1); });
