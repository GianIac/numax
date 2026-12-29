import { spawn } from 'node:child_process';
import { lookup } from 'node:dns/promises';
import { createServer } from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';
import { chromium } from 'playwright';

const [name, ...peers] = process.argv.slice(2);
const receivers = ['b', 'c'];
const warmup = 5;
const samples = 100;
const interval = 675;
const address = async host => (await lookup(host, { family: 4 })).address;

async function waitFor(check, description, timeout = 30000) {
  const deadline = performance.now() + timeout;
  do {
    try {
      if (await check()) return;
    } catch (error) {
      if (error.cause?.code !== 'ECONNREFUSED') throw error;
    }
    await sleep(100);
  } while (performance.now() < deadline);
  throw new Error(`Timed out waiting for ${description}`);
}

async function healthy() {
  const response = await fetch('http://127.0.0.1:9090/metrics', { signal: AbortSignal.timeout(2000) });
  return response.ok && /^numax_peers_connected 2$/m.test(await response.text());
}

async function observe(page) {
  await page.evaluate(() => {
    const list = document.querySelector('#todos');
    const seen = new Set();
    window.observations = {};
    new MutationObserver(() => {
      for (const item of list.children) {
        const title = item.textContent;
        if (seen.has(title)) continue;
        seen.add(title);
        // Allow a rendering opportunity after the demo's own polling updates the list.
        requestAnimationFrame(() => requestAnimationFrame(() => {
          const box = item.getBoundingClientRect();
          if (item.checkVisibility() && box.top >= 0 && box.bottom <= innerHeight) {
            window.observations[title] = performance.timeOrigin + performance.now();
          }
        }));
      }
    }).observe(list, { childList: true });
  });
  const server = createServer(async (_, response) => {
    try {
      const observations = await page.evaluate(() => window.observations);
      response.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(observations));
    } catch (error) {
      console.error(error);
      response.writeHead(500).end();
    }
  });
  server.listen(9100, '0.0.0.0');
  await new Promise(resolve => process.once('SIGTERM', resolve));
  server.close();
}

async function results(host) {
  const response = await fetch(`http://${host}:9100/`, { signal: AbortSignal.timeout(2000) });
  if (!response.ok) throw new Error(`${host}: observer returned ${response.status}`);
  return response.json();
}

async function measure(page) {
  for (const host of receivers) {
    await waitFor(async () => Object.keys(await results(host)).length === 0, `observer ${host}`);
  }
  const confirmed = new Map();
  for (let i = 0; i < warmup + samples; i++) {
    const started = performance.now();
    const title = `Todo ${String(i).padStart(3, '0')}`;
    await page.getByLabel('Todo title').fill(title);
    const submitted = await page.locator('#create').evaluate(form => {
      let stamp;
      form.addEventListener('submit', () => {
        stamp = performance.timeOrigin + performance.now();
      }, { capture: true, once: true });
      form.requestSubmit();
      return stamp;
    });
    await page.waitForFunction(() => !document.querySelector('#create button').disabled, null, { timeout: 8000 });
    const status = await page.locator('#save-status').textContent();
    if (!Number.isFinite(submitted) || status !== 'Saved on this node.') {
      throw new Error(`${title}: unconfirmed submission (${status}); run invalid`);
    }
    confirmed.set(title, submitted);
    if ((i + 1) % 25 === 0) console.log(`${i + 1} submissions confirmed`);
    await sleep(Math.max(0, interval - (performance.now() - started)));
  }

  const deadline = performance.now() + 5000;
  let observations;
  do {
    observations = await Promise.all(receivers.map(results));
    if (observations.every(rows => Object.keys(rows).length === confirmed.size)) break;
    await sleep(100);
  } while (performance.now() < deadline);
  let failed = false;
  for (const [index, rows] of observations.entries()) {
    const missing = [...confirmed.keys()].filter(title => !Object.hasOwn(rows, title));
    const values = [...confirmed].slice(warmup).map(([title, start]) => rows[title] - start);
    if (missing.length || values.some(ms => !Number.isFinite(ms) || ms <= 0)) {
      console.error({ receiver: receivers[index], missing, error: 'Incomplete or invalid timestamps' });
      failed = true;
      continue;
    }
    values.sort((a, b) => a - b);
    const rank = p => values[Math.ceil(p * values.length) - 1];
    console.log(JSON.stringify({
      receiver: receivers[index], warmup, samples, missing: 0,
      p50_ms: rank(.50), p95_ms: rank(.95), p99_ms: rank(.99), max_ms: values.at(-1),
    }));
    if (rank(.95) >= 500) failed = true;
  }
  if (failed) throw new Error('Virtual network benchmark missed its target');
}

const args = ['run', '--serve-http', '--listen', `${await address(name)}:7000`,
  '--observability-listen', '127.0.0.1:9090', '--datastore-path', '/tmp/todo-db'];
for (const peer of peers) args.push('--peer', `${await address(peer)}:7000`);
const node = spawn('/opt/nx', [...args, '/opt/todo.wasm'], {
  stdio: 'inherit', env: { ...process.env, RUST_LOG: 'warn' },
});
let browser;
try {
  await waitFor(healthy, 'two connected peers');
  browser = await chromium.launch();
  console.log(`${name}: Chromium ${browser.version()}, two peers connected`);
  const page = await browser.newPage({ viewport: { width: 960, height: 6000 } });
  await page.goto('http://127.0.0.1:8080/');
  await page.getByText('No todos yet.').waitFor();
  if (name === 'a') await measure(page);
  else await observe(page);
} finally {
  await browser?.close();
  node.kill('SIGTERM');
}
