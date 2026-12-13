/* Service Worker приложения монтёра (scope /tech/).
 *
 * 1. Оболочка: открытие /tech/… без сети — из кэша (index.html + /assets/*).
 *    Навигация — сначала сеть, кэш — запасной вариант; /assets/* — сначала кэш
 *    (у файлов хэш в имени, они не меняются).
 * 2. Background Sync «pixton-outbox»: браузер будит воркер, когда появилась сеть,
 *    даже если приложение закрыто, — воркер отправляет ту же очередь IndexedDB,
 *    что и страница (src/modules/technician/offline/outbox.ts). Правила те же:
 *    внутри заявки по порядку, Idempotency-Key = id записи, 4xx — failed.
 *
 * API и WebSocket воркер не трогает. Регистрируется только в сборке без моков
 * (src/modules/technician/lib/pwa.ts).
 */
const VERSION = 'v1';
const SHELL_CACHE = `pixton-tech-shell-${VERSION}`;
const ASSET_CACHE = `pixton-tech-assets-${VERSION}`;
const SHELL_URL = '/tech/';

const DB_NAME = 'pixton-tech';
const STORE = 'outbox';
const PERMANENT = new Set([400, 403, 404, 409, 410, 422]);
const MAX_BACKOFF = 5 * 60_000;

self.addEventListener('install', (event) => {
  event.waitUntil(
    caches
      .open(SHELL_CACHE)
      .then((c) => c.add(new Request(SHELL_URL, { cache: 'reload' })))
      .then(() => self.skipWaiting()),
  );
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches
      .keys()
      .then((keys) =>
        Promise.all(
          keys.filter((k) => k.startsWith('pixton-tech-') && k !== SHELL_CACHE && k !== ASSET_CACHE).map((k) => caches.delete(k)),
        ),
      )
      .then(() => self.clients.claim()),
  );
});

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;
  if (url.pathname.startsWith('/api/') || url.pathname.startsWith('/ws/')) return;

  if (req.mode === 'navigate') {
    event.respondWith(
      fetch(req)
        .then((res) => {
          if (res.ok) {
            const copy = res.clone();
            void caches.open(SHELL_CACHE).then((c) => c.put(SHELL_URL, copy));
          }
          return res;
        })
        .catch(() => caches.match(SHELL_URL).then((r) => r || Response.error())),
    );
    return;
  }

  if (url.pathname.startsWith('/assets/') || url.pathname.startsWith('/icons/') || url.pathname === '/favicon.svg') {
    event.respondWith(
      caches.match(req).then(
        (hit) =>
          hit ||
          fetch(req).then((res) => {
            if (res.ok) {
              const copy = res.clone();
              void caches.open(ASSET_CACHE).then((c) => c.put(req, copy));
            }
            return res;
          }),
      ),
    );
  }
});

/* ---------- Background Sync ---------- */

function openDb() {
  return new Promise((resolve, reject) => {
    const r = indexedDB.open(DB_NAME, 1);
    r.onupgradeneeded = () => {
      if (!r.result.objectStoreNames.contains(STORE)) r.result.createObjectStore(STORE, { keyPath: 'id' });
    };
    r.onsuccess = () => resolve(r.result);
    r.onerror = () => reject(r.error);
  });
}

function tx(db, mode, fn) {
  return new Promise((resolve, reject) => {
    const t = db.transaction(STORE, mode);
    const r = fn(t.objectStore(STORE));
    t.oncomplete = () => resolve(r.result);
    t.onerror = () => reject(t.error);
  });
}

async function send(rec) {
  const headers = new Headers({ Accept: 'application/json', 'Idempotency-Key': rec.id });
  if (rec.csrf) headers.set('X-CSRFToken', rec.csrf);
  let body = null;
  if (rec.file) {
    body = new FormData();
    Object.entries(rec.file.fields).forEach(([k, v]) => body.append(k, v));
    body.append('file', new Blob([rec.file.data], { type: rec.file.type }), rec.file.name);
  } else if (rec.json !== undefined) {
    headers.set('Content-Type', 'application/json');
    body = JSON.stringify(rec.json);
  }
  try {
    const res = await fetch(rec.url, { method: 'POST', headers, body, credentials: 'same-origin' });
    if (res.ok) return { ok: true };
    const data = await res.json().catch(() => null);
    return { ok: false, status: res.status, code: (data && data.code) || 'http_error' };
  } catch {
    return { ok: false, status: 0, code: 'network' };
  }
}

/** Чей это телефон сейчас: шлём только записи вошедшего монтёра */
async function currentTechId() {
  try {
    const res = await fetch('/api/me/', { credentials: 'same-origin', headers: { Accept: 'application/json' } });
    if (!res.ok) return null;
    const me = await res.json();
    return me && me.role === 'technician' ? me.id : null;
  } catch {
    return null;
  }
}

async function flush() {
  const techId = await currentTechId();
  if (!techId) return; // нет сети или сессии — страница отправит позже
  const db = await openDb();
  const all = (await tx(db, 'readonly', (s) => s.getAll()))
    .filter((r) => r.techId === techId)
    .sort((a, b) => a.seq - b.seq);
  const blocked = new Set();
  let changed = false;
  let offline = false;
  for (const rec of all) {
    if (blocked.has(rec.orderId)) continue;
    // окно «Отменить» ещё не истекло, запись failed — дальше по заявке не идём
    if (rec.state === 'failed' || rec.nextAt > Date.now()) {
      blocked.add(rec.orderId);
      continue;
    }
    const r = await send(rec);
    if (r.ok) {
      await tx(db, 'readwrite', (s) => s.delete(rec.id));
      changed = true;
      continue;
    }
    blocked.add(rec.orderId);
    if (r.status === 401) break;
    if (PERMANENT.has(r.status)) {
      await tx(db, 'readwrite', (s) => s.put({ ...rec, state: 'failed', error: { status: r.status, code: r.code } }));
    } else {
      const attempts = rec.attempts + 1;
      const wait = Math.min(MAX_BACKOFF, 2000 * 2 ** Math.max(0, attempts - 1));
      await tx(db, 'readwrite', (s) => s.put({ ...rec, attempts, nextAt: Date.now() + wait, error: { status: r.status, code: r.code } }));
    }
    changed = true;
    if (r.status === 0) {
      offline = true;
      break;
    }
  }
  db.close();
  if (changed) {
    const clients = await self.clients.matchAll({ includeUncontrolled: true });
    clients.forEach((c) => c.postMessage({ type: 'outbox-changed' }));
  }
  // Ошибка — браузер повторит sync позже сам
  if (offline) throw new Error('offline');
}

self.addEventListener('sync', (event) => {
  if (event.tag === 'pixton-outbox') event.waitUntil(flush());
});
