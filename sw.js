// Service Worker — مدرسة الشهيد أحمد محمد المدبق للتعليم الأساسي
// ترقية الكاش إلى madbaq-v2 مع استثناء طلبات API والبث المباشر SSE
const CACHE = 'madbaq-v2';
const PRECACHE_ASSETS = [
  './',
  './index.html',
  './manifest.json',
  './icon-192.png',
  './icon-512.png'
];

self.addEventListener('install', event => {
  event.waitUntil(
    caches.open(CACHE)
      .then(cache => Promise.allSettled(PRECACHE_ASSETS.map(url => cache.add(url))))
      .then(() => self.skipWaiting())
  );
});

self.addEventListener('activate', event => {
  event.waitUntil(
    caches.keys()
      .then(keys => Promise.all(keys.filter(k => k !== CACHE).map(k => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', event => {
  const req = event.request;
  if (req.method !== 'GET') return;

  const url = new URL(req.url);
  if (url.origin !== location.origin) return;

  // استثناء طلبات الخادم والبث المباشر SSE من التخزين المؤقت تماماً
  if (url.pathname.startsWith('/api/')) return;

  // استراتيجية الشبكة أولاً لصفحات HTML مع fallback للكاش عند انقطاع الإنترنت
  if (req.mode === 'navigate') {
    event.respondWith(
      fetch(req)
        .then(res => {
          if (res && res.ok) {
            const copy = res.clone();
            caches.open(CACHE).then(cache => cache.put(req, copy));
          }
          return res;
        })
        .catch(() => caches.match(req).then(m => m || caches.match('./index.html') || caches.match('./')))
    );
    return;
  }

  // استراتيجية الشبكة أولاً للأصول الثابتة (الأيقونات وmanifest) مع تحديث الكاش
  event.respondWith(
    fetch(req)
      .then(res => {
        if (res && res.ok) {
          const copy = res.clone();
          caches.open(CACHE).then(cache => cache.put(req, copy));
        }
        return res;
      })
      .catch(() => caches.match(req))
  );
});
