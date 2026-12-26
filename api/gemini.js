// Vercel Serverless Function: Gemini API Proxy with SSE Streaming & Rate Limiting
// يتطلب ضبط متغير البيئة GEMINI_API_KEY في إعدادات Vercel

const RATE_LIMIT_MAX = 25;
const RATE_LIMIT_WINDOW_MS = 60 * 1000;
const MAX_BODY_CHARS = 32000;
const MAX_SYSTEM_CHARS = 12000;
const MAX_CONTENTS = 20;
const MAX_MESSAGES_PER_CLEANUP = 500;
const UPSTREAM_TIMEOUT_MS = 25000;

const DEFAULT_MODELS = [
  'gemini-3.5-flash-lite',
  'gemini-3.8-flash',
  'gemini-flash-lite-latest',
  'gemini-flash-latest',
  'gemini-2.5-flash-lite'
];

// تخزين عداد الطلبات في الذاكرة (لكل نسخة Serverless).
// ملاحظة: عند التوسع الكبير يُفضّل ربط Upstash Redis / Vercel KV لحد موحّد عالمياً.
const rateStore = new Map();

function getClientIp(req) {
  const xff = req.headers['x-forwarded-for'];
  if (typeof xff === 'string' && xff.trim()) {
    return xff.split(',')[0].trim();
  }
  if (Array.isArray(xff) && xff.length) {
    return String(xff[0]).split(',')[0].trim();
  }
  const realIp = req.headers['x-real-ip'];
  if (typeof realIp === 'string' && realIp.trim()) {
    return realIp.trim();
  }
  return req.socket?.remoteAddress || 'unknown';
}

function cleanupRateStore(now) {
  if (rateStore.size < MAX_MESSAGES_PER_CLEANUP) return;
  for (const [ip, timestamps] of rateStore.entries()) {
    const active = timestamps.filter(ts => now - ts < RATE_LIMIT_WINDOW_MS);
    if (!active.length) rateStore.delete(ip);
    else rateStore.set(ip, active);
  }
}

function checkRateLimit(ip) {
  const now = Date.now();
  cleanupRateStore(now);
  const existing = (rateStore.get(ip) || []).filter(ts => now - ts < RATE_LIMIT_WINDOW_MS);
  if (existing.length >= RATE_LIMIT_MAX) {
    const oldest = existing[0];
    const resetMs = Math.max(1000, RATE_LIMIT_WINDOW_MS - (now - oldest));
    rateStore.set(ip, existing);
    return {
      allowed: false,
      remaining: 0,
      resetSeconds: Math.ceil(resetMs / 1000)
    };
  }
  existing.push(now);
  rateStore.set(ip, existing);
  const oldest = existing[0];
  return {
    allowed: true,
    remaining: Math.max(0, RATE_LIMIT_MAX - existing.length),
    resetSeconds: Math.ceil(Math.max(1000, RATE_LIMIT_WINDOW_MS - (now - oldest)) / 1000)
  };
}

function setCorsHeaders(req, res) {
  const origin = req.headers.origin;
  const host = req.headers.host || '';
  const allowList = (process.env.ALLOWED_ORIGINS || '')
    .split(',')
    .map(s => s.trim())
    .filter(Boolean);

  if (origin) {
    let allowed = false;
    try {
      const originHost = new URL(origin).host;
      if (originHost === host) allowed = true;
      else if (origin === 'https://new-ai-top.vercel.app') allowed = true;
      else if (allowList.includes(origin)) allowed = true;
    } catch (_) {}

    if (allowed) {
      res.setHeader('Access-Control-Allow-Origin', origin);
      res.setHeader('Vary', 'Origin');
    }
  }
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Accept');
  res.setHeader('Access-Control-Expose-Headers', 'X-RateLimit-Limit, X-RateLimit-Remaining, X-RateLimit-Reset, Retry-After');
}

function getModels() {
  const custom = (process.env.GEMINI_MODELS || '')
    .split(',')
    .map(s => s.trim())
    .filter(s => /^[a-z0-9._-]+$/i.test(s));
  return custom.length ? custom : DEFAULT_MODELS;
}

async function readJsonBody(req) {
  if (req.body && typeof req.body === 'object') return req.body;
  if (typeof req.body === 'string') return JSON.parse(req.body);
  const chunks = [];
  let total = 0;
  const maxBytes = 2 * 1024 * 1024; // يسمح بنص المحادثة + صورة مضغوطة واحدة
  for await (const chunk of req) {
    total += chunk.length;
    if (total > maxBytes) {
      const err = new Error('حجم الطلب كبير جداً.');
      err.status = 413;
      throw err;
    }
    chunks.push(chunk);
  }
  const raw = Buffer.concat(chunks).toString('utf8');
  return raw ? JSON.parse(raw) : {};
}

const ALLOWED_IMAGE_MIMES = new Set(['image/jpeg', 'image/png', 'image/webp']);
const MAX_IMAGE_BASE64_CHARS = 1200000;

function sanitizePayload(body) {
  if (!body || typeof body !== 'object') {
    throw Object.assign(new Error('بيانات الطلب غير صالحة.'), { status: 400 });
  }

  const rawContents = body.contents;
  if (!Array.isArray(rawContents) || !rawContents.length) {
    throw Object.assign(new Error('يجب إرسال محتوى المحادثة (contents).'), { status: 400 });
  }

  const contents = [];
  let totalChars = 0;
  let imageCount = 0;
  for (const item of rawContents.slice(-MAX_CONTENTS)) {
    if (!item || typeof item !== 'object') continue;
    const role = item.role === 'model' ? 'model' : 'user';
    const rawParts = Array.isArray(item.parts) ? item.parts : [];
    const parts = [];
    for (const p of rawParts) {
      if (p && typeof p.text === 'string' && p.text.trim()) {
        const text = p.text.slice(0, 6000);
        totalChars += text.length;
        parts.push({ text });
      } else if (
        role === 'user' &&
        imageCount < 1 &&
        p && p.inlineData &&
        typeof p.inlineData.mimeType === 'string' &&
        ALLOWED_IMAGE_MIMES.has(p.inlineData.mimeType.toLowerCase()) &&
        typeof p.inlineData.data === 'string' &&
        p.inlineData.data.length > 0 &&
        p.inlineData.data.length <= MAX_IMAGE_BASE64_CHARS &&
        /^[A-Za-z0-9+/=]+$/.test(p.inlineData.data)
      ) {
        parts.push({
          inlineData: {
            mimeType: p.inlineData.mimeType.toLowerCase(),
            data: p.inlineData.data
          }
        });
        imageCount++;
      }
    }
    if (parts.length) contents.push({ role, parts });
  }

  if (!contents.length) {
    throw Object.assign(new Error('لا توجد رسائل صالحة للإرسال.'), { status: 400 });
  }
  if (totalChars > MAX_BODY_CHARS) {
    throw Object.assign(new Error('طول المحادثة يتجاوز الحد المسموح.'), { status: 413 });
  }
  if (contents[contents.length - 1].role !== 'user') {
    throw Object.assign(new Error('يجب أن تنتهي المحادثة برسالة مستخدم.'), { status: 400 });
  }

  let systemInstruction;
  if (typeof body.systemInstruction === 'string' && body.systemInstruction.trim()) {
    systemInstruction = { parts: [{ text: body.systemInstruction.slice(0, MAX_SYSTEM_CHARS) }] };
  } else if (body.systemInstruction && Array.isArray(body.systemInstruction.parts)) {
    const sysText = body.systemInstruction.parts
      .map(p => (p && typeof p.text === 'string' ? p.text : ''))
      .join('\n')
      .trim()
      .slice(0, MAX_SYSTEM_CHARS);
    if (sysText) systemInstruction = { parts: [{ text: sysText }] };
  }

  const rawCfg = body.generationConfig && typeof body.generationConfig === 'object' ? body.generationConfig : {};
  const temperature = typeof rawCfg.temperature === 'number'
    ? Math.min(1, Math.max(0, rawCfg.temperature))
    : 0.25;
  const maxOutputTokens = typeof rawCfg.maxOutputTokens === 'number'
    ? Math.min(2500, Math.max(128, Math.floor(rawCfg.maxOutputTokens)))
    : 1800;

  const payload = {
    contents,
    generationConfig: { temperature, maxOutputTokens },
    safetySettings: [
      { category: 'HARM_CATEGORY_HARASSMENT', threshold: 'BLOCK_MEDIUM_AND_ABOVE' },
      { category: 'HARM_CATEGORY_HATE_SPEECH', threshold: 'BLOCK_MEDIUM_AND_ABOVE' },
      { category: 'HARM_CATEGORY_SEXUALLY_EXPLICIT', threshold: 'BLOCK_MEDIUM_AND_ABOVE' },
      { category: 'HARM_CATEGORY_DANGEROUS_CONTENT', threshold: 'BLOCK_MEDIUM_AND_ABOVE' }
    ]
  };
  if (systemInstruction) payload.systemInstruction = systemInstruction;
  return payload;
}

function sendSseEvent(res, event, data) {
  if (res.writableEnded) return;
  if (event) res.write(`event: ${event}\n`);
  res.write(`data: ${typeof data === 'string' ? data : JSON.stringify(data)}\n\n`);
}

function extractErrorMessage(rawText) {
  try {
    const parsed = JSON.parse(rawText);
    return parsed?.error?.message || '';
  } catch (_) {
    return rawText ? rawText.slice(0, 160) : '';
  }
}

async function handleStreaming(req, res, apiKey, payload, models) {
  // clientAbort: المستخدم قفل الاتصال. ولكل موديل مهلة مستقلة عن غيره.
  const clientAbort = new AbortController();
  let current = null;
  const onClose = () => {
    if (!res.writableEnded) {
      clientAbort.abort();
      current?.abort();
    }
  };
  res.on('close', onClose);

  let upstream = null;
  let chosenModel = '';
  let lastErrorMsg = 'المساعد مشغول أو تم تجاوز الحد المجاني، حاول لاحقاً.';
  let lastStatus = 503;

  try {
    for (const model of models) {
      if (clientAbort.signal.aborted) return;
      const attempt = new AbortController();
      current = attempt;
      const timer = setTimeout(() => attempt.abort(), UPSTREAM_TIMEOUT_MS);
      const url = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:streamGenerateContent?alt=sse&key=${encodeURIComponent(apiKey)}`;

      try {
        const response = await fetch(url, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload),
          signal: attempt.signal
        });
        clearTimeout(timer);

        if (response.ok && response.body) {
          upstream = response;
          chosenModel = model;
          break;
        }

        const errText = await response.text().catch(() => '');
        const detail = extractErrorMessage(errText);
        lastStatus = response.status;

        if (response.status === 400 && /API key/i.test(detail)) {
          return res.status(500).json({ error: 'مفتاح Gemini غير صحيح على الخادم.', code: 'INVALID_API_KEY' });
        }
        if (response.status === 403) {
          return res.status(500).json({ error: 'مفتاح Gemini غير مصرح له.', code: 'FORBIDDEN_API_KEY' });
        }
        if ([404, 429, 500, 503].includes(response.status)) {
          lastErrorMsg = detail ? `النموذج ${model} غير متاح حالياً (${response.status}).` : lastErrorMsg;
          continue;
        }
        return res.status(response.status >= 400 && response.status < 600 ? response.status : 502).json({
          error: detail ? `خطأ من خدمة الذكاء الاصطناعي: ${detail.slice(0, 140)}` : `خطأ غير متوقع (${response.status}).`
        });
      } catch (err) {
        clearTimeout(timer);
        if (clientAbort.signal.aborted) return;
        if (attempt.signal.aborted) {
          lastErrorMsg = 'انتهت مهلة الاتصال بالنموذج، حاول مرة أخرى.';
          continue;
        }
        lastErrorMsg = err.message || lastErrorMsg;
      }
    }

    if (!upstream) {
      return res.status(lastStatus === 429 ? 429 : 503).json({
        error: 'المساعد مشغول حالياً أو تم تجاوز الحد المجاني، يرجى المحاولة بعد قليل.',
        detail: lastErrorMsg
      });
    }

    // تهيئة البث المباشر SSE
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      'Connection': 'keep-alive',
      'X-Accel-Buffering': 'no'
    });
    if (typeof res.flushHeaders === 'function') res.flushHeaders();

    sendSseEvent(res, 'meta', { model: chosenModel });

    const reader = upstream.body.getReader();
    const decoder = new TextDecoder('utf-8');
    let buffer = '';
    let hasOutput = false;

    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });

      const lines = buffer.split(/\r?\n/);
      buffer = lines.pop() || '';

      for (const line of lines) {
        if (!line.startsWith('data:')) continue;
        const dataStr = line.slice(5).trim();
        if (!dataStr || dataStr === '[DONE]') continue;
        try {
          const parsed = JSON.parse(dataStr);
          if (parsed.error) {
            sendSseEvent(res, 'error', { error: parsed.error.message || 'خطأ أثناء توليد الرد.' });
            continue;
          }
          const parts = parsed?.candidates?.[0]?.content?.parts;
          if (Array.isArray(parts)) {
            const text = parts.map(p => (typeof p.text === 'string' ? p.text : '')).join('');
            if (text) {
              hasOutput = true;
              sendSseEvent(res, null, { text });
            }
          }
        } catch (_) {
          // تجاهل أي سطر JSON غير مكتمل أو تعليق
        }
      }
    }

    // معالجة أي بقايا في المخزن المؤقت
    const rest = buffer.trim();
    if (rest.startsWith('data:')) {
      const dataStr = rest.slice(5).trim();
      if (dataStr && dataStr !== '[DONE]') {
        try {
          const parsed = JSON.parse(dataStr);
          const text = parsed?.candidates?.[0]?.content?.parts?.map(p => p.text || '').join('') || '';
          if (text) {
            hasOutput = true;
            sendSseEvent(res, null, { text });
          }
        } catch (_) {}
      }
    }

    if (!hasOutput && !res.writableEnded) {
      sendSseEvent(res, 'error', { error: 'لم أستطع الحصول على إجابة، حاول مرة أخرى.' });
    }

    if (!res.writableEnded) {
      sendSseEvent(res, null, '[DONE]');
      res.end();
    }
  } catch (err) {
    if (!res.headersSent) {
      res.status(502).json({ error: 'تعذر إتمام البث المباشر، حاول مرة أخرى.' });
    } else if (!res.writableEnded) {
      sendSseEvent(res, 'error', { error: 'انقطع الاتصال أثناء توليد الرد.' });
      sendSseEvent(res, null, '[DONE]');
      res.end();
    }
  } finally {
    res.off('close', onClose);
  }
}

async function handleNonStreaming(res, apiKey, payload, models) {
  let lastErrorMsg = 'المساعد مشغول أو تم تجاوز الحد المجاني، حاول لاحقاً.';
  for (const model of models) {
    const ctl = new AbortController();
    const timer = setTimeout(() => ctl.abort(), UPSTREAM_TIMEOUT_MS);
    const url = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent?key=${encodeURIComponent(apiKey)}`;
    try {
      const response = await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
        signal: ctl.signal
      });
      clearTimeout(timer);

      if (response.ok) {
        const data = await response.json();
        const text = data?.candidates?.[0]?.content?.parts?.map(p => p.text || '').join('') || '';
        if (!text) return res.status(502).json({ error: 'لم أستطع الحصول على إجابة، حاول مرة أخرى.' });
        return res.status(200).json({ text, model });
      }

      const detail = extractErrorMessage(await response.text().catch(() => ''));
      if (response.status === 400 && /API key/i.test(detail)) {
        return res.status(500).json({ error: 'مفتاح Gemini غير صحيح على الخادم.', code: 'INVALID_API_KEY' });
      }
      if (response.status === 403) {
        return res.status(500).json({ error: 'مفتاح Gemini غير مصرح له.', code: 'FORBIDDEN_API_KEY' });
      }
      if ([404, 429, 500, 503].includes(response.status)) continue;
      return res.status(response.status >= 400 && response.status < 600 ? response.status : 502).json({
        error: detail ? `خطأ ${response.status}: ${detail.slice(0, 140)}` : `خطأ غير متوقع (${response.status}).`
      });
    } catch (err) {
      clearTimeout(timer);
      lastErrorMsg = err.message || lastErrorMsg;
    }
  }
  return res.status(503).json({
    error: 'المساعد مشغول حالياً أو تم تجاوز الحد المجاني، يرجى المحاولة بعد قليل.',
    detail: lastErrorMsg
  });
}

module.exports = async function handler(req, res) {
  setCorsHeaders(req, res);

  if (req.method === 'OPTIONS') {
    return res.status(204).end();
  }
  if (req.method !== 'POST') {
    res.setHeader('Allow', 'POST, OPTIONS');
    return res.status(405).json({ error: 'طريقة الطلب غير مدعومة، استخدم POST.' });
  }

  // التحقق من Rate Limit: 25 طلب/دقيقة لكل IP
  const ip = getClientIp(req);
  const rl = checkRateLimit(ip);
  res.setHeader('X-RateLimit-Limit', String(RATE_LIMIT_MAX));
  res.setHeader('X-RateLimit-Remaining', String(rl.remaining));
  res.setHeader('X-RateLimit-Reset', String(rl.resetSeconds));

  if (!rl.allowed) {
    res.setHeader('Retry-After', String(rl.resetSeconds));
    return res.status(429).json({
      error: `تم تجاوز الحد المسموح (25 طلباً في الدقيقة). يرجى الانتظار ${rl.resetSeconds} ثانية ثم المحاولة مرة أخرى.`,
      retryAfter: rl.resetSeconds
    });
  }

  const apiKey = (process.env.GEMINI_API_KEY || '').trim();
  if (!apiKey) {
    return res.status(503).json({
      error: 'مفتاح GEMINI_API_KEY غير مضبوط في متغيرات البيئة على الخادم (Vercel).',
      code: 'MISSING_API_KEY'
    });
  }

  let body;
  try {
    body = await readJsonBody(req);
  } catch (err) {
    return res.status(err.status || 400).json({ error: err.message || 'صيغة JSON غير صالحة.' });
  }

  let payload;
  try {
    payload = sanitizePayload(body);
  } catch (err) {
    return res.status(err.status || 400).json({ error: err.message || 'بيانات الطلب غير صالحة.' });
  }

  const models = getModels();
  const accept = String(req.headers.accept || '');
  const wantsStream = body.stream === true || (body.stream !== false && accept.includes('text/event-stream'));

  if (wantsStream) {
    return handleStreaming(req, res, apiKey, payload, models);
  }
  return handleNonStreaming(res, apiKey, payload, models);
};
