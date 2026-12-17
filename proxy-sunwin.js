const DEFAULT_UPSTREAM_ID_URL = 'https://api.azhkthg1.net/id';
const DEFAULT_UPSTREAM_WS_URL = 'wss://websocket.azhkthg1.net/websocket';
const DEFAULT_ORIGIN = 'https://web.sunwin.amsterdam';
const DEFAULT_REFERER = 'https://web.sunwin.amsterdam/';
const DEFAULT_USER_AGENT =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) ' +
  'AppleWebKit/537.36 (KHTML, like Gecko) ' +
  'Chrome/157.0.0.0 Safari/537.36';

const CORS_HEADERS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type, Accept, Accept-Language, Authorization, x-proxy-key'
};

function jsonResp(obj, status = 200) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: {
      ...CORS_HEADERS,
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store'
    }
  });
}

function isAuthorized(request, url, env) {
  const secret = String(env?.PROXY_KEY || '').trim();
  if (!secret) return true;
  const headerKey = request.headers.get('x-proxy-key') || '';
  const bearer = (request.headers.get('authorization') || '').replace(/^Bearer\s+/i, '');
  const queryKey = url.searchParams.get('key') || '';
  return headerKey === secret || bearer === secret || queryKey === secret;
}

function buildUpstreamHeaders(incomingHeaders, isWs = false) {
  const out = new Headers();
  out.set('Accept', incomingHeaders.get('accept') || '*/*');
  out.set('Accept-Language', incomingHeaders.get('accept-language') || 'en-US,en;q=0.5');
  out.set('Origin', incomingHeaders.get('origin') || DEFAULT_ORIGIN);
  out.set('User-Agent', incomingHeaders.get('user-agent') || DEFAULT_USER_AGENT);

  if (isWs) {
    out.set('Upgrade', 'websocket');
    const proto = incomingHeaders.get('sec-websocket-protocol');
    if (proto) out.set('Sec-WebSocket-Protocol', proto);
  } else {
    out.set('Referer', incomingHeaders.get('referer') || DEFAULT_REFERER);
    out.set('Content-Type', incomingHeaders.get('content-type') || 'application/json; charset=UTF-8');
  }
  return out;
}

function toHttpUpgradeUrl(wsUrl, search) {
  const httpBase = String(wsUrl || DEFAULT_UPSTREAM_WS_URL)
    .replace(/^wss:/i, 'https:')
    .replace(/^ws:/i, 'http:');
  if (!search) return httpBase;
  const cleanQuery = search.replace(/^\?/, '');
  if (!cleanQuery) return httpBase;
  const sep = httpBase.includes('?') ? '&' : '?';
  return `${httpBase}${sep}${cleanQuery}`;
}

function safeClose(ws, code, reason) {
  try {
    const validCode = typeof code === 'number' && (code === 1000 || (code >= 3000 && code <= 4999)) ? code : 1000;
    ws.close(validCode, String(reason || '').slice(0, 120));
  } catch (_) {}
}

async function handleIdProxy(request, env) {
  const upstreamUrl = String(env?.UPSTREAM_ID_URL || DEFAULT_UPSTREAM_ID_URL).trim();
  const bodyBuf = request.method === 'GET' || request.method === 'HEAD' ? undefined : await request.arrayBuffer();

  const upstreamResp = await fetch(upstreamUrl, {
    method: 'POST',
    headers: buildUpstreamHeaders(request.headers, false),
    body: bodyBuf
  });

  const respHeaders = new Headers(CORS_HEADERS);
  const ct = upstreamResp.headers.get('content-type');
  if (ct) respHeaders.set('Content-Type', ct);
  respHeaders.set('Cache-Control', 'no-store');
  const upstreamRay = upstreamResp.headers.get('cf-ray');
  if (upstreamRay) respHeaders.set('x-upstream-cf-ray', upstreamRay);

  return new Response(upstreamResp.body, {
    status: upstreamResp.status,
    headers: respHeaders
  });
}

async function handleWsProxy(request, url, env) {
  if ((request.headers.get('upgrade') || '').toLowerCase() !== 'websocket') {
    return jsonResp({ error: 'Expected Upgrade: websocket' }, 426);
  }

  // Strip optional proxy auth `key` param before forwarding query to upstream
  const fwdUrl = new URL(url.toString());
  fwdUrl.searchParams.delete('key');
  const targetUrl = toHttpUpgradeUrl(env?.UPSTREAM_WS_URL || DEFAULT_UPSTREAM_WS_URL, fwdUrl.search);

  const upstreamResp = await fetch(targetUrl, {
    headers: buildUpstreamHeaders(request.headers, true)
  });

  const upstreamWs = upstreamResp.webSocket;
  if (!upstreamWs) {
    const errText = await upstreamResp.text().catch(() => '');
    return new Response(errText || `Upstream WS Upgrade failed (HTTP ${upstreamResp.status})`, {
      status: upstreamResp.status || 502,
      headers: { ...CORS_HEADERS, 'Content-Type': 'text/plain; charset=utf-8' }
    });
  }

  upstreamWs.accept();

  const [clientWs, workerWs] = Object.values(new WebSocketPair());
  workerWs.accept();

  upstreamWs.addEventListener('message', (ev) => {
    try {
      workerWs.send(ev.data);
    } catch (_) {
      safeClose(upstreamWs, 1000, 'client send failed');
    }
  });

  workerWs.addEventListener('message', (ev) => {
    try {
      upstreamWs.send(ev.data);
    } catch (_) {
      safeClose(workerWs, 1000, 'upstream send failed');
    }
  });

  upstreamWs.addEventListener('close', (ev) => safeClose(workerWs, ev.code, ev.reason));
  workerWs.addEventListener('close', (ev) => safeClose(upstreamWs, ev.code, ev.reason));
  upstreamWs.addEventListener('error', () => safeClose(workerWs, 1000, 'upstream ws error'));
  workerWs.addEventListener('error', () => safeClose(upstreamWs, 1000, 'client ws error'));

  return new Response(null, { status: 101, webSocket: clientWs });
}

export { buildUpstreamHeaders, toHttpUpgradeUrl, isAuthorized };

export default {
  async fetch(request, env) {
    if (request.method === 'OPTIONS') {
      return new Response(null, { status: 204, headers: CORS_HEADERS });
    }

    const url = new URL(request.url);
    const pathname = url.pathname.replace(/\/+$/, '') || '/';
    if (pathname === '/favicon.ico') {
      return new Response(null, { status: 204 });
    }

    if (!isAuthorized(request, url, env)) {
      return jsonResp({ error: 'Unauthorized proxy key' }, 401);
    }

    if (
      (pathname === '/websocket' || pathname === '/ws') ||
      (pathname === '/' && (request.headers.get('upgrade') || '').toLowerCase() === 'websocket')
    ) {
      return handleWsProxy(request, url, env);
    }

    if (request.method === 'POST' && (pathname === '/id' || pathname === '/')) {
      return handleIdProxy(request, env);
    }

    if (request.method === 'GET' && (pathname === '/' || pathname === '/health' || pathname === '/status')) {
      return jsonResp({
        ok: true,
        service: 'SunWin Proxy (Cloudflare Workers)',
        colo: request.cf?.colo || '',
        protectedByKey: Boolean(String(env?.PROXY_KEY || '').trim()),
        upstreamId: String(env?.UPSTREAM_ID_URL || DEFAULT_UPSTREAM_ID_URL),
        endpoints: {
          idProxy: ['POST /id', 'POST /'],
          wsProxy: 'GET /websocket (Upgrade: websocket)',
          health: 'GET /health'
        }
      });
    }

    return jsonResp({ error: 'Not Found' }, 404);
  }
};
