// language: JavaScript, file: server.js, runtime: Node.js 18+
// *tek sunucu: statik site + /api/send (Discord proxy) + /api/stream (SSE canli log)*
const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 3000;
const PUBLIC = path.join(__dirname, 'public');

const MIME = {
    '.html': 'text/html; charset=utf-8',
    '.css': 'text/css; charset=utf-8',
    '.js': 'application/javascript; charset=utf-8',
    '.svg': 'image/svg+xml',
    '.png': 'image/png',
    '.json': 'application/json',
};

// ---- SSE istemcileri ----
const sseClients = new Set();

function broadcast(event, data) {
    const payload = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
    for (const res of sseClients) {
        try { res.write(payload); } catch {}
    }
}

// ---- spam engine state ----
const engine = {
    running: false,
    stop: false,
    stats: { sent: 0, fail: 0, rate429: 0, startAt: 0 },
    cfg: null,
    msgIdx: 0,
    rr: 0,
    tokenDead: new Map(),
    sleepTimer: null,
};

const sleep = (ms) => new Promise(r => setTimeout(r, ms));

function pickMessage(cfg) {
    const arr = cfg.messages || [];
    if (!arr.length) return '(bos)';
    if (cfg.messageMode === 'single') return arr[0];
    if (cfg.messageMode === 'random') return arr[Math.floor(Math.random() * arr.length)];
    const m = arr[engine.msgIdx % arr.length];
    engine.msgIdx++;
    return m;
}

async function sendWithToken(cfg, token, channelId, message) {
    if (engine.tokenDead.get(token)) return { ok: false, skip: true };
    try {
        const res = await fetch(`https://discord.com/api/v10/channels/${channelId}/messages`, {
            method: 'POST',
            headers: {
                'Authorization': token,
                'Content-Type': 'application/json',
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
            },
            body: JSON.stringify({ content: message }),
        });

        if (res.status === 429) {
            engine.stats.rate429++;
            let retryAfter = 5;
            try { const j = await res.json(); retryAfter = j.retry_after ?? 5; } catch {}
            const waitMs = Math.min(retryAfter * 1000, cfg.max429WaitMs || 60000);
            broadcast('log', { level: 'warn', msg: `429 — ${waitMs}ms bekle` });
            if (cfg.stopOn429) {
                engine.tokenDead.set(token, true);
                broadcast('log', { level: 'err', msg: '429 + stopOn429 → token durduruldu' });
                return { ok: false };
            }
            await sleep(waitMs);
            return { ok: false };
        }
        if (res.status === 401 || res.status === 403) {
            engine.tokenDead.set(token, true);
            broadcast('log', { level: 'err', msg: `token ${res.status} — durduruldu` });
            return { ok: false };
        }
        if (!res.ok) {
            engine.stats.fail++;
            broadcast('log', { level: 'err', msg: `HTTP ${res.status}` });
            return { ok: false };
        }
        engine.stats.sent++;
        return { ok: true };
    } catch (e) {
        engine.stats.fail++;
        broadcast('log', { level: 'err', msg: `ag hatasi: ${e.message}` });
        return { ok: false };
    }
}

async function sendWithWebhook(cfg, hook, message) {
    try {
        const res = await fetch(hook, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ content: message }),
        });
        if (res.status === 429) {
            engine.stats.rate429++;
            let retryAfter = 5;
            try { const j = await res.json(); retryAfter = j.retry_after ?? 5; } catch {}
            const waitMs = Math.min(retryAfter * 1000, cfg.max429WaitMs || 60000);
            broadcast('log', { level: 'warn', msg: `429 — ${waitMs}ms bekle` });
            await sleep(waitMs);
            return { ok: false };
        }
        if (!res.ok) {
            engine.stats.fail++;
            broadcast('log', { level: 'err', msg: `webhook HTTP ${res.status}` });
            return { ok: false };
        }
        engine.stats.sent++;
        return { ok: true };
    } catch (e) {
        engine.stats.fail++;
        broadcast('log', { level: 'err', msg: `webhook ag hatasi: ${e.message}` });
        return { ok: false };
    }
}

async function waitRate(cfg) {
    const jitter = Math.floor(Math.random() * (cfg.jitterMs || 0));
    const total = (cfg.rateLimitMs || 0) + jitter;
    if (total > 0) await sleep(total);
}

async function engineLoop() {
    const cfg = engine.cfg;
    broadcast('log', { level: 'ok', msg: `basladi — mod=${cfg.mode} rate=${cfg.rateLimitMs}ms` });

    while (engine.running && !engine.stop) {
        if (cfg.maxMessages > 0 && engine.stats.sent >= cfg.maxMessages) {
            broadcast('log', { level: 'info', msg: `maxMessages (${cfg.maxMessages}) doldu` });
            break;
        }

        if (cfg.mode === 'webhook') {
            if (!cfg.webhooks.length) break;
            await waitRate(cfg);
            if (engine.stop) break;
            const hook = cfg.webhooks[Math.floor(Math.random() * cfg.webhooks.length)];
            const r = await sendWithWebhook(cfg, hook, pickMessage(cfg));
            if (r.ok) broadcast('log', { level: 'ok', msg: `gonderildi (${engine.stats.sent})` });
            broadcast('stats', engine.stats);
        } else {
            const tokens = cfg.tokens.filter(t => !engine.tokenDead.get(t));
            if (!tokens.length) { broadcast('log', { level: 'err', msg: 'tum tokenlar durdu' }); break; }
            const channels = cfg.channelIds;
            if (!channels.length) break;

            if (cfg.sendMode === 'sequential') {
                for (const token of tokens) {
                    if (engine.stop) break;
                    for (const ch of channels) {
                        if (engine.stop) break;
                        if (cfg.maxMessages > 0 && engine.stats.sent >= cfg.maxMessages) break;
                        await waitRate(cfg);
                        const r = await sendWithToken(cfg, token, ch, pickMessage(cfg));
                        if (r.ok) broadcast('log', { level: 'ok', msg: `gonderildi → ${ch.slice(0, 6)}… (${engine.stats.sent})` });
                        broadcast('stats', engine.stats);
                    }
                }
            } else if (cfg.sendMode === 'roundrobin') {
                const token = tokens[engine.rr % tokens.length];
                const ch = channels[engine.rr % channels.length];
                engine.rr++;
                await waitRate(cfg);
                if (engine.stop) break;
                const r = await sendWithToken(cfg, token, ch, pickMessage(cfg));
                if (r.ok) broadcast('log', { level: 'ok', msg: `gonderildi → ${ch.slice(0, 6)}… (${engine.stats.sent})` });
                broadcast('stats', engine.stats);
            } else {
                await waitRate(cfg);
                if (engine.stop) break;
                const results = await Promise.all(tokens.map(token => {
                    const ch = channels[Math.floor(Math.random() * channels.length)];
                    return sendWithToken(cfg, token, ch, pickMessage(cfg));
                }));
                const ok = results.filter(r => r.ok).length;
                if (ok) broadcast('log', { level: 'ok', msg: `paralel: ${ok}/${results.length} gonderildi` });
                broadcast('stats', engine.stats);
            }
        }
    }

    engine.running = false;
    engine.stop = false;
    broadcast('stopped', engine.stats);
    broadcast('log', { level: 'info', msg: 'durdu' });
}

// ---- HTTP server ----
const server = http.createServer(async (req, res) => {
    // CORS for API
    res.setHeader('Access-Control-Allow-Origin', '*');

    if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }

    // SSE stream
    if (req.url === '/api/stream' && req.method === 'GET') {
        res.writeHead(200, {
            'Content-Type': 'text/event-stream',
            'Cache-Control': 'no-cache',
            'Connection': 'keep-alive',
        });
        res.write(`event: stats\ndata: ${JSON.stringify(engine.stats)}\n\n`);
        res.write(`event: state\ndata: ${JSON.stringify({ running: engine.running })}\n\n`);
        sseClients.add(res);
        req.on('close', () => sseClients.delete(res));
        return;
    }

    // start
    if (req.url === '/api/start' && req.method === 'POST') {
        let body = '';
        req.on('data', c => body += c);
        req.on('end', () => {
            try {
                const cfg = JSON.parse(body);
                if (engine.running) {
                    res.writeHead(409, { 'Content-Type': 'application/json' });
                    res.end(JSON.stringify({ error: 'zaten calisiyor' }));
                    return;
                }
                engine.cfg = cfg;
                engine.stats = { sent: 0, fail: 0, rate429: 0, startAt: Date.now() };
                engine.msgIdx = 0;
                engine.rr = 0;
                engine.tokenDead = new Map();
                engine.running = true;
                engine.stop = false;
                engineLoop().catch(e => broadcast('log', { level: 'err', msg: 'engine hata: ' + e.message }));
                res.writeHead(200, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ ok: true }));
            } catch (e) {
                res.writeHead(400, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ error: e.message }));
            }
        });
        return;
    }

    // stop
    if (req.url === '/api/stop' && req.method === 'POST') {
        engine.stop = true;
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true }));
        return;
    }

    // static
    let filePath = req.url === '/' ? '/index.html' : req.url;
    filePath = path.join(PUBLIC, filePath);
    if (!filePath.startsWith(PUBLIC)) { res.writeHead(403); res.end('forbidden'); return; }

    fs.readFile(filePath, (err, data) => {
        if (err) { res.writeHead(404); res.end('not found'); return; }
        const ext = path.extname(filePath);
        res.writeHead(200, { 'Content-Type': MIME[ext] || 'application/octet-stream' });
        res.end(data);
    });
});

server.listen(PORT, () => {
    console.log(`\n  SPAMMER SUITE calisiyor`);
    console.log(`  → http://localhost:${PORT}\n`);
});
