const express = require('express');
const cors = require('cors');

const app = express();
const PORT = process.env.PORT || 3000;
const ANTHROPIC_API_KEY = process.env.ANTHROPIC_API_KEY;

// Allow all origins (GitHub Pages, local file testing, etc.)
app.use(cors({
  origin: '*',
  methods: ['GET', 'POST', 'OPTIONS'],
  allowedHeaders: ['Content-Type'],
}));

app.use(express.json({ limit: '10mb' }));

// Health check
app.get('/', (req, res) => {
  // "research: true" tells the app this proxy can run live, verifiable web research
  res.json({ status: 'Friday Fraud Facts Proxy — OK', streaming: true, research: true });
});

// ── Live research ────────────────────────────────────────────────────────────
// Runs Claude with Anthropic's web search tool, restricted to the approved
// outlets. Long research turns can pause (stop_reason "pause_turn"); each paused
// piece is sent back in order until Claude finishes. Progress events and a
// heartbeat keep the browser connection alive the whole time. The final event
// carries the edition text plus every URL the searches actually returned, so
// the app can verify each footnote against real search results.
const ANTHROPIC_URL = 'https://api.anthropic.com/v1/messages';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function callAnthropic(body, send, fetchImpl) {
  for (let attempt = 0; attempt < 3; attempt++) {
    const r = await fetchImpl(ANTHROPIC_URL, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-api-key': ANTHROPIC_API_KEY,
        'anthropic-version': '2023-06-01',
      },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(300000),
    });
    const raw = await r.text();
    let data;
    try { data = JSON.parse(raw); } catch (e) { throw new Error('Unreadable reply from the AI service (HTTP ' + r.status + ').'); }
    if (r.ok) return data;
    const msg = (data.error && data.error.message) || ('AI service error (HTTP ' + r.status + ')');
    const retryable = r.status === 429 || r.status === 529 || r.status >= 500;
    if (!retryable || attempt === 2) {
      const e = new Error(msg);
      e.status = r.status;
      throw e;
    }
    const wait = Math.min(60, parseInt((r.headers && r.headers.get && r.headers.get('retry-after')) || '0', 10) || 20 * (attempt + 1));
    send('progress', { message: 'The AI service is busy. Retrying in ' + wait + ' sec...' });
    await sleep(wait * 1000);
  }
}

async function runResearch(params, send, fetchImpl) {
  fetchImpl = fetchImpl || fetch;
  const maxUses = Math.min(20, Math.max(1, parseInt(params.max_searches, 10) || 12));
  const tool = { type: 'web_search_20250305', name: 'web_search', max_uses: maxUses, user_location: { type: 'approximate', country: 'US' } };
  if (Array.isArray(params.allowed_domains)) {
    const domains = params.allowed_domains.filter((d) => typeof d === 'string' && /^[a-z0-9.-]+\.[a-z]{2,}(\/[a-z0-9._\/-]*)?$/i.test(d)).slice(0, 60);
    if (domains.length) tool.allowed_domains = domains;
  }
  const messages = Array.isArray(params.messages) ? params.messages.slice() : [];
  const allBlocks = [];
  const queries = [], results = [], citations = [], searchErrors = [];
  let stopReason = null;

  for (let round = 0; round < 8; round++) {
    const data = await callAnthropic({
      model: params.model,
      max_tokens: params.max_tokens || 10000,
      system: params.system,
      messages: messages,
      tools: [tool],
    }, send, fetchImpl);
    const blocks = Array.isArray(data.content) ? data.content : [];
    allBlocks.push(...blocks);
    for (const b of blocks) {
      if (b.type === 'server_tool_use' && b.input && b.input.query) {
        queries.push(b.input.query);
      } else if (b.type === 'web_search_tool_result') {
        if (Array.isArray(b.content)) {
          for (const item of b.content) {
            if (item && item.url) results.push({ url: item.url, title: item.title || '', page_age: item.page_age || null });
          }
        } else if (b.content && b.content.error_code) {
          searchErrors.push(b.content.error_code);
        }
      } else if (b.type === 'text' && Array.isArray(b.citations)) {
        for (const c of b.citations) {
          if (c && c.url) citations.push({ url: c.url, title: c.title || '' });
        }
      }
    }
    stopReason = data.stop_reason;
    send('progress', {
      message: 'Searched the web ' + queries.length + ' time' + (queries.length === 1 ? '' : 's') + ' \u00B7 ' + results.length + ' articles found',
      searches: queries.length,
    });
    if (stopReason !== 'pause_turn') break;
    // Keep every paused piece in order, then ask Claude to carry on
    messages.push({ role: 'assistant', content: blocks });
    send('progress', { message: 'Still researching (' + queries.length + ' searches so far)...' });
  }

  // The edition is the text Claude wrote after its last search
  let lastSearch = -1;
  allBlocks.forEach((b, i) => { if (b.type === 'server_tool_use' || b.type === 'web_search_tool_result') lastSearch = i; });
  const text = allBlocks.slice(lastSearch + 1).filter((b) => b.type === 'text').map((b) => b.text).join('');
  return { text, stop_reason: stopReason, queries, results, citations, search_errors: searchErrors };
}

app.post('/api/research', async (req, res) => {
  if (!ANTHROPIC_API_KEY) return res.status(500).json({ error: 'API key not configured' });
  res.setTimeout(900000);
  res.status(200);
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders();
  let open = true;
  req.on('close', () => { open = false; });
  const send = (event, data) => { if (open) res.write('event: ' + event + '\ndata: ' + JSON.stringify(data) + '\n\n'); };
  const heartbeat = setInterval(() => { if (open) res.write(': keep-alive\n\n'); }, 10000);
  const started = Date.now();
  try {
    send('progress', { message: 'Searching approved outlets for this week\'s stories...' });
    const result = await runResearch(req.body || {}, send);
    console.log('[FFF] Research done in ' + Math.round((Date.now() - started) / 1000) + 's: ' + result.queries.length + ' searches, ' + result.results.length + ' results, stop=' + result.stop_reason);
    send('result', result);
  } catch (err) {
    console.error('[FFF] Research failed:', err.message);
    send('error', { message: err.message, status: err.status || null });
  } finally {
    clearInterval(heartbeat);
    if (open) res.end();
  }
});

// Models endpoint
app.get('/api/models', async (req, res) => {
  if (!ANTHROPIC_API_KEY) return res.status(500).json({ error: 'API key not configured' });
  try {
    const response = await fetch('https://api.anthropic.com/v1/models', {
      headers: {
        'x-api-key': ANTHROPIC_API_KEY,
        'anthropic-version': '2023-06-01',
      },
      signal: AbortSignal.timeout(15000),
    });
    const data = await response.json();
    res.status(response.status).json(data);
  } catch (err) {
    res.status(500).json({ error: 'Models request failed', detail: err.message });
  }
});

// ── Main Claude proxy ─────────────────────────────────────────────────────────
app.post('/api/claude', async (req, res) => {
  if (!ANTHROPIC_API_KEY) return res.status(500).json({ error: 'API key not configured' });

  res.setTimeout(300000); // 5 min

  try {
    // Strip the web_search tool from the request.
    // The web_search_20250305 beta causes stop_reason:"tool_use" which breaks
    // the app's single-turn JSON extraction. Without it, the model generates
    // the full newsletter from training data and always returns end_turn JSON.
    const { tools, ...bodyWithoutTools } = req.body;
    const forwardBody = { ...bodyWithoutTools, messages: req.body.messages };

    // ── Streaming path (used by the web app) ──────────────────────────────
    // Text is passed through as Claude writes it, so the connection never sits
    // silent long enough for a host or phone browser to drop it.
    if (forwardBody.stream === true) {
      console.log(`[FFF] Calling Anthropic (streaming)…`);
      const streamRes = await fetch('https://api.anthropic.com/v1/messages', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'x-api-key': ANTHROPIC_API_KEY,
          'anthropic-version': '2023-06-01',
        },
        body: JSON.stringify(forwardBody),
        signal: AbortSignal.timeout(280000),
      });
      if (!streamRes.ok) {
        const errText = await streamRes.text();
        console.error('[FFF] Anthropic error:', streamRes.status, errText.substring(0, 300));
        let errJson;
        try { errJson = JSON.parse(errText); } catch (e) { errJson = { error: { message: errText.substring(0, 300) } }; }
        return res.status(streamRes.status).json(errJson);
      }
      res.status(200);
      res.setHeader('Content-Type', 'text/event-stream');
      res.setHeader('Cache-Control', 'no-cache');
      res.setHeader('X-Accel-Buffering', 'no');
      res.flushHeaders();
      try {
        for await (const chunk of streamRes.body) res.write(chunk);
      } catch (e) {
        console.error('[FFF] Stream interrupted:', e.message);
        res.write(`event: error\ndata: ${JSON.stringify({ type: 'error', error: { message: 'Stream interrupted: ' + e.message } })}\n\n`);
      }
      console.log('[FFF] Stream done.');
      return res.end();
    }

    // ── Non-streaming path (used by the Thursday Apps Script) ─────────────
    console.log(`[FFF] Calling Anthropic (tools stripped)…`);

    const apiRes = await fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-api-key': ANTHROPIC_API_KEY,
        'anthropic-version': '2023-06-01',
      },
      body: JSON.stringify(forwardBody),
      signal: AbortSignal.timeout(120000),
    });

    const raw = await apiRes.text();
    let data;
    try {
      data = JSON.parse(raw);
    } catch (e) {
      console.error('[FFF] Bad JSON from Anthropic:', raw.substring(0, 300));
      return res.status(500).json({ error: 'Invalid response from Anthropic', raw: raw.substring(0, 500) });
    }

    if (!apiRes.ok) {
      console.error('[FFF] Anthropic error:', apiRes.status, JSON.stringify(data));
      return res.status(apiRes.status).json(data);
    }

    console.log(`[FFF] Done. stop_reason=${data.stop_reason}`);
    return res.status(200).json(data);

  } catch (err) {
    console.error('[FFF] Proxy error:', err);
    if (res.headersSent) return res.end();
    res.status(500).json({ error: 'Proxy request failed', detail: err.message });
  }
});

if (require.main === module) {
  const server = app.listen(PORT, () => {
    console.log(`FFF Proxy running on port ${PORT}`);
  });
  server.timeout = 900000; // 15 min — research runs can be long; heartbeats keep it active
}

module.exports = { runResearch };
