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
  res.json({ status: 'Friday Fraud Facts Proxy — OK', streaming: true, research: true, research_version: 7 });
});

// ── Live research (v2: parallel research, then write) ─────────────────────────
// Stage 1: each category is researched at the same time in its own small run
//          with Anthropic's web search (approved outlets only). Each returns short
//          notes: headline, exact URL, date, key facts. Hard time cap on the stage.
// Stage 2: one run with no tools writes the edition from those notes only.
// Progress events + a heartbeat keep the browser connection alive. The final
// event carries every URL the searches returned so the app can verify footnotes.
const ANTHROPIC_URL = 'https://api.anthropic.com/v1/messages';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const RESEARCH_STAGE_MS = parseInt(process.env.FFF_RESEARCH_STAGE_MS, 10) || 120000;   // stage 1 cap: 2 min
const RESEARCH_CALL_MS = 110000;    // one research run
const WRITE_CALL_MS = 180000;       // stage 2 cap: 3 min

// One abort controller per call, fired by a plain timer or by the stage stop signal
function callSignal(timeoutMs, stopSignal) {
  const c = new AbortController();
  const timer = setTimeout(() => c.abort(new Error('timed out')), timeoutMs);
  if (stopSignal) {
    if (stopSignal.aborted) c.abort(stopSignal.reason);
    else stopSignal.addEventListener('abort', () => c.abort(stopSignal.reason), { once: true });
  }
  return { signal: c.signal, done: () => clearTimeout(timer) };
}
// Reject when the time is up even if the underlying call ignores its abort signal
function withDeadline(promise, ms, label) {
  let t;
  return Promise.race([promise, new Promise((_, reject) => { t = setTimeout(() => reject(new Error(label)), ms); })]).finally(() => clearTimeout(t));
}

async function callAnthropic(body, send, fetchImpl, timeoutMs, stopSignal) {
  for (let attempt = 0; attempt < 3; attempt++) {
    if (stopSignal && stopSignal.aborted) throw new Error('Stopped: time limit reached');
    const cs = callSignal(timeoutMs || 300000, stopSignal);
    let r, raw;
    try {
    r = await fetchImpl(ANTHROPIC_URL, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-api-key': ANTHROPIC_API_KEY,
        'anthropic-version': '2023-06-01',
      },
      body: JSON.stringify(body),
      signal: cs.signal,
    });
    raw = await r.text();
    } finally { cs.done(); }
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
    const wait = Math.min(30, parseInt((r.headers && r.headers.get && r.headers.get('retry-after')) || '0', 10) || 10 * (attempt + 1));
    send('progress', { message: 'The AI service is busy. Retrying in ' + wait + ' sec...' });
    await sleep(wait * 1000);
  }
}

function extractJson(text) {
  const a = text.indexOf('{');
  const b = text.lastIndexOf('}');
  if (a < 0 || b < a) return null;
  const s = text.slice(a, b + 1);
  try { return JSON.parse(s); } catch (e) { }
  try { return JSON.parse(s.replace(/,(\s*[}\]])/g, '$1')); } catch (e) { return null; }
}

// Stream one call (no tools) and report text as it arrives; retries busy errors
async function streamAnthropic(body, onText, send, fetchImpl, timeoutMs) {
  const cs = callSignal(timeoutMs, null);
  try {
  for (let attempt = 0; attempt < 3; attempt++) {
    const r = await fetchImpl(ANTHROPIC_URL, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-api-key': ANTHROPIC_API_KEY,
        'anthropic-version': '2023-06-01',
      },
      body: JSON.stringify(Object.assign({}, body, { stream: true })),
      signal: cs.signal,
    });
    if (!r.ok) {
      const raw = await r.text();
      let msg = 'AI service error (HTTP ' + r.status + ')';
      try { const j = JSON.parse(raw); if (j.error && j.error.message) msg = j.error.message; } catch (e) { }
      const retryable = r.status === 429 || r.status === 529 || r.status >= 500;
      if (!retryable || attempt === 2) { const e = new Error(msg); e.status = r.status; throw e; }
      const wait = Math.min(20, parseInt((r.headers && r.headers.get && r.headers.get('retry-after')) || '0', 10) || 8 * (attempt + 1));
      send('progress', { message: 'The AI service is busy. Retrying in ' + wait + ' sec...' });
      await sleep(wait * 1000);
      continue;
    }
    let buffer = '', text = '', stopReason = null;
    const decoder = new TextDecoder();
    for await (const chunk of r.body) {
      buffer += decoder.decode(chunk, { stream: true });
      let nl;
      while ((nl = buffer.indexOf('\n')) !== -1) {
        const line = buffer.slice(0, nl).trim();
        buffer = buffer.slice(nl + 1);
        if (line.indexOf('data:') !== 0) continue;
        let ev;
        try { ev = JSON.parse(line.slice(5).trim()); } catch (e) { continue; }
        if (ev.type === 'content_block_delta' && ev.delta && ev.delta.type === 'text_delta') {
          text += ev.delta.text;
          onText(text);
        } else if (ev.type === 'message_delta' && ev.delta && ev.delta.stop_reason) {
          stopReason = ev.delta.stop_reason;
        } else if (ev.type === 'error') {
          throw new Error((ev.error && ev.error.message) || 'The AI service reported an error while writing.');
        }
      }
    }
    return { text, stop_reason: stopReason };
  }
  } finally { cs.done(); }
}

function parseAge(v) {
  if (!v) return null;
  const t = Date.parse(v);
  if (!isNaN(t)) return t;
  const m = String(v).match(/(\d+)\s+(minute|hour|day|week|month|year)s?\s+ago/i);
  if (!m) return null;
  const unit = { minute: 6e4, hour: 36e5, day: 864e5, week: 6048e5, month: 2592e6, year: 31536e6 }[m[2].toLowerCase()];
  return Date.now() - parseInt(m[1], 10) * unit;
}

function urlKey(u) {
  try {
    const x = new URL(String(u || '').trim());
    return x.hostname.toLowerCase().replace(/^www\./, '') + x.pathname.replace(/\/+$/, '');
  } catch (e) { return null; }
}

// Research one category; adds everything the searches return to `found`
async function researchCategory(prompt, params, cfg, found, send, fetchImpl, stopSignal) {
  const messages = [{ role: 'user', content: prompt }];
  const blocks = [];
  for (let round = 0; round < 4; round++) {
    const data = await callAnthropic({
      model: cfg.model,
      max_tokens: 2500,
      system: params.research_system,
      messages: messages,
      tools: [cfg.tool],
    }, send, fetchImpl, RESEARCH_CALL_MS, stopSignal);
    const got = Array.isArray(data.content) ? data.content : [];
    blocks.push(...got);
    for (const b of got) {
      if (b.type === 'server_tool_use' && b.input && b.input.query) {
        found.queries.push(b.input.query);
      } else if (b.type === 'web_search_tool_result') {
        if (Array.isArray(b.content)) {
          for (const item of b.content) {
            if (item && item.url) found.results.push({ url: item.url, title: item.title || '', page_age: item.page_age || null });
          }
        } else if (b.content && b.content.error_code) {
          found.search_errors.push(b.content.error_code);
        }
      } else if (b.type === 'text' && Array.isArray(b.citations)) {
        for (const c of b.citations) if (c && c.url) found.citations.push({ url: c.url, title: c.title || '' });
      }
    }
    if (data.stop_reason !== 'pause_turn') break;
    messages.push({ role: 'assistant', content: got });
  }
  let last = -1;
  blocks.forEach((b, i) => { if (b.type === 'server_tool_use' || b.type === 'web_search_tool_result') last = i; });
  const text = blocks.slice(last + 1).filter((b) => b.type === 'text').map((b) => b.text).join('');
  const parsed = extractJson(text);
  return parsed && Array.isArray(parsed.candidates) ? parsed.candidates : [];
}

async function runResearch(params, send, fetchImpl) {
  fetchImpl = fetchImpl || fetch;
  const perCategory = Math.min(5, Math.max(1, parseInt(params.searches_per_category, 10) || 3));
  const tool = { type: 'web_search_20250305', name: 'web_search', max_uses: perCategory, user_location: { type: 'approximate', country: 'US' } };
  if (Array.isArray(params.allowed_domains)) {
    const domains = params.allowed_domains.filter((d) => typeof d === 'string' && /^[a-z0-9.-]+\.[a-z]{2,}(\/[a-z0-9._\/-]*)?$/i.test(d)).slice(0, 60);
    if (domains.length) tool.allowed_domains = domains;
  }
  const categories = (Array.isArray(params.categories) ? params.categories : []).filter((c) => typeof c === 'string' && c.trim()).slice(0, 8);
  if (!categories.length) throw new Error('No research categories were sent.');
  const found = { queries: [], results: [], citations: [], search_errors: [] };
  const timings = {};

  // ── Stage 1: research all categories at once (pass 1), then a broader back-up
  //    pass if fewer than 5 usable stories came back. Each pass has a hard deadline.
  const t1 = Date.now();
  const notes = [];
  const failures = [];
  let failed = 0;
  const cfg = { model: params.research_model || params.model, tool: tool };
  const MIN_STORIES = 3, TARGET_POOL = 5, MAX_AGE_DAYS = 14;

  async function runPass(prompts, system, capMs, label) {
    const stage = new AbortController();
    const deadline = setTimeout(() => stage.abort(new Error('research time limit')), capMs);
    const passParams = Object.assign({}, params, { research_system: system });
    let done = 0;
    await Promise.all(prompts.map(async (p, i) => {
      await sleep(i * 750); // small stagger to avoid a burst
      try {
        let cands;
        for (let tryNo = 0; ; tryNo++) {
          try {
            cands = await withDeadline(researchCategory(p.text, passParams, cfg, found, send, fetchImpl, stage.signal), capMs + 5000, 'research time limit');
            break;
          } catch (e) {
            const m = String(e.message || '');
            if (tryNo >= 2 || stage.signal.aborted) throw e;
            // Fast research model not available -> use the main model
            if ((e.status === 404 || /model/i.test(m)) && cfg.model !== params.model) {
              console.error('[FFF] Research model ' + cfg.model + ' rejected (' + m + '); switching to ' + params.model);
              cfg.model = params.model;
              continue;
            }
            // Domain list rejected (e.g. by organization settings) -> search without it; the app still rejects off-list outlets
            if (e.status === 400 && /domain/i.test(m) && cfg.tool.allowed_domains) {
              const list = cfg.tool.allowed_domains;
              let named = list.filter((d) => m.toLowerCase().indexOf(d.toLowerCase()) !== -1);
              if (!named.length) named = list.filter((d) => d.indexOf('/') !== -1); // entries with a path are the usual suspects
              if (named.length && named.length < list.length) {
                cfg.tool.allowed_domains = list.filter((d) => named.indexOf(d) === -1);
                console.error('[FFF] Outlet list adjusted, removed: ' + named.join(', ') + ' (' + m + ')');
                send('progress', { message: 'Outlet list adjusted for your Anthropic settings (removed ' + named.join(', ') + ')' });
              } else {
                delete cfg.tool.allowed_domains; // last resort: results are still filtered to approved outlets below
                console.error('[FFF] Outlet list rejected (' + m + '); searching without it, filtering results afterwards');
                send('progress', { message: 'Outlet list rejected by your Anthropic settings; filtering results to approved outlets instead' });
              }
              continue;
            }
            throw e;
          }
        }
        cands.slice(0, 4).forEach((c) => notes.push(Object.assign({ category: p.category }, c)));
      } catch (e) {
        failed++;
        failures.push({ status: e.status || null, message: String(e.message || 'error') });
        console.error('[FFF] ' + label + ' search ' + (i + 1) + ' failed: ' + e.message);
        send('progress', { message: label + ' search ' + (i + 1) + ' skipped: ' + String(e.message || 'error').slice(0, 120) });
      }
      done++;
      send('progress', { message: 'Step 1 of 2 \u2014 ' + label + ': ' + done + ' of ' + prompts.length + ' done \u00B7 ' + found.queries.length + ' searches \u00B7 ' + usableNotes().length + ' usable stories' });
    }));
    clearTimeout(deadline);
  }

  // Notes the app will accept: URL really returned by a search, no older than 14 days, one per article
  const approvedList = Array.isArray(params.allowed_domains) ? params.allowed_domains.filter((d) => typeof d === 'string') : [];
  function isApproved(u) {
    if (!approvedList.length) return true;
    try {
      const host = new URL(u).hostname.toLowerCase();
      return approvedList.some((d) => { const h = d.split('/')[0].toLowerCase(); return host === h || host.endsWith('.' + h); });
    } catch (e) { return false; }
  }
  const excluded = {};
  (Array.isArray(params.exclude_urls) ? params.exclude_urls : []).forEach((u) => { const k = urlKey(u); if (k) excluded[k] = true; });
  function usableNotes() {
    const byKey = {};
    found.results.concat(found.citations).forEach((r) => { const k = urlKey(r.url); if (k && (!byKey[k] || (!byKey[k].page_age && r.page_age))) byKey[k] = r; });
    const cutoff = Date.now() - MAX_AGE_DAYS * 864e5;
    const seen = {};
    const out = [];
    notes.forEach((n) => {
      const k = n && n.url && urlKey(n.url);
      const hit = k && byKey[k];
      if (!hit || seen[k] || excluded[k] || !isApproved(hit.url)) return;
      const t = parseAge(hit.page_age);
      if (t && t < cutoff) return;
      seen[k] = true;
      out.push({
        category: n.category,
        headline: hit.title || n.headline || '',
        outlet: n.outlet || '',
        url: hit.url,
        published: hit.page_age || n.published || null,
        facts: Array.isArray(n.facts) ? n.facts.slice(0, 8) : [],
        why_it_matters: n.why_it_matters || '',
      });
    });
    return out;
  }

  send('progress', { message: 'Step 1 of 2 \u2014 Researching all ' + categories.length + ' categories at once (up to 2 min)...' });
  await runPass(categories.map((text, i) => ({ text: text, category: i + 1 })), params.research_system, RESEARCH_STAGE_MS, 'Research');
  let usable = usableNotes();
  let passes = 1;

  if (usable.length < TARGET_POOL && Date.now() - t1 < 150000) {
    passes = 2;
    const fmt = (d) => d.toLocaleDateString('en-US', { month: 'long', day: 'numeric', year: 'numeric', timeZone: 'America/New_York' });
    const today = fmt(new Date()), start = fmt(new Date(Date.now() - MAX_AGE_DAYS * 864e5));
    const backupSystem = 'You are a research assistant for "Friday Fraud Facts", a weekly fraud newsletter for The Home Depot\'s fraud prevention team.\n' +
      'Today is ' + today + '. DATE WINDOW: ' + start + ' through ' + today + '.\n\n' +
      'Use web_search (2-3 searches) to find real news articles published inside the DATE WINDOW that fit the topic you are given. Searches only reach approved outlets.\n\n' +
      'Return ONLY this JSON object and nothing else:\n' +
      '{"candidates":[{"headline":"headline as shown in the search result","outlet":"publication name","url":"exact URL from the search results","published":"publish date as shown","facts":["specific fact from the article"],"why_it_matters":"one line on why a big-box home-improvement retailer\'s fraud team should care"}]}\n\n' +
      'Rules:\n- Up to 4 candidates, newest first. If nothing qualifies, return {"candidates":[]}.\n' +
      '- url must be copied exactly from a search result. Never guess, shorten, or rebuild a URL.\n' +
      '- 3-6 facts per candidate, taken only from the article: names of companies and agencies, dollar amounts, counts, dates, and how the scheme worked.\n' +
      '- Skip anything published before the DATE WINDOW, opinion pieces with no news, and stories outside the US and Canada.\n' +
      '- Write the JSON as soon as you finish searching. No commentary.';
    const backupPrompts = [
      { category: 3, text: 'Find US or Canadian retail and e-commerce fraud news: scams targeting shoppers, gift card fraud, return fraud, organized retail crime, or fraud schemes at retailers.' },
      { category: 5, text: 'Find US or Canadian law enforcement or regulatory actions on fraud, identity theft, scams, or money laundering: DOJ indictments or sentencings, FTC actions, FBI or IC3 alerts, CFPB actions, RCMP or Canadian Anti-Fraud Centre warnings.' },
      { category: 1, text: 'Find US or Canadian news on identity theft, account takeover, phishing, credential theft, or data breaches that expose customer accounts.' },
      { category: 6, text: 'Find US or Canadian news on payment card fraud, card skimming, payment scams, or check fraud.' },
    ];
    send('progress', { message: 'Step 1 of 2 \u2014 Only ' + usable.length + ' usable stories so far; running a broader back-up search (last ' + MAX_AGE_DAYS + ' days)...' });
    await runPass(backupPrompts, backupSystem, 75000, 'Back-up');
    usable = usableNotes();
    if (usable.length < MIN_STORIES && Date.now() - t1 < 200000) {
      passes = 3;
      const extraPrompts = [
        { category: 4, text: 'Find US or Canadian cybersecurity news about scams, fraud campaigns, malware or skimming aimed at online shoppers, retailers, or loyalty and gift card programs.' },
        { category: 5, text: 'Find US or Canadian news about people charged, sentenced, or arrested for fraud, identity theft, or retail theft rings.' },
        { category: 2, text: 'Find news about fraud, scams, theft, or security incidents involving Walmart, Target, Amazon, Costco, Best Buy, Lowe\'s, or other large North American retailers.' },
        { category: 6, text: 'Find US or Canadian news about consumer fraud warnings, scam statistics, or fraud loss reports from the FTC, FBI, CFPB, banks, or card networks.' },
      ];
      send('progress', { message: 'Step 1 of 2 \u2014 Still only ' + usable.length + ' usable stories; running one more search round...' });
      await runPass(extraPrompts, backupSystem, 70000, 'Extra');
      usable = usableNotes();
    }
  }
  timings.research_sec = Math.round((Date.now() - t1) / 1000);
  const verifiedNotes = usable;
  console.log('[FFF] Stage 1: ' + timings.research_sec + 's, ' + passes + ' pass(es), ' + found.queries.length + ' searches, ' + notes.length + ' notes, ' + verifiedNotes.length + ' usable, ' + failed + ' searches failed');
  if (verifiedNotes.length && verifiedNotes.length < MIN_STORIES) {
    throw new Error('Only ' + verifiedNotes.length + ' verified ' + (verifiedNotes.length === 1 ? 'story' : 'stories') + ' from approved outlets turned up in the last ' + MAX_AGE_DAYS + ' days after ' + found.queries.length + ' searches, below the 3-story minimum, so no edition was written. Please try again in a few hours.');
  }
  if (!verifiedNotes.length) {
    if (failures.length && failures.length >= failed && found.queries.length === 0) {
      const top = failures[0];
      const m = top.message;
      let advice = '';
      if (/web search is not enabled|web_search.*(disabled|not enabled)/i.test(m)) advice = ' Web search is turned off for your Anthropic account: sign in at platform.claude.com, open Settings \u2192 Capabilities, turn web search on, then try again.';
      else if (/credit balance|billing|payment/i.test(m)) advice = ' Your Anthropic account needs credits: sign in at platform.claude.com, open Billing, add credits, then try again.';
      else if (top.status === 401 || /api key|authentication|x-api-key/i.test(m)) advice = ' The server\'s Anthropic API key was rejected: check ANTHROPIC_API_KEY in Render \u2192 fff-proxy \u2192 Environment.';
      else if (top.status === 429 || /rate limit/i.test(m)) advice = ' Your Anthropic account hit its rate limit. Wait 2 minutes and try again.';
      throw new Error('Research failed in ' + failures.length + ' searches. The AI service said: "' + m.slice(0, 220) + '".' + advice);
    }
    throw new Error('Live research ran ' + found.queries.length + ' searches but found no qualifying stories from approved outlets in the last ' + MAX_AGE_DAYS + ' days. Please try again later.');
  }

  // ── Stage 2: write the edition from the verified notes only (no tools)
  send('progress', { message: 'Step 2 of 2 \u2014 Writing the edition from ' + verifiedNotes.length + ' verified stories...' });
  const t2 = Date.now();
  const writeUser = String(params.writer_user || '') +
    '\n\nRESEARCH NOTES \u2014 the only material you may use. Gathered from live web searches this week; every url below is verified:\n' +
    JSON.stringify(verifiedNotes, null, 1) +
    '\n\nSTORY COUNT \u2014 this rule overrides every other story-count rule: ' +
    (verifiedNotes.length >= MIN_STORIES
      ? 'write at least ' + MIN_STORIES + ' and at most 5 stories. There are ' + verifiedNotes.length + ' notes above; choose the strongest ' + MIN_STORIES + '-' + Math.min(5, verifiedNotes.length) + ', preferring peer retailers, identity fraud, and the most recent. '
      : 'only ' + verifiedNotes.length + ' notes are available, so write one story per note. ') +
    'Base each story on a different note, and cite that note\'s url as the story\'s source.';
  // Count stories that cite a verified note exactly (the same test the app applies)
  const noteKeys = {};
  verifiedNotes.forEach((n) => { noteKeys[urlKey(n.url)] = true; });
  function verifiedStoryCount(t) {
    const j = extractJson(t || '');
    if (!j || !Array.isArray(j.stories) || !Array.isArray(j.sources)) return 0;
    const good = j.sources.map((src) => !!(src && noteKeys[urlKey(src.article_url)]));
    return j.stories.filter((st) => (Array.isArray(st && st.refs) ? st.refs : []).some((n) => good[parseInt(n, 10) - 1])).length;
  }
  let messages = [{ role: 'user', content: writeUser }];
  let data, text, storyCount = 0;
  for (let attempt = 0; attempt < 2; attempt++) {
    let lastSent = 0;
    data = await streamAnthropic({
      model: params.model,
      max_tokens: Math.min(10000, parseInt(params.max_tokens, 10) || 8000),
      system: params.system,
      messages: messages,
    }, (soFar) => {
      const now = Date.now();
      if (now - lastSent < 1500) return;
      lastSent = now;
      const words = soFar.split(/\s+/).filter(Boolean).length;
      send('progress', { message: 'Step 2 of 2 \u2014 ' + (attempt ? 'Rewriting' : 'Writing') + ' the edition... ' + words + ' words so far' });
    }, send, fetchImpl, WRITE_CALL_MS);
    text = data.text;
    storyCount = verifiedStoryCount(text);
    console.log('[FFF] Draft ' + (attempt + 1) + ': ' + storyCount + ' verified stories');
    if (storyCount >= MIN_STORIES) break;
    if (attempt === 0) {
      send('progress', { message: 'Step 2 of 2 \u2014 Draft had only ' + storyCount + ' verified ' + (storyCount === 1 ? 'story' : 'stories') + '; rewriting to reach at least 3...' });
      messages = [
        { role: 'user', content: writeUser },
        { role: 'assistant', content: text },
        { role: 'user', content: 'Your draft has only ' + storyCount + ' stories whose source article_url exactly matches a note url. Rewrite the complete edition as JSON with at least ' + MIN_STORIES + ' and at most 5 stories. Each story must be based on a different note and cite it: copy that note\'s url exactly into the source\'s article_url and put that source\'s number in the story\'s refs. Return only the JSON.' },
      ];
    }
  }
  if (storyCount < MIN_STORIES) {
    throw new Error('The writer produced only ' + storyCount + ' verified ' + (storyCount === 1 ? 'story' : 'stories') + ' after a rewrite, below the 3-story minimum, so the edition was not delivered. Please hit Generate again.');
  }
  return {
    text,
    stop_reason: data.stop_reason,
    queries: found.queries,
    results: found.results,
    citations: found.citations,
    search_errors: found.search_errors,
    notes: verifiedNotes.length,
    categories_failed: failed,
    timings,
  };
}

app.post('/api/research', async (req, res) => {
  if (!ANTHROPIC_API_KEY) return res.status(500).json({ error: 'API key not configured' });
  res.setTimeout(900000);
  res.status(200);
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders();
  // Watch the RESPONSE for a real disconnect. (The request's own "close" event
  // fires as soon as its body has been read, while the browser is still connected.)
  let open = true;
  res.on('close', () => { open = false; });
  const send = (event, data) => { if (open && !res.writableEnded) res.write('event: ' + event + '\ndata: ' + JSON.stringify(data) + '\n\n'); };
  const heartbeat = setInterval(() => { if (open && !res.writableEnded) res.write(': keep-alive\n\n'); }, 10000);
  const started = Date.now();
  let watchdog;
  try {
    // Safety net: the whole run must finish within 6 minutes, no matter what
    const limit = new Promise((_, reject) => { watchdog = setTimeout(() => reject(new Error('The research run hit the 6\u00BD-minute limit and was stopped. Please try again.')), 395000); });
    const result = await Promise.race([runResearch(req.body || {}, send), limit]);
    console.log('[FFF] Done in ' + Math.round((Date.now() - started) / 1000) + 's (research ' + result.timings.research_sec + 's, writing ' + result.timings.write_sec + 's)');
    send('result', result);
  } catch (err) {
    console.error('[FFF] Research failed after ' + Math.round((Date.now() - started) / 1000) + 's:', err.message);
    send('error', { message: err.message, status: err.status || null });
  } finally {
    clearTimeout(watchdog);
    clearInterval(heartbeat);
    if (!res.writableEnded) res.end();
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
