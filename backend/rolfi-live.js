'use strict';

const { randomUUID } = require('node:crypto');
const { WebSocket, WebSocketServer } = require('ws');
const calls = require('./rolfi-call');
const inventory = require('./rolfi-inventory');
const notes = require('./rolfi-note');

const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024, perMessageDeflate: false });
const live = new WeakSet();
const url = 'wss://api.x.ai/v1/realtime?model=grok-voice-latest';
const inputBytesPerMs = 32;
const outputBytesPerMs = 48;
const burstBytes = 2 * 1000 * inputBytesPerMs;
const backpressureLimit = 2 * 1024 * 1024;

function upgrade(req, socket, head, url, originAllowed) {
  const origin = String(req.headers.origin || '').trim();
  const call = origin && originAllowed(origin) && calls.getCall(url.searchParams.get('callId'), origin);
  const key = process.env.XAI_API_KEY;
  let status;
  if (call?.mode !== 'inventory') status = '403 Forbidden';
  else if (live.has(call)) status = '409 Conflict';
  else if (!key) status = '503 Service Unavailable';
  if (status) {
    socket.end('HTTP/1.1 ' + status + '\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
    return;
  }
  wss.handleUpgrade(req, socket, head, client => connect(call, client, key));
}

function connect(call, client, key) {
  const upstream = new WebSocket(url, {
    headers: { Authorization: 'Bearer ' + key },
    handshakeTimeout: 7000,
    perMessageDeflate: false
  });
  const responses = new Map();
  const requests = new Map();
  let customerTurn = 0;
  let clarificationTurn;
  let current;
  let ready = false;
  let closed = false;
  let userSpeaking = false;
  let earlySpeechMs = 0;
  let greetingDeadline = 0;
  let credit = burstBytes;
  let creditedAt = Date.now();
  let lastControl = 0;
  let greetTimer;
  const startupTimer = setTimeout(() => fail('voice_unavailable', 'Der Sprachdienst antwortet gerade nicht.', true), 10500);
  call.lifetime.signal.addEventListener('abort', onEnd, { once: true });
  live.add(call);

  function send(socket, value) {
    if (closed || socket.readyState !== WebSocket.OPEN) return;
    if (socket.bufferedAmount > backpressureLimit) {
      close(1013);
      return;
    }
    socket.send(JSON.stringify(value));
  }

  function onEnd() {
    if (Date.now() >= call.expiresAt) fail('call_expired', 'Dieses Gespräch ist abgelaufen.', false);
    else close();
  }

  function close(code = 1000) {
    if (closed) return;
    closed = true;
    clearTimeout(greetTimer);
    clearTimeout(startupTimer);
    requests.clear();
    call.lifetime.signal.removeEventListener('abort', onEnd);
    live.delete(call);
    if (client.readyState === WebSocket.OPEN) client.close(code);
    if (upstream.readyState === WebSocket.CONNECTING) upstream.terminate();
    else if (upstream.readyState === WebSocket.OPEN) upstream.close();
  }

  function fail(code, message, retryable) {
    if (closed) return;
    send(client, { type: 'error', code, message, retryable });
    close(retryable ? 1011 : 1008);
  }

  function responseFor(event) {
    const id = event.response_id || event.response?.id || current?.id || randomUUID();
    let item = responses.get(id);
    if (!item) {
      item = { id, turn: customerTurn, itemId: '', index: 0, audioBytes: 0, done: false, interrupted: false, truncated: false };
      responses.set(id, item);
      if (responses.size > 8) responses.delete(responses.keys().next().value);
    }
    if (event.item_id || event.item?.id) item.itemId = event.item_id || event.item.id;
    if (Number.isInteger(event.content_index)) item.index = event.content_index;
    return item;
  }

  // All tools in a response must finish before the voice model continues.
  async function completeToolTurn(event) {
    const response = event.response;
    const voiceResponse = responseFor(event);
    if (voiceResponse.done) return;
    voiceResponse.done = true;
    const batch = requests.get(response.id) || new Map();
    requests.delete(response.id);
    for (const item of response.output || []) {
      if (item.type !== 'function_call' || !item.call_id) continue;
      const earlier = batch.get(item.call_id);
      batch.set(item.call_id, {
        call_id: item.call_id, name: item.name || earlier?.name, arguments: item.arguments || earlier?.arguments
      });
    }
    if (!batch.size) return;
    const isCurrent = () => !closed && !userSpeaking && !voiceResponse.interrupted && voiceResponse.turn === customerTurn;
    const results = await Promise.all([...batch.values()].map(async item => {
      let result = { status: 'abgebrochen' };
      if (item.name === inventory.tool.name && response.status === 'completed') {
        result = clarificationTurn === voiceResponse.turn
          ? inventory.clarifyScope
          : await inventory.lookup(call.vehicleId, item.arguments);
      } else if (item.name === notes.tool.name && response.status === 'completed' && isCurrent()) {
        const draft = await notes.propose(call, item.arguments, isCurrent);
        if (draft) {
          send(client, { type: 'note_draft', draft });
          result = { status: 'entwurf_im_browser' };
        }
      }
      return { callId: item.call_id, result };
    }));
    const needsClarification = results.some(({ result }) => result.status === inventory.clarifyScope.status);
    if (needsClarification && voiceResponse.turn === customerTurn) clarificationTurn = customerTurn;
    for (const { callId, result } of results) {
      // Other tool calls in this same turn cannot turn an ambiguous reference into a fleet total.
      const output = needsClarification ? inventory.clarifyScope : result;
      send(upstream, { type: 'conversation.item.create', item: {
        type: 'function_call_output', call_id: callId, output: JSON.stringify(output)
      } });
    }
    if (response.status === 'completed' && isCurrent()) {
      const message = { type: 'response.create' };
      if (needsClarification) message.response = {
        instructions: 'Fragen Sie nur „Welche Fahrzeuge meinen Sie?“ und warten Sie auf die Antwort. Raten Sie weder Gesamtbestand noch Marke, Modell oder Antrieb. Kein weiteres Werkzeug aufrufen.'
      };
      send(upstream, message);
    }
  }

  function interrupt(message) {
    const item = message.itemId
      ? [...responses.values()].find(answer => answer.itemId === message.itemId)
      : current;
    if (!item || (item !== current && !message.itemId)) return;
    const received = Math.floor(item.audioBytes / outputBytesPerMs);
    const played = Number.isFinite(message.audioEndMs) ? Math.max(0, Math.min(received, Math.floor(message.audioEndMs))) : 0;
    if (item.done && played >= received) return;
    item.interrupted = true;
    if (item === current && !item.done && !userSpeaking && !item.cancelSent) {
      item.cancelSent = true;
      send(upstream, { type: 'response.cancel', event_id: 'cancel-' + item.id, response_id: item.id });
    }
    if (!item.truncated && item.itemId && item.audioBytes) {
      item.truncated = true;
      send(upstream, { type: 'conversation.item.truncate', event_id: 'truncate-' + item.id, item_id: item.itemId, content_index: item.index, audio_end_ms: played });
    }
  }

  function greet() {
    if (closed || call.liveGreeted || userSpeaking || current) return;
    call.liveGreeted = true;
    send(upstream, { type: 'response.create', response: {
      instructions: 'Begrüßen Sie Ihr Gegenüber genau einmal kurz als Rolfi, den KI-Fahrzeugberater von Rolf Automobile. Bieten Sie Fragen zu den Autos an und warten Sie. Zur allgemeinen Begrüßung kein Werkzeug aufrufen.'
    } });
  }

  client.on('error', () => close(1011));
  client.on('close', () => close());
  client.on('message', (raw, binary) => {
    if (closed || !ready) return;
    let message;
    try { if (!binary) message = JSON.parse(raw); } catch {}
    if (!message || typeof message !== 'object') return fail('bad_input', 'Ungültige Sprachdaten.', false);
    if (message.type === 'greet') return; // The relay owns the single greeting.
    if (message.type === 'interrupt') {
      if (Date.now() - lastControl >= 60) interrupt(message);
      lastControl = Date.now();
      return;
    }
    const pcm = message.audio;
    if (message.type !== 'audio' || typeof pcm !== 'string' || !pcm.length || pcm.length > 43000 ||
        pcm.length % 4 || !/^[A-Za-z0-9+/]+={0,2}$/.test(pcm)) return fail('bad_input', 'Ungültige Sprachdaten.', false);
    const bytes = Buffer.byteLength(pcm, 'base64');
    const now = Date.now();
    credit = Math.min(burstBytes, credit + (now - creditedAt) * inputBytesPerMs) - Math.max(160, bytes);
    creditedAt = now;
    if (bytes % 2 || !bytes || bytes > 32000 || credit < 0) return fail('bad_audio_rate', 'Ungültiger Audiostrom.', false);
    if (!call.liveGreeted && now < greetingDeadline) {
      // The first microphone frames can arrive before Grok's speech_started.
      // Defer the greeting if the caller is already speaking, while allowing
      // a noisy room to delay it only briefly.
      const samples = Buffer.from(pcm, 'base64');
      let power = 0;
      for (let i = 0; i < bytes; i += 2) power += (samples.readInt16LE(i) / 32768) ** 2;
      earlySpeechMs = power / (bytes / 2) > 0.0003 ? earlySpeechMs + bytes / inputBytesPerMs : 0;
      if (earlySpeechMs >= 55) {
        clearTimeout(greetTimer);
        greetTimer = setTimeout(greet, Math.min(700, greetingDeadline - now));
      }
    }
    send(upstream, { type: 'input_audio_buffer.append', audio: pcm });
  });

  upstream.on('error', () => fail('voice_unavailable', 'Die Sprachverbindung wurde unterbrochen.', true));
  upstream.on('close', () => fail('voice_closed', 'Die Sprachverbindung wurde geschlossen.', true));
  upstream.on('open', () => {
    try {
      if (closed) return;
      const instructions = call.noteReview
        ? calls.VEHICLE_INSTRUCTIONS + '\n' +
          'Nur Fahrzeugmerkmale als Argumente der Bestandssuche verwenden. Keine persönlichen Angaben wiederholen. ' + notes.instructions
        : calls.INVENTORY_INSTRUCTIONS;
      send(upstream, { type: 'session.update', session: {
        voice: 'rex', instructions, tools: call.noteReview ? [inventory.tool, notes.tool] : [inventory.tool],
        reasoning: { effort: 'none' },
        replace: { 'Das Wort ist an Ihnen': ' ', 'Das Wort liegt bei Ihnen': ' ' },
        turn_detection: { type: 'server_vad', threshold: 0.5, prefix_padding_ms: 300, silence_duration_ms: 570 },
        audio: {
          input: { format: { type: 'audio/pcm', rate: 16000 } },
          output: { format: { type: 'audio/pcm', rate: 24000 } }
        }
      } });
    } catch { fail('voice_unavailable', 'Rolfi konnte das Gespräch nicht starten.', true); }
  });
  upstream.on('message', raw => {
    if (closed) return;
    let event;
    try { event = JSON.parse(raw); } catch { return; }
    const type = event?.type;
    if (type === 'error') {
      // A VAD cancellation can win the race against the explicit button.
      if (ready && (/^(cancel|truncate)-/.test(event.error?.event_id || '') ||
          /(?:no (?:active|ongoing) response|no response (?:is )?active|already (?:cancelled|canceled|completed))/i.test(event.error?.message || ''))) return;
      fail('voice_unavailable', 'Die Sprachverbindung wurde unterbrochen.', true);
      return;
    }
    if (type === 'session.updated') {
      if (!ready) {
        clearTimeout(startupTimer);
        ready = true;
        send(client, { type: 'ready' });
        if (!call.liveGreeted) {
          greetingDeadline = Date.now() + 1200;
          greetTimer = setTimeout(greet, 320);
        }
      }
      return;
    }
    if (!ready) return;
    if (type === 'input_audio_buffer.speech_started') {
      clearTimeout(greetTimer);
      call.liveGreeted = true;
      userSpeaking = true;
      customerTurn++;
      if (current && !current.done) current.interrupted = true;
      send(client, { type: 'speech_started', responseId: current?.id || '', itemId: current?.itemId || '' });
      return;
    }
    if (type === 'input_audio_buffer.speech_stopped') {
      userSpeaking = false;
      send(client, { type: 'speech_stopped' });
      return;
    }
    if (call.mode === 'inventory') {
      if (type === 'response.function_call_arguments.done' && event.response_id && event.call_id) {
        if (!requests.has(event.response_id)) requests.set(event.response_id, new Map());
        requests.get(event.response_id).set(event.call_id, {
          call_id: event.call_id, name: event.name, arguments: event.arguments
        });
        return;
      }
      if (type === 'response.done' && event.response &&
          (requests.has(event.response.id) || event.response.output?.some(item => item.type === 'function_call'))) {
        void completeToolTurn(event).catch(() => fail('lookup_failed', 'Die Fahrzeugauskunft ist gerade nicht erreichbar.', true));
        return;
      }
      if (type === 'response.output_item.added' && event.item?.type === 'function_call') return;
    }
    if (type === 'response.created' || type === 'response.output_item.added') {
      current = responseFor(event);
      // speech_started can arrive before the greeting's response.created.
      if (userSpeaking) current.interrupted = true;
      return;
    }
    if (type === 'response.audio.delta' || type === 'response.output_audio.delta') {
      const item = responseFor(event);
      if (item.interrupted || item.done || userSpeaking || typeof event.delta !== 'string') return;
      current = item;
      item.audioBytes += Buffer.byteLength(event.delta, 'base64');
      send(client, { type: 'audio', audio: event.delta, responseId: item.id, itemId: item.itemId });
      return;
    }
    if (type === 'response.done') {
      const item = responseFor(event);
      item.done = true;
      const status = event.response?.status;
      if (status === 'failed') return fail('voice_unavailable', 'Rolfis Sprachantwort wurde unterbrochen.', true);
      if (status && status !== 'completed') item.interrupted = true;
      send(client, { type: 'response_done', responseId: item.id });
    }
  });
}

module.exports = { upgrade };
