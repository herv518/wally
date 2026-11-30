'use strict';

const { randomUUID } = require('node:crypto');
const { WebSocket, WebSocketServer } = require('ws');
const calls = require('./rolfi-call');

const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024, perMessageDeflate: false });
const live = new WeakMap();
const url = 'wss://api.x.ai/v1/realtime?model=grok-voice-latest';
const inputBytesPerMs = 32;
const outputBytesPerMs = 48;
const burstBytes = 2 * 1000 * inputBytesPerMs;
const backpressureLimit = 2 * 1024 * 1024;
const vadTail = Buffer.alloc(800 * inputBytesPerMs).toString('base64');

function endCall(call) {
  call.liveEnded = true;
  return live.get(call)?.drain();
}

function upgrade(req, socket, head, url, originAllowed) {
  const origin = String(req.headers.origin || '').trim();
  const call = origin && originAllowed(origin) && calls.getCall(url.searchParams.get('callId'), origin);
  const key = process.env.XAI_API_KEY;
  let status;
  if (!call || call.finish || call.liveEnded) status = '403 Forbidden';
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
  const instructions = calls.consultationInstructions(call, call.vehicleId, false);
  const responses = new Map();
  let current;
  let ready = false;
  let closed = false;
  let draining = false;
  let userSpeaking = false;
  let awaitingTranscript = false;
  let currentUserId;
  let lastFinalUserId;
  let earlySpeechMs = 0;
  let greetingDeadline = 0;
  let credit = burstBytes;
  let creditedAt = Date.now();
  let lastControl = 0;
  let greetTimer;
  let drainTimer;
  let resolveClosed;
  const untilClosed = new Promise(resolve => { resolveClosed = resolve; });
  const startupTimer = setTimeout(() => fail('voice_unavailable', 'Der Sprachdienst antwortet gerade nicht.', true), 10500);
  const leaseTimer = setTimeout(() => fail('call_expired', 'Dieses Gespräch ist abgelaufen.', false), Math.max(1, call.expiresAt - Date.now()));
  live.set(call, { drain });

  function send(socket, value) {
    if (closed || socket.readyState !== WebSocket.OPEN) return;
    if (socket.bufferedAmount > backpressureLimit) {
      close(1013);
      return;
    }
    socket.send(JSON.stringify(value));
  }

  function storeAnswer(item) {
    if (!item?.transcript || !item.audioBytes) return;
    const content = calls.cleanConsultationReply(item.transcript);
    calls.addMessage(call, 'assistant', content, item.id);
    if (item.interrupted) {
      const saved = call.messages.find(message => message.role === 'assistant' && message.turnId === item.id);
      if (saved) saved.interrupted = true;
    }
  }

  function close(code = 1000) {
    if (closed) return;
    closed = true;
    clearTimeout(greetTimer);
    clearTimeout(startupTimer);
    clearTimeout(leaseTimer);
    clearTimeout(drainTimer);
    live.delete(call);
    if (current && !current.done) {
      current.interrupted = true;
      storeAnswer(current);
    }
    if (client.readyState === WebSocket.OPEN) client.close(code);
    if (upstream.readyState === WebSocket.CONNECTING) upstream.terminate();
    else if (upstream.readyState === WebSocket.OPEN) upstream.close();
    resolveClosed();
  }

  function fail(code, message, retryable) {
    if (closed) return;
    send(client, { type: 'error', code, message, retryable });
    close(retryable ? 1011 : 1008);
  }

  function drain() {
    if (closed || draining) return untilClosed;
    draining = true;
    clearTimeout(greetTimer);
    // A caller can hang up on the last digit. Stop forwarding immediately and
    // let Grok finalize already captured input before the single mail is made.
    if (ready && upstream.readyState === WebSocket.OPEN && awaitingTranscript) {
      send(upstream, { type: 'input_audio_buffer.append', audio: vadTail });
      drainTimer = setTimeout(() => close(), 1600);
    } else close();
    return untilClosed;
  }

  function responseFor(event) {
    const id = event.response_id || event.response?.id || current?.id || randomUUID();
    let item = responses.get(id);
    if (!item) {
      item = { id, itemId: '', index: 0, audioBytes: 0, transcript: '', done: false, interrupted: false, truncated: false };
      responses.set(id, item);
      if (responses.size > 8) responses.delete(responses.keys().next().value);
    }
    if (event.item_id || event.item?.id) item.itemId = event.item_id || event.item.id;
    if (Number.isInteger(event.content_index)) item.index = event.content_index;
    return item;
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
    storeAnswer(item);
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
    if (closed || draining || call.liveGreeted || userSpeaking || current) return;
    call.liveGreeted = true;
    send(upstream, { type: 'response.create', response: {
      instructions: 'Sprich zur Begrüßung genau diese beiden Sätze und warte dann still: „Hallo, hier ist Rolfi, der KI-Berater von Rolf Automobile. Ihr Anliegen gebe ich als kurze Notiz ans Team weiter.“'
    } });
  }

  client.on('error', () => { void drain(); });
  client.on('close', () => { void drain(); });
  client.on('message', (raw, binary) => {
    if (closed || draining || !ready) return;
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
  upstream.on('open', async () => {
    try {
      const role = await instructions;
      if (closed || draining) return;
      send(upstream, { type: 'session.update', session: {
        voice: 'rex', instructions: role, reasoning: { effort: 'none' },
        replace: { 'Das Wort ist an Ihnen': ' ', 'Das Wort liegt bei Ihnen': ' ' },
        turn_detection: { type: 'server_vad', threshold: 0.5, prefix_padding_ms: 300, silence_duration_ms: 570 },
        audio: {
          input: { format: { type: 'audio/pcm', rate: 16000 }, transcription: { model: 'grok-transcribe', language_hint: 'de' } },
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
    if (type === 'conversation.item.input_audio_transcription.completed') {
      const text = String(event.transcript || '').trim();
      const id = event.item_id || currentUserId || randomUUID();
      // Grok also names cumulative partials "completed", with status
      // "in_progress". The final event omits status or says "completed".
      const final = !event.status || event.status === 'completed';
      if (lastFinalUserId === id) return;
      calls.upsertUserTranscript(call, text, id, final);
      if (final) {
        lastFinalUserId = id;
        if (!currentUserId || currentUserId === id) awaitingTranscript = false;
        if (text && !draining) send(client, { type: 'user_transcript', text, itemId: id });
        if (draining && !awaitingTranscript) close();
      }
      return;
    }
    if (draining) return;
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
      awaitingTranscript = true;
      currentUserId = event.item_id;
      if (current && !current.done) { current.interrupted = true; storeAnswer(current); }
      send(client, { type: 'speech_started', responseId: current?.id || '', itemId: current?.itemId || '' });
      return;
    }
    if (type === 'input_audio_buffer.speech_stopped') {
      userSpeaking = false;
      send(client, { type: 'speech_stopped' });
      return;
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
    if (type === 'response.audio_transcript.delta' || type === 'response.output_audio_transcript.delta') {
      const item = responseFor(event);
      if (!item.interrupted && typeof event.delta === 'string') item.transcript = (item.transcript + event.delta).slice(0, 4000);
      return;
    }
    if (type === 'response.audio_transcript.done' || type === 'response.output_audio_transcript.done') {
      const item = responseFor(event);
      if (!item.interrupted && event.transcript) item.transcript = String(event.transcript).slice(0, 4000);
      return;
    }
    if (type === 'response.done') {
      const item = responseFor(event);
      item.done = true;
      const status = event.response?.status;
      if (status === 'failed') return fail('voice_unavailable', 'Rolfis Sprachantwort wurde unterbrochen.', true);
      if (status && status !== 'completed') item.interrupted = true;
      if (!item.transcript && !item.interrupted) {
        const parts = (event.response?.output || []).flatMap(entry => entry.content || []);
        item.transcript = parts.map(part => part.transcript || '').join(' ').trim().slice(0, 4000);
      }
      storeAnswer(item);
      const text = calls.cleanConsultationReply(item.transcript);
      if (text && !item.interrupted) send(client, { type: 'assistant_transcript', text, responseId: item.id, itemId: item.itemId });
      send(client, { type: 'response_done', responseId: item.id });
    }
  });
}

module.exports = { upgrade, endCall };
