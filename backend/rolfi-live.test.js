const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createServer } = require('node:http');
const { once } = require('node:events');
const ws = require('ws');
const { WebSocket, WebSocketServer } = ws;
const { startCall, getCall, endCall } = require('./rolfi-call');

async function listen(server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return 'ws://127.0.0.1:' + server.address().port;
}

function packet(socket, message) {
  socket.send(JSON.stringify(message));
}

async function next(socket) {
  const [data] = await once(socket, 'message');
  return JSON.parse(data);
}

test('real relay transports speech and ignores transcripts across hangup, disconnect and upstream error', { timeout: 8000 }, async t => {
  const httpRequests = t.mock.method(globalThis, 'fetch', async () => { throw Error('Unexpected outbound request'); });
  const previousKey = process.env.XAI_API_KEY;
  process.env.XAI_API_KEY = 'local-test-key';
  t.after(() => {
    if (previousKey === undefined) delete process.env.XAI_API_KEY;
    else process.env.XAI_API_KEY = previousKey;
  });
  const origin = 'https://key2drive.de';
  const providerHost = createServer();
  const providerUrl = await listen(providerHost);
  const provider = new WebSocketServer({ server: providerHost });
  const relayHost = createServer();
  const relayUrl = await listen(relayHost);
  t.after(() => {
    for (const peer of provider.clients) peer.terminate();
    provider.close();
    providerHost.close();
    relayHost.close();
  });

  // Only the provider connection is redirected. Both socket handshakes are real.
  class LocalVoiceSocket extends WebSocket {
    constructor(url, options) {
      assert.equal(url, 'wss://api.x.ai/v1/realtime?model=grok-voice-latest');
      super(providerUrl, options);
    }
  }
  const original = ws.WebSocket;
  ws.WebSocket = LocalVoiceSocket;
  let relay;
  try { relay = require('./rolfi-live'); }
  finally { ws.WebSocket = original; }

  relayHost.on('upgrade', (req, socket, head) => {
    relay.upgrade(req, socket, head, new URL(req.url, relayUrl), candidate => candidate === origin);
  });
  for (const ending of ['hangup', 'disconnect', 'upstream-error']) {
    const { id } = startCall(origin);
    const call = getCall(id, origin);
    const connection = once(provider, 'connection');
    const browser = new WebSocket(relayUrl + '/api/rolfi/live?callId=' + id, { origin });
    t.after(() => browser.terminate());
    const [peer] = await connection;
    const configured = await next(peer);
    assert.equal(configured.type, 'session.update');
    assert.equal(configured.session.voice, 'rex');
    assert.equal(configured.session.audio.input.transcription, undefined);
    assert.match(configured.session.instructions, /ausschließlich ein Gespräch zur Unterhaltung/);
    assert.equal(configured.session.tools, undefined);
    const ready = next(browser);
    packet(peer, { type: 'session.updated' });
    assert.equal((await ready).type, 'ready');
    if (ending === 'hangup') {
      const greeting = await next(peer);
      assert.equal(greeting.type, 'response.create');
      assert.match(greeting.response.instructions, /KI-Gesprächspartner/);
      assert.doesNotMatch(greeting.response.instructions, /Notiz|weiterleit/i);
    }

    const receiver = next(peer);
    packet(browser, { type: 'audio', audio: 'AAEAAg==' });
    assert.deepEqual(await receiver, { type: 'input_audio_buffer.append', audio: 'AAEAAg==' });
    const audio = next(browser);
    packet(peer, { type: 'conversation.item.input_audio_transcription.completed', transcript: 'synthetische Rückrufbitte' });
    packet(peer, { type: 'response.audio_transcript.done', transcript: 'synthetischer Text' });
    packet(peer, { type: 'response.audio.delta', response_id: 'answer', item_id: 'item', delta: 'AAEAAg==' });
    assert.equal((await audio).type, 'audio');
    const cancel = next(peer);
    packet(browser, { type: 'interrupt', itemId: 'item', audioEndMs: 0 });
    assert.equal((await cancel).type, 'response.cancel');
    const playedBeforeInterrupt = next(browser);
    packet(peer, { type: 'response.audio.delta', response_id: 'answer', delta: 'AAAA' });
    packet(peer, { type: 'response.done', response: { id: 'answer', status: 'cancelled' } });
    assert.equal((await playedBeforeInterrupt).type, 'response_done');

    const closed = Promise.all([once(browser, 'close'), once(peer, 'close')]);
    if (ending === 'hangup') endCall(call);
    if (ending === 'disconnect') browser.terminate();
    if (ending === 'upstream-error') packet(peer, { type: 'error', error: { message: 'Synthetic error' } });
    await closed;
    assert.equal(call.messages, undefined);
    endCall(call);
    assert.equal(getCall(id, origin), null);
  }
  assert.equal(httpRequests.mock.callCount(), 0);
});
