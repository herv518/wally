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
  const httpRequests = t.mock.method(globalThis, 'fetch', async target => {
    assert.equal(target, 'https://key2drive.de/api/catalog');
    return { ok: true, json: async () => ({ source: 'rolf-automobile-live', stale: false, count: 1, total: 1,
      generated_at: new Date().toISOString(), items: [{source:'rolf-automobile-live', id:'20044', fuel:'Diesel', make:'Seat', title:'Seat Ibiza / Style', equipment_text:'MARKE: Seat\nMODELL: Ibiza'}] }) };
  });
  const previousFlag = process.env.ROLFI_INVENTORY_ENABLED;
  process.env.ROLFI_INVENTORY_ENABLED = 'true';
  t.after(() => { if (previousFlag === undefined) delete process.env.ROLFI_INVENTORY_ENABLED; else process.env.ROLFI_INVENTORY_ENABLED = previousFlag; });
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
  for (const ending of ['hangup', 'disconnect', 'upstream-error', 'inventory']) {
    const stock = ending === 'inventory';
    const { id } = startCall(origin, stock ? {mode:'inventory', currentVehicleId:'20044'} : undefined);
    const call = getCall(id, origin);
    const connection = once(provider, 'connection');
    const browser = new WebSocket(relayUrl + '/api/rolfi/live?callId=' + id, { origin });
    t.after(() => browser.terminate());
    const [peer] = await connection;
    const configured = await next(peer);
    assert.equal(configured.type, 'session.update');
    assert.equal(configured.session.voice, 'rex');
    assert.equal(configured.session.audio.input.transcription, undefined);
    if (stock) {
      assert.equal(configured.session.tools.length,1);
      assert.equal(configured.session.tools[0].name,'fahrzeugbestand');
    } else {
      assert.match(configured.session.instructions, /ausschließlich ein Gespräch zur Unterhaltung/);
      assert.equal(configured.session.tools, undefined);
    }
    const ready = next(browser);
    packet(peer, { type: 'session.updated' });
    assert.equal((await ready).type, 'ready');
    if (ending === 'hangup' || stock) {
      const greeting = await next(peer);
      assert.equal(greeting.type, 'response.create');
      assert.match(greeting.response.instructions, /KI-Gesprächspartner/);
      assert.doesNotMatch(greeting.response.instructions, /Notiz|weiterleit/i);
    }

    if (stock) {
      // Both function outputs must precede exactly one continuation, including when
      // arguments were already delivered independently of the completed response.
      const outputs = [];
      const finished = new Promise(resolve => {
        peer.on('message', raw => {
          const item = JSON.parse(raw);
          if (item.type === 'conversation.item.create') outputs.push(item.item);
          if (item.type === 'response.create') resolve();
        });
      });
      packet(peer,{type:'response.created',response:{id:'tools'}});
      packet(peer,{type:'response.function_call_arguments.done',response_id:'tools',call_id:'1',arguments:'{"aktion":"qr"}'});
      packet(peer,{type:'response.done',response:{id:'tools',status:'completed',output:[
        {type:'function_call',name:'fahrzeugbestand',call_id:'1',arguments:'{"aktion":"qr"}'},
        {type:'function_call',name:'fahrzeugbestand',call_id:'2',arguments:'{"aktion":"suche","ausgabe":"anzahl","kraftstoff":"Diesel"}'}
      ]}});
      await finished;
      assert.equal(outputs.length,2);
      assert.equal(JSON.parse(outputs.find(i=>i.call_id==='1').output).fahrzeug.modell,'Ibiza');
      assert.equal(JSON.parse(outputs.find(i=>i.call_id==='2').output).anzahl_passender_inserate,1);

      async function ask(responseId, args) {
        const packets = [];
        const received = new Promise(resolve => {
          function capture(raw) {
            const message = JSON.parse(raw);
            packets.push(message);
            if (message.type === 'response.create') {
              peer.off('message', capture);
              resolve();
            }
          }
          peer.on('message', capture);
        });
        packet(peer, { type: 'response.created', response: { id: responseId } });
        packet(peer, { type: 'response.done', response: {
          id: responseId, status: 'completed', output: [
            { type: 'function_call', name: 'fahrzeugbestand', call_id: responseId, arguments: JSON.stringify(args) }
          ]
        } });
        await received;
        return { result: JSON.parse(packets[0].item.output), next: packets[1] };
      }
      const unclear = await ask('which-vehicles', { aktion: 'qr', ausgabe: 'anzahl' });
      assert.equal(unclear.result.status, 'zaehlumfang_unklar');
      assert.match(unclear.next.response.instructions, /Welche Fahrzeuge meinen Sie/);
      const totalArgs = { aktion: 'suche', ausgabe: 'anzahl', ausdruecklich_gesamter_bestand: true };
      const prematureRetry = await ask('premature-total', totalArgs);
      assert.equal(prematureRetry.result.status, 'zaehlumfang_unklar');
      const started = next(browser);
      packet(peer, { type: 'input_audio_buffer.speech_started' });
      await started;
      const stopped = next(browser);
      packet(peer, { type: 'input_audio_buffer.speech_stopped' });
      await stopped;
      const afterCustomer = await ask('explicit-total', totalArgs);
      assert.equal(afterCustomer.result.anzahl_passender_inserate, 1);
      assert.equal(afterCustomer.next.response, undefined);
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
    if (ending === 'hangup' || stock) endCall(call);
    if (ending === 'disconnect') browser.terminate();
    if (ending === 'upstream-error') packet(peer, { type: 'error', error: { message: 'Synthetic error' } });
    await closed;
    assert.equal(call.messages, undefined);
    endCall(call);
    assert.equal(getCall(id, origin), null);
  }
  assert.equal(httpRequests.mock.callCount(), 1);
});
