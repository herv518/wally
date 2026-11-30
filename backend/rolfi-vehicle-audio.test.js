'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createVehicleAudio, synthesizeRex, sendAudio } = require('./rolfi-vehicle-audio');

const car = { fahrzeugnummer: '20044', marke: 'Seat', modell: 'Ibiza', kilometer: 17800, ps: 95,
  getriebe: 'Schaltgetriebe', kraftstoff:'Benzin', erstzulassung:'04/2022', preis_eur: null,
  grundfarben:['Silber'], kategorie:'Limousine', ausstattung:['Sitzheizung', 'Tempomat', 'USB', 'Elektrische Sitzeinstellung'], freitext:'PRIVATER-MARKER' };
const bytes = Buffer.from('ID3fake-test');
function stock(params) {
  assert.deepEqual([...params.keys()].filter(k => !['id', 'source', 'ansicht'].includes(k)), []);
  if (params.has('id') && params.get('id') !== car.fahrzeugnummer) return { status: 404 };
  if (params.has('ansicht')) return { status: 200, body: { anzahl: 3, beispiele: [
    {marke:'Opel', modell:'Corsa'}, {marke:'VW', modell:'Golf'}] } };
  return { status: 200, body: { anzahl: 3, ...(params.has('id') ? { fahrzeug: {...car} } : {}) } };
}

test('only published vehicle facts and enumerated topics reach the Rex service', async () => {
  const spoken = [];
  const audio = createVehicleAudio({ facts: stock, synthesize: async (text) => { spoken.push(text); return bytes; } });
  for (const [id, option] of [['not-an-id'], ['20044',''], ['20044','Free text'], ['20044','vorstellung'],
    ['bestand','modell'], ['20044','daten/voice'], ['20044','constructor']]) {
    assert.equal((await audio(id, option)).status, 400);
  }
  assert.equal((await audio('99')).status, 404);
  assert.deepEqual(spoken, []);
  const summary = await audio('20044');
  assert.match(summary.text, /Rolfi.+Seat Ibiza.+17\.800 Kilometer.+95 PS.+Schaltgetriebe/);
  assert.doesNotMatch(summary.text, /Euro|PRIVAT/);
  for (const [topic, fragment] of Object.entries({ daten: '95 PS', kilometer: '17.800', leistung: '95 PS',
    preis: 'bestätigten Preis', erstzulassung: 'April 2022', getriebe:'Schaltgetriebe', kraftstoff:'Benzin',
    ausstattung:'Sitzheizung', modell: 'Seat Ibiza', bestand:'3 Fahrzeuge', alternativen: 'Opel Corsa und VW Golf',
    kontakt:'Marco Machado', unbekannt: 'anders formulieren', 'fahrzeug-gewaehlt':'den Seat Ibiza', baujahr:'April 2022',
    farbe:'Silber', kategorie:'Limousine', verbrauch:'kein bestätigter Wert', 'ausstattung-sitzheizung':'Sitzheizung', 'ausstattung-bluetooth':'Ob der Wagen Bluetooth hat' })) {
    const result = await audio('20044', topic);
    assert.ok(result.text.includes(fragment), result.text);
    assert.doesNotMatch(result.text, /PRIVAT|Elektrische Sitzeinstellung/);
  }
  for (const topic of [undefined, 'bestand', 'alternativen', 'kontakt', 'unbekannt']) {
    assert.equal((await audio('bestand', topic)).status, 200);
  }
});

test('greetings and clarifications do not enumerate stock or replace missing answers with a capability list', async () => {
  const audio = createVehicleAudio({facts:stock, synthesize:async () => bytes});
  const offline = createVehicleAudio({facts:async () => { throw Error('offline'); }, synthesize:async () => bytes});
  const expected = {'fahrzeug-fehlt':'Modell oder die Fahrzeugnummer','fahrzeug-mehrdeutig':'mehrere Fahrzeuge',
    'fahrzeug-kein-treffer':'kein Fahrzeug', 'zuhoeren':'ich höre Sie', 'daten-fehlen':'nicht erreichbar',
    'angabe-fehlt':'keine bestätigte Angabe', 'kein-kontakt':'keine Nachricht', 'unbekannt':'anders formulieren'};
  for (const [topic, phrase] of Object.entries(expected)) {
    for (const result of [await offline('bestand',topic), await audio('20044',topic)]) {
      assert.equal(result.status,200);
      assert.ok(result.text.includes(phrase),result.text);
      assert.doesNotMatch(result.text,/wie viele|\b3\b|Beispiele nennen|Kilometerstand, Motorleistung/i);
    }
  }
  assert.match((await offline('bestand')).text,/Zu welchem Auto/);
  assert.equal((await offline('20044','kilometer')).status,503);
  assert.match((await audio('bestand','bestand')).text,/3 Fahrzeuge/);
  assert.equal((await audio('bestand','fahrzeug-gewaehlt')).status,400);
  assert.equal((await audio('bestand','begruessung')).status,400);
  assert.equal((await audio('20044','ausstattung-private-eingabe')).status,400);
});

test('related factory options do not establish an unlisted feature', async () => {
  const different = { ...car, ausstattung:['Navigationsvorbereitung','Einparkhilfe Kamera','Abstandstempomat','Isofix Beifahrersitz','CarPlay'] };
  const audio = createVehicleAudio({facts:()=>({status:200,body:{fahrzeug:different}}), synthesize:async () => bytes});
  assert.match((await audio('20044','ausstattung-navigation')).text, /^Ob der Wagen ein Navigationssystem/);
  assert.match((await audio('20044','ausstattung-rueckfahrkamera')).text,/^Ob der Wagen eine Rückfahrkamera/);
  assert.match((await audio('20044','ausstattung-tempomat')).text,/Ja.+Abstandstempomat/);
  assert.match((await audio('20044','ausstattung-isofix')).text,/Ja.+Isofix Beifahrersitz/);
  assert.match((await audio('20044','ausstattung-carplay')).text,/Ja.+CarPlay/);
});

test('filtered totals use backend-confirmed matching counts; uncertain filters never quote total stock', async () => {
  const requested = [];
  const audio = createVehicleAudio({facts:stock, synthesize:async () => bytes, stockLookup:async (_id, json) => {
    const query = JSON.parse(json);
    requested.push(query);
    return {status:'vollstaendig_geprueft', anzahl_passender_inserate:2};
  }});
  const filters = ['diesel','benzin','elektro','hybrid','plug-in-hybrid','automatik','schaltgetriebe'];
  for (const id of ['20044','bestand']) {
    for (const key of filters) {
      const item = await audio(id, 'bestand-' + key);
      assert.equal(item.status,200);
      assert.match(item.text,/2 Fahrzeuge/);
      assert.doesNotMatch(item.text,/3 Fahrzeuge/);
    }
    const unclear = await audio(id, 'bestand-filter-unbekannt');
    assert.match(unclear.text,/nicht verlässlich bestätigen/);
    assert.doesNotMatch(unclear.text,/\d/);
  }
  assert.deepEqual(requested[3],{aktion:'suche',ausgabe:'anzahl',kraftstoff:'Hybrid'});
  assert.deepEqual(requested[5],{aktion:'suche',ausgabe:'anzahl',getriebe:'Automatik'});
});

test('rechecks stock on every hit, refreshes changed facts, never serves a withdrawn vehicle', async () => {
  let current = {...car};
  let generated = 0;
  const audio = createVehicleAudio({ facts: () => current ? {status:200, body:{fahrzeug:current}} : {status:404},
    synthesize: async () => { generated++; return bytes; } });
  const entries = await Promise.all(Array.from({length:6}, () => audio('20044')));
  assert.ok(entries.every(a => a.audio.equals(bytes)));
  assert.equal(generated, 1);
  current = {...car, kilometer: 28000};
  assert.match((await audio('20044')).text, /28\.000/);
  assert.equal(generated, 2);
  current = null;
  assert.equal((await audio('20044')).status, 404);
});

test('different topics with identical text do not consume another synthesis and budgets cap failure storms', async () => {
  let time = 100000000;
  let amount = 0;
  const facts = params => ({status:200, body:{fahrzeug:{...car, fahrzeugnummer:params.get('id'), kilometer:Number(params.get('id'))}}});
  const audio = createVehicleAudio({ facts, synthesize: async () => { amount++; return bytes; }, now: () => time });
  for (let id = 1; id <= 160; id++) assert.equal((await audio(String(id),'kilometer')).status, 200);
  assert.equal((await audio('161','kilometer')).status, 429);
  assert.equal((await audio('1','kilometer')).status, 200);
  time += 86_400_000;
  assert.equal((await audio('161','kilometer')).status, 200);
  assert.equal(amount, 161);

  let release;
  const hold = new Promise(resolve => { release = resolve; });
  let running = 0;
  const slow = createVehicleAudio({ facts, synthesize: async () => { running++; await hold; return bytes; } });
  const active = ['1','2','3','4'].map(id => slow(id));
  await new Promise(resolve => setImmediate(resolve));
  assert.equal((await slow('5')).status, 429);
  const duplicate = slow('1');
  release();
  await Promise.all([...active, duplicate]);
  assert.equal(running, 4);
  let failures = 0;
  const failing = createVehicleAudio({facts, now:() => time, synthesize:async () => { failures++; throw Error(); }});
  assert.equal((await failing('1')).status, 503);
  assert.equal((await failing('1')).status, 503);
  assert.equal(failures, 1);
});

test('provider receives fixed German Rex settings and size-limited MP3 data only', async t => {
  const saved = process.env.XAI_API_KEY;
  process.env.XAI_API_KEY = 'local-test-key';
  t.after(() => { if (saved === undefined) delete process.env.XAI_API_KEY; else process.env.XAI_API_KEY = saved; });
  let body = bytes;
  const transport = t.mock.method(globalThis, 'fetch', async (url, options) => {
    assert.equal(url, 'https://api.x.ai/v1/tts');
    assert.equal(options.headers.Authorization, 'Bearer local-test-key');
    assert.deepEqual(JSON.parse(options.body), {text:'Der Wagen hat 95 PS.', voice_id:'rex', language:'de',
      text_normalization:true, output_format:{codec:'mp3',sample_rate:24000,bit_rate:64000} });
    assert.equal(options.redirect, 'error');
    assert.ok(options.signal instanceof AbortSignal);
    return new Response(body, {headers:{'content-type':'audio/mpeg'}});
  });
  assert.deepEqual(await synthesizeRex('Der Wagen hat 95 PS.'), bytes);
  body = Buffer.alloc(192001);
  await assert.rejects(synthesizeRex('Der Wagen hat 95 PS.'), /zu groß/);
  body = 'not an MP3';
  await assert.rejects(synthesizeRex('Der Wagen hat 95 PS.'), /Kein MP3/);
  await assert.rejects(synthesizeRex('a'.repeat(281)));
  assert.equal(transport.mock.callCount(), 3);
});

test('mobile media byte ranges return playable ranges and a recoverable transcript header', () => {
  const entry = {audio:bytes, text:'95 PS, fünf Türen.'};
  for (const [range, code, expected] of [[null,200,bytes],['bytes=0-1',206,bytes.subarray(0,2)],
    ['bytes=2-',206,bytes.subarray(2)],['bytes=-3',206,bytes.subarray(-3)],['bytes=60-61',416],['bytes=-0',416]]) {
    let result, headers;
    sendAudio({headers:{range}}, {writeHead(status,h){ assert.equal(status,code); headers=h; },end(b){result=b;}},
      entry, {'Access-Control-Allow-Origin':'https://key2drive.de'});
    assert.equal(decodeURIComponent(headers['X-Rolfi-Text']),entry.text);
    assert.equal(headers['Access-Control-Allow-Origin'],'https://key2drive.de');
    assert.deepEqual(result,expected);
  }
});
