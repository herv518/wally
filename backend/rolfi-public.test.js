const test = require('node:test');
const assert = require('node:assert/strict');
const { publicFacts } = require('./rolfi-inventory');

test('public vehicle facts and local selection only expose confirmed current listings', async t => {
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  function row(id, make, model) {
    return { id, make, title: make + ' ' + model, source: 'rolf-automobile-live', mileage: 17200,
      price: null, firstRegistration: '04/2022', equipment_text: 'MARKE: ' + make + '\nMODELL: ' + model,
      description: 'Freitext-Testmarker' };
  }
  let vehicles = [row('1','Seat','Ibiza'), row('2','Seat','Leon'), row('3','Opel','Corsa'),
    row('4','VW','Golf'), row('5','VW','Polo')];
  let stale = false;
  const net = t.mock.method(globalThis, 'fetch', async (url, opts) => {
    assert.equal(url, 'https://key2drive.de/api/catalog');
    assert.equal(opts.body, undefined);
    return { ok: true, json: async () => ({ source: 'rolf-automobile-live', stale,
      generated_at: new Date(now).toISOString(), items: vehicles, total: vehicles.length, count: vehicles.length }) };
  });
  const ask = suffix => publicFacts(new URLSearchParams('source=key2drive' + suffix));
  for (const suffix of ['&id=', '&id=x', '&id=1&id=2', '&ansicht=nachricht', '&text=frei', '&id=1&ansicht=fahrzeugliste']) {
    assert.equal((await ask(suffix)).status, 400);
  }
  assert.equal(net.mock.callCount(), 0);
  const [summary, detail, sameMake, general, missing] = await Promise.all(
    ['', '&id=1', '&id=1&ansicht=alternativen', '&ansicht=alternativen', '&id=99'].map(ask));
  assert.deepEqual(summary, { status: 200, body: { source: 'key2drive', stand: new Date(now).toISOString(), anzahl: 5 } });
  assert.equal(detail.body.fahrzeug.modell, 'Ibiza');
  assert.equal(detail.body.fahrzeug.preis_eur, null);
  assert.doesNotMatch(JSON.stringify(detail.body), /Freitext-Testmarker/);
  assert.equal(sameMake.body.auswahl, 'marke');
  assert.equal(sameMake.body.marke, 'Seat');
  assert.deepEqual(sameMake.body.beispiele.map(v => v.fahrzeugnummer), ['2']);
  assert.equal(general.body.beispiele.length, 3);
  assert.equal(general.body.auswahl, 'bestand');
  assert.equal(general.body.marke, null);
  assert.deepEqual(Object.keys(general.body.beispiele[0]).sort(),
    ['fahrzeugnummer','marke','modell','kilometer','erstzulassung'].sort());
  const selection = await ask('&ansicht=fahrzeugliste');
  assert.equal(selection.body.stand, summary.body.stand);
  assert.equal(selection.body.fahrzeuge.length, summary.body.anzahl);
  assert.deepEqual(selection.body.fahrzeuge[0], { fahrzeugnummer: '1', marke: 'Seat', modell: 'Ibiza' });
  assert.doesNotMatch(JSON.stringify(selection.body), /Freitext-Testmarker|mileage|description|url/);
  assert.equal(missing.status, 404);
  assert.equal(net.mock.callCount(), 1);

  now += 60_001;
  vehicles = [vehicles[0], vehicles[2]];
  const others = await ask('&id=1&ansicht=alternativen');
  assert.equal(others.body.auswahl, 'bestand');
  assert.deepEqual(others.body.beispiele.map(v => v.fahrzeugnummer), ['3']);
  assert.equal((await ask('&id=2&ansicht=alternativen')).status, 404);

  now += 60_001;
  vehicles = [row('1','Seat','Ibiza'), row('2','Seat','Ibiza')];
  const similar = (await ask('&ansicht=fahrzeugliste')).body;
  assert.deepEqual(similar.fahrzeuge.map(v => [v.fahrzeugnummer, v.modell]), [['1','Ibiza'], ['2','Ibiza']]);
  now += 60_001;
  vehicles = Array.from({ length: 1001 }, (_, i) => row(String(i + 1), 'Seat', 'Ibiza'));
  assert.equal((await ask('&ansicht=fahrzeugliste')).status, 503);
  now += 60_001;
  stale = true;
  await assert.rejects(ask('&id=1'), /Incomplete public inventory/);
  await assert.rejects(ask('&ansicht=fahrzeugliste'), /Incomplete public inventory/);
});
