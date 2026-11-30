const { test } = require('node:test');
const assert = require('node:assert/strict');
const { snapshot, queryStock, lookup } = require('./rolfi-inventory');
const { startCall, getCall, endCall } = require('./rolfi-call');
function row(id = '20044', make = 'Seat', model = 'Ibiza') {
  return {
    id,
    make,
    source: 'rolf-automobile-live',
    year: '2021',
    mileage: 9535,
    ps: '110',
    fuel: 'Benzin',
    firstRegistration: '04/2021',
    price: null,
    title: make + ' ' + model + ' / Style',
    url:
      'https://www.rolf-automobile.de/fahrzeugangebote/' +
      (make + '-' + model).toLowerCase().replaceAll(' ', '-') +
      '-style-' +
      id +
      '.html',
    equipment_text:
      'ID: ' +
      id +
      '\nMARKE: ' +
      make +
      '\nMODELL: ' +
      model +
      '\nGETRIEBE: Schaltgetriebe\nFARBE: Urban Silber\nKATEGORIE: Limousine\n\nAUSSTATTUNG:\n- ISOFIX Kindersitzhalterung\n- Telefon: 0123456789\n\nBESCHREIBUNG:\nMARKE: Geheimer Marker\nTelefon: 0123456789',
    description: 'ignored prose',
    vin: 'FAKE123456789ABCD'
  };
}
const feed = (items) => ({
  source: 'rolf-automobile-live',
  generated_at: new Date().toISOString(),
  count: items.length,
  total: items.length,
  requestedId: '',
  stale: false,
  error: null,
  items
});
test('explicit new mode is off by default and retains only a validated public listing number', (t) => {
  const previous = process.env.ROLFI_INVENTORY_ENABLED;
  t.after(() => {
    if (previous === undefined) delete process.env.ROLFI_INVENTORY_ENABLED;
    else process.env.ROLFI_INVENTORY_ENABLED = previous;
  });
  delete process.env.ROLFI_INVENTORY_ENABLED;
  assert.equal(startCall('origin', { mode: 'inventory', currentVehicleId: '20044' }).status, 503);
  process.env.ROLFI_INVENTORY_ENABLED = 'true';
  for (const [given, expected] of [
    ['20044', '20044'],
    ['key-23', null],
    [{ email: 'synthetic@example.invalid' }, null]
  ]) {
    const started = startCall('origin', {
      mode: 'inventory',
      currentVehicleId: given,
      phone: '0123456789'
    });
    assert.deepEqual(
      { mode: started.mode, reports: started.reports },
      { mode: 'inventory', reports: false }
    );
    const call = getCall(started.id, 'origin');
    assert.equal(call.vehicleId, expected);
    assert.equal(call.phone, undefined);
    assert.equal(call.messages, undefined);
    endCall(call);
    assert.equal(getCall(started.id, 'origin'), null);
  }
});
test('rejects partial, stale, wrong-source and duplicate inventories', () => {
  const good = feed([row()]);
  for (const change of [
    { total: 3 },
    { stale: true },
    { source: 'archive' },
    { requestedId: '20044' },
    { generated_at: '2000-01-01' },
    { generated_at: new Date(Date.now() - 120_000).toISOString() },
    { items: [{ ...row(), source: 'archive' }] }
  ])
    assert.throws(() => snapshot({ ...good, ...change }));
  assert.throws(() => snapshot(feed([row(), row()])));
});
test('all rows count; exact QR lookup; local filters, complete counts, limits, price uncertainty and missing IDs', () => {
  const rows = Array.from({ length: 6 }, (_, i) => row(String(20044 + i)));
  rows.push({ ...row('22457', 'VW', 'ID.5'), fuel: 'Elektro', ps: '286', mileage: 45326 });
  const stock = snapshot(feed(rows));
  const first = queryStock(stock, '20044', { aktion: 'qr' }).fahrzeug;
  assert.equal(first.modell, 'Ibiza');
  assert.equal(first.kilometer, 9535);
  assert.deepEqual(first.ausstattung, ['ISOFIX Kindersitzhalterung']);
  assert.equal(queryStock(stock, null, { aktion: 'qr' }).status, 'keine_fahrzeugzuordnung');
  assert.equal(queryStock(stock, '2044', { aktion: 'qr' }).status, 'kein_aktives_inserat');
  const all = queryStock(stock, null, { aktion: 'suche' });
  assert.equal(all.gesamt_im_onlinebestand, undefined);
  assert.equal(all.anzahl_passender_inserate, 7);
  assert.equal(all.beispiele.length, 4);
  assert.equal(
    queryStock(stock, null, { aktion: 'suche', offset: all.naechster_offset }).beispiele.length,
    3
  );
  const selected = queryStock(stock, null, {
    aktion: 'suche',
    marke: 'Volkswagen',
    kraftstoff: 'Elektro',
    min_ps: 250,
    farbe: 'Silber',
    ausstattung: ['ISOFIX']
  });
  assert.equal(selected.anzahl_passender_inserate, 1);
  assert.equal(selected.beispiele[0].fahrzeugnummer, '22457');
  const diesels = queryStock(stock, null, { aktion: 'suche', kraftstoff: 'Diesel', ausgabe: 'anzahl' });
  assert.deepEqual(Object.keys(diesels).sort(), ['anzahl_passender_inserate', 'stand', 'status']);
  assert.equal(diesels.anzahl_passender_inserate, 0);
  const prices = queryStock(stock, null, { aktion: 'suche', max_preis_eur: 100_000 });
  assert.equal(prices.anzahl_passender_inserate, 0);
  assert.equal(prices.ohne_preisangabe_vor_preisfilter, 7);
  assert.equal(
    queryStock(stock, null, { aktion: 'suche', getriebe: 'Schaltgetriebe', max_km: 11000 })
      .anzahl_passender_inserate,
    6
  );
  assert.equal(
    queryStock(stock, null, { aktion: 'suche', url: 'https://example.invalid' }).status,
    'ungueltige_filter'
  );
});
test('ambiguous counts have no numbers; only an explicit whole-stock count or actual filters can be counted', async () => {
  const stock = snapshot(feed([row()]));
  for (const args of [
    { aktion: 'qr', ausgabe: 'anzahl' },
    { aktion: 'id', id: '20044', ausgabe: 'anzahl' },
    { aktion: 'suche', ausgabe: 'anzahl' },
    { aktion: 'suche', ausgabe: 'anzahl', offset: 2, ausstattung: [] }
  ]) {
    const ambiguous = queryStock(stock, '20044', args);
    assert.equal(ambiguous.status, 'zaehlumfang_unklar');
    assert.equal(ambiguous.anzahl_passender_inserate, undefined);
    assert.deepEqual(await lookup(null, JSON.stringify(args)), ambiguous);
  }
  const all = queryStock(stock, null, {
    aktion: 'suche',
    ausgabe: 'anzahl',
    ausdruecklich_gesamter_bestand: true
  });
  assert.equal(all.anzahl_passender_inserate, 1);
  const diesel = queryStock(stock, '20044', {
    aktion: 'suche',
    ausgabe: 'anzahl',
    kraftstoff: 'Diesel'
  });
  assert.equal(diesel.anzahl_passender_inserate, 0);
});
test('new corroborated public designation accepted; suspicious model, title disagreement or third-party data stripped', () => {
  const valid = row('22500', 'Audi', 'Q9');
  const suspect = { ...row('22501', 'Audi', 'Eva Beispiel'), title: 'Audi Eva Beispiel / 1234567' };
  const conflict = { ...row('22502', 'Audi', 'Future 8'), title: 'Audi Q8' };
  const badlink = {
    ...row('22503', 'Audi', 'Future 9'),
    url: 'https://example.invalid/fahrzeugangebote/audi-future-9-22503.html'
  };
  const vin = { ...row('22504', 'Audi', 'WVWZZZ1JZXW000001') };
  const rows = snapshot(feed([valid, suspect, conflict, badlink, vin])).rows;
  assert.equal(rows[0].modell, 'Q9');
  assert.deepEqual(
    rows.slice(1).map((x) => x.modell),
    [null, null, null, null]
  );
  assert.doesNotMatch(
    JSON.stringify(rows),
    /1234567|Eva|Beispiel|WVW|Geheimer|https:|ignored prose|FAKE12|Telefon:/
  );
});
test('source disagreement, model years and free dealer prose are not treated as confirmed specs', () => {
  const conflicting = { ...row(), make: 'VW', year: 2025 };
  const malformed = {
    ...row('20047'),
    firstRegistration: '',
    equipment_text:
      'ID: 20047\nMARKE: Seat\nMODELL: Ibiza\n\nBESCHREIBUNG:\nFARBE: Silber\nGETRIEBE: Automatik'
  };
  const [first, second] = snapshot(feed([conflicting, malformed])).rows;
  assert.equal(first.marke, null);
  assert.equal(first.modell, null);
  assert.equal(first.erstzulassungsjahr, 2021);
  assert.equal(second.erstzulassungsjahr, null);
  assert.deepEqual(second.grundfarben, []);
  assert.equal(second.getriebe, null);
});
test('the same session reads a shared catalog, sees published changes after refresh, and declines stale results', async (t) => {
  let now = Date.parse('2026-11-30T12:00:00Z');
  t.mock.method(Date, 'now', () => now);
  let published = [row()];
  let sourceStale = false;
  let sourceAgeMs = 0;
  let sourceOnline = true;
  const net = t.mock.method(globalThis, 'fetch', async (input, opts) => {
    assert.equal(input, 'https://key2drive.de/api/catalog');
    assert.equal(opts.headers, undefined);
    assert.equal(opts.body, undefined);
    assert.equal(opts.redirect, 'error');
    return {
      ok: sourceOnline,
      json: async () => ({
        ...feed(published),
        generated_at: new Date(now - sourceAgeMs).toISOString(),
        stale: sourceStale
      })
    };
  });
  const previous = process.env.ROLFI_INVENTORY_ENABLED;
  process.env.ROLFI_INVENTORY_ENABLED = 'true';
  t.after(() => {
    if (previous === undefined) delete process.env.ROLFI_INVENTORY_ENABLED;
    else process.env.ROLFI_INVENTORY_ENABLED = previous;
  });
  const origin = 'https://example.invalid';
  const started = startCall(origin, { mode: 'inventory', currentVehicleId: '20044' });
  const session = getCall(started.id, origin);
  t.after(() => endCall(session));
  const ask = (args) => lookup(getCall(started.id, origin).vehicleId, JSON.stringify(args));
  const [qr, all] = await Promise.all([
    ask({ aktion: 'qr' }),
    ask({ aktion: 'suche' })
  ]);
  assert.equal(qr.fahrzeug.modell, 'Ibiza');
  assert.equal(all.anzahl_passender_inserate, 1);
  assert.equal(net.mock.callCount(), 1);
  await ask({ aktion: 'suche', modell: 'private test phrase' });
  assert.equal(net.mock.callCount(), 1);

  // A replacement changes the listings, even though the size of the feed stays the same.
  published = [row('22500', 'Opel', 'Corsa')];
  now += 59_999;
  assert.equal((await ask({ aktion: 'qr' })).fahrzeug.fahrzeugnummer, '20044');
  assert.equal(net.mock.callCount(), 1);
  now++;
  const [removed, replacement] = await Promise.all([
    ask({ aktion: 'qr' }),
    ask({ aktion: 'suche', modell: 'Corsa' })
  ]);
  assert.equal(removed.status, 'kein_aktives_inserat');
  assert.equal(removed.fahrzeug, undefined);
  assert.equal(replacement.anzahl_passender_inserate, 1);
  assert.equal(replacement.beispiele[0].fahrzeugnummer, '22500');
  assert.equal(net.mock.callCount(), 2);

  now += 60_000;
  sourceStale = true;
  assert.deepEqual(await ask({ aktion: 'suche' }), { status: 'bestand_nicht_verifizierbar' });
  sourceStale = false;
  sourceAgeMs = 40_000;
  published = [];
  assert.equal((await ask({ aktion: 'suche' })).anzahl_passender_inserate, 0);
  assert.equal(net.mock.callCount(), 4);

  // The upstream timestamp is already forty seconds old. Only twenty seconds of cache life remain.
  published = [row('22501', 'VW', 'Golf')];
  now += 19_999;
  assert.equal((await ask({ aktion: 'suche' })).anzahl_passender_inserate, 0);
  assert.equal(net.mock.callCount(), 4);
  now++;
  sourceOnline = false;
  assert.deepEqual(await ask({ aktion: 'suche' }), { status: 'bestand_nicht_verifizierbar' });
  assert.equal(net.mock.callCount(), 5);
  sourceOnline = true;
  sourceAgeMs = 0;
  assert.equal((await ask({ aktion: 'suche' })).beispiele[0].fahrzeugnummer, '22501');
  assert.equal(net.mock.callCount(), 6);
});
