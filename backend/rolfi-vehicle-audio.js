'use strict';

const { createHash } = require('node:crypto');
const { listingId, publicFacts, lookup } = require('./rolfi-inventory');

const PATH = '/api/rolfi/vehicle-audio/';
const DAY = 24 * 60 * 60 * 1000;
const MAX_DAILY_SYNTHESIS = 160;
const MAX_ACTIVE = 4;
const MAX_CACHE_ENTRIES = 192;
const MAX_TEXT = 280;
const BIT_RATE = 64_000;
const MAX_BYTES = 24 * BIT_RATE / 8;
const formatNumber = new Intl.NumberFormat('de-DE');
const formatList = new Intl.ListFormat('de-DE', { type: 'conjunction' });
const gearboxes = new Set(['Schaltgetriebe', 'Automatik', 'Halbautomatik']);

const vehicleTopics = new Set(['vorstellung', 'daten', 'kilometer', 'leistung', 'preis', 'erstzulassung',
  'getriebe', 'kraftstoff', 'ausstattung', 'modell', 'baujahr', 'farbe', 'kategorie', 'verbrauch', 'fahrzeug-gewaehlt']);
const fixedAnswers = new Map([
  ['begruessung', 'Hallo, hier ist Rolfi, der KI-Assistent von Rolf Automobile. Zu welchem Auto haben Sie eine Frage?'],
  ['zuhoeren', 'Ja, ich höre Sie.'],
  ['unbekannt', 'Können Sie die Frage bitte anders formulieren?'],
  ['fahrzeug-fehlt', 'Welches Auto meinen Sie? Nennen Sie mir das Modell oder die Fahrzeugnummer vom Schild.'],
  ['fahrzeug-mehrdeutig', 'Dazu gibt es mehrere Fahrzeuge. Welche Fahrzeugnummer steht auf dem Schild?'],
  ['fahrzeug-kein-treffer', 'Unter dieser Angabe finde ich gerade kein Fahrzeug. Welche Fahrzeugnummer steht auf dem Schild?'],
  ['daten-fehlen', 'Die Fahrzeugdaten sind gerade nicht erreichbar. Bitte versuchen Sie es gleich noch einmal.'],
  ['angabe-fehlt', 'Dazu liegt mir keine bestätigte Angabe aus dem Inserat vor.'],
  ['kein-kontakt', 'Es wird keine Nachricht verschickt.'],
  ['kontakt', 'Über den E-Mail-Link auf dieser Seite erreichen Sie Marco Machado. Sie können Ihre Nachricht vor dem Senden prüfen.'],
  ['bestand-filter-unbekannt', 'Für diese Merkmale kann ich die Anzahl der passenden Fahrzeuge nicht verlässlich bestätigen.']
]);
// Only canonical, independently published equipment labels may establish a feature.
// In particular a navigation preparation or an unspecified parking camera is not
// proof of a built-in navigation system or a rear-facing camera respectively.
const equipmentTopics = new Map([
  ['ausstattung-sitzheizung', ['eine Sitzheizung', ['Sitzheizung', 'Sitzheizung hinten']]],
  ['ausstattung-navigation', ['ein Navigationssystem', ['Navigationssystem']]],
  ['ausstattung-anhaengerkupplung', ['eine Anhängerkupplung', ['Anhängerkupplung']]],
  ['ausstattung-rueckfahrkamera', ['eine Rückfahrkamera', ['Rückfahrkamera']]],
  ['ausstattung-klimaanlage', ['eine Klimaanlage', ['Klimaanlage', 'Klimaautomatik', '2-Zonen-Klimaautomatik', '3-Zonen-Klimaautomatik', '4-Zonen-Klimaautomatik']]],
  ['ausstattung-tempomat', ['einen Tempomat', ['Tempomat', 'Abstandstempomat']]],
  ['ausstattung-isofix', ['ISOFIX', ['ISOFIX Kindersitzhalterung', 'Isofix Beifahrersitz']]],
  ['ausstattung-panoramadach', ['ein Panoramadach', ['Panoramadach']]],
  ['ausstattung-bluetooth', ['Bluetooth', ['Bluetooth']]],
  ['ausstattung-standheizung', ['eine Standheizung', ['Standheizung']]],
  ['ausstattung-einparkhilfe', ['eine Einparkhilfe', ['Einparkhilfe', 'Einparkhilfe Kamera', 'Einparkhilfe Selbstlenkendes System', 'Einparkhilfe Sensoren hinten', 'Einparkhilfe Sensoren vorne', 'Einparkhilfe: 360° Kamera']]],
  ['ausstattung-carplay', ['Apple CarPlay', ['CarPlay']]],
  ['ausstattung-android-auto', ['Android Auto', ['Android Auto']]]
]);
const stockFilters = new Map([
  ['bestand-diesel', ['kraftstoff', 'Diesel', 'mit Dieselantrieb']],
  ['bestand-benzin', ['kraftstoff', 'Benzin', 'mit Benzinantrieb']],
  ['bestand-elektro', ['kraftstoff', 'Elektro', 'mit rein elektrischem Antrieb']],
  ['bestand-hybrid', ['kraftstoff', 'Hybrid', 'mit Hybridantrieb, einschließlich Plug-in-Hybriden,']],
  ['bestand-plug-in-hybrid', ['kraftstoff', 'Plug-in-Hybrid', 'mit Plug-in-Hybridantrieb']],
  ['bestand-automatik', ['getriebe', 'Automatik', 'mit Automatikgetriebe']],
  ['bestand-schaltgetriebe', ['getriebe', 'Schaltgetriebe', 'mit Schaltgetriebe']]
]);
const generalTopics = new Set(['bestand', 'alternativen', ...fixedAnswers.keys(), ...stockFilters.keys()]);
for (const topic of [...generalTopics, ...equipmentTopics.keys()]) vehicleTopics.add(topic);
const months = ['Januar', 'Februar', 'März', 'April', 'Mai', 'Juni', 'Juli', 'August', 'September', 'Oktober', 'November', 'Dezember'];

function vehicleName(car) {
  return [car.marke, car.modell].filter(Boolean).join(' ');
}

function details(car, greeting) {
  const name = vehicleName(car);
  const vehicle = name ? 'den ' + name : 'das Fahrzeug mit der Nummer ' + car.fahrzeugnummer;
  const facts = [];
  if (Number.isSafeInteger(car.kilometer)) facts.push('hat ' + formatNumber.format(car.kilometer) + ' Kilometer auf dem Tacho');
  if (Number.isSafeInteger(car.ps)) facts.push('leistet ' + formatNumber.format(car.ps) + ' PS');
  if (gearboxes.has(car.getriebe)) facts.push('fährt mit ' + car.getriebe);
  const first = greeting ? 'Hallo, ich bin Rolfi, der KI-Assistent von Rolf Automobile, und stelle Ihnen ' + vehicle + ' vor. ' : '';
  if (!facts.length) return first || 'Im Inserat sind zurzeit keine geprüften technischen Eckdaten angegeben.';
  return first + (greeting || !name ? 'Der Wagen ' : 'Der ' + name + ' ') + formatList.format(facts) + '.';
}

function spokenAnswer(topic, data) {
  if (fixedAnswers.has(topic)) return fixedAnswers.get(topic);
  const car = data.fahrzeug;
  const feature = equipmentTopics.get(topic);
  if (feature) {
    const [label, acceptable] = feature;
    const listed = car.ausstattung.find(value => acceptable.includes(value));
    return listed ? 'Ja, im Inserat ist „' + listed + '“ aufgeführt.' :
      'Ob der Wagen ' + label + ' hat, geht aus den geprüften Ausstattungsangaben nicht hervor.';
  }
  switch (topic) {
    case 'vorstellung': return details(car, true).trim();
    case 'daten': return details(car, false);
    case 'fahrzeug-gewaehlt': return 'Sie meinen ' + (vehicleName(car) ? 'den ' + vehicleName(car) : 'Fahrzeug ' + car.fahrzeugnummer) + '. Was möchten Sie wissen?';
    case 'verbrauch': return 'Zum Verbrauch dieses Fahrzeugs liegt mir kein bestätigter Wert vor.';
    case 'farbe': return car.grundfarben?.length ? 'Als Farbe ist ' + formatList.format(car.grundfarben) + ' angegeben.' : 'Die Farbe ist im Inserat nicht bestätigt.';
    case 'kategorie': return car.kategorie && car.kategorie !== 'Sonstige' ? 'Das Fahrzeug ist als ' + car.kategorie + ' inseriert.' : 'Die Karosserieform ist im Inserat nicht näher angegeben.';
    case 'modell': return car.modell ? 'Das ist der ' + vehicleName(car) + '.' : 'Die genaue Modellbezeichnung kann ich für dieses Inserat gerade nicht bestätigen.';
    case 'kilometer': return Number.isSafeInteger(car.kilometer) ? 'Der Wagen hat ' + formatNumber.format(car.kilometer) + ' Kilometer auf dem Tacho.' : 'Zum Kilometerstand liegt mir gerade keine bestätigte Angabe vor.';
    case 'leistung': return Number.isSafeInteger(car.ps) ? 'Der Motor leistet ' + formatNumber.format(car.ps) + ' PS.' : 'Zur Motorleistung liegt mir gerade keine bestätigte Angabe vor.';
    case 'preis': return Number.isSafeInteger(car.preis_eur) ? 'Der veröffentlichte Angebotspreis beträgt ' + formatNumber.format(car.preis_eur) + ' Euro.' : 'Einen bestätigten Preis habe ich gerade nicht vorliegen. Bitte sehen Sie im verlinkten Fahrzeugangebot nach.';
    case 'baujahr':
    case 'erstzulassung': {
      const baujahr = topic === 'baujahr' ? 'Das genaue Baujahr ist nicht bestätigt.' : '';
      if (!car.erstzulassung) return baujahr || 'Zur Erstzulassung ist im Inserat kein bestätigtes Datum angegeben.';
      const [month, year] = car.erstzulassung.split('/');
      const registration = 'Die Erstzulassung war im ' + months[Number(month) - 1] + ' ' + year + '.';
      return [baujahr, registration].filter(Boolean).join(' ');
    }
    case 'getriebe': return gearboxes.has(car.getriebe) ? 'Der Wagen fährt mit ' + car.getriebe + '.' : 'Die Art des Getriebes ist im Inserat nicht bestätigt.';
    case 'kraftstoff': return car.kraftstoff ? 'Als Antrieb ist ' + car.kraftstoff + ' angegeben.' : 'Zum Antrieb ist im Inserat keine bestätigte Angabe hinterlegt.';
    case 'ausstattung': return car.ausstattung.length ? 'Zur veröffentlichten Ausstattung gehören ' + formatList.format(car.ausstattung.slice(0, 3)) + '.' : 'Zur Ausstattung liegen mir gerade keine bestätigten Einzelheiten vor.';
    case 'bestand': return data.anzahl === 1 ? 'Rolf Automobile hat aktuell ein Fahrzeug online veröffentlicht.' : 'Rolf Automobile hat aktuell ' + formatNumber.format(data.anzahl) + ' Fahrzeuge online veröffentlicht.';
    case 'alternativen': {
      const names = [...new Set(data.beispiele.map(vehicleName))].filter(Boolean).slice(0, 2);
      return names.length ? 'Im aktuellen Bestand finden Sie zum Beispiel ' + formatList.format(names) + '.' : 'Im aktuellen Bestand habe ich gerade kein weiteres bestätigtes Beispiel gefunden.';
    }
  }
}

async function synthesizeRex(text) {
  if (!process.env.XAI_API_KEY || text.length > MAX_TEXT) throw Error('Sprachausgabe nicht verfügbar');
  const response = await fetch('https://api.x.ai/v1/tts', {
    method: 'POST',
    redirect: 'error',
    headers: { Authorization: 'Bearer ' + process.env.XAI_API_KEY, 'Content-Type': 'application/json' },
    body: JSON.stringify({ text, voice_id: 'rex', language: 'de', text_normalization: true,
      output_format: { codec: 'mp3', sample_rate: 24000, bit_rate: BIT_RATE } }),
    signal: AbortSignal.timeout(9000)
  });
  const type = (response.headers.get('content-type') || '').split(';')[0].toLowerCase();
  if (!response.ok || !response.body || !['audio/mpeg', 'audio/mp3', 'application/octet-stream'].includes(type) ||
      Number(response.headers.get('content-length')) > MAX_BYTES) {
    if (response.body) await response.body.cancel();
    throw Error('Ungültige Sprachausgabe');
  }
  const chunks = [];
  let size = 0;
  const reader = response.body.getReader();
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > MAX_BYTES) {
        await reader.cancel();
        throw Error('Sprachausgabe zu groß');
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  const audio = Buffer.concat(chunks, size);
  if (!(audio.subarray(0, 3).equals(Buffer.from('ID3')) || (audio[0] === 0xff && (audio[1] & 0xe0) === 0xe0))) {
    throw Error('Kein MP3 erhalten');
  }
  return audio;
}

function createVehicleAudio({ facts = publicFacts, stockLookup = lookup, synthesize = synthesizeRex, now = Date.now } = {}) {
  const cache = new Map();
  const pending = new Map();
  const recentFailures = new Map();
  const attempts = [];

  return async function vehicleAudio(id, requestedTopic) {
    const general = id === 'bestand';
    const topic = requestedTopic === undefined ? (general ? 'begruessung' : 'vorstellung') : requestedTopic;
    if ((!general && !listingId(id)) || !(general ? generalTopics : vehicleTopics).has(topic) ||
        (requestedTopic !== undefined && ['vorstellung', 'begruessung'].includes(topic))) return { status: 400 };
    let record;
    if (!general || !fixedAnswers.has(topic)) {
      try {
        const query = new URLSearchParams({ source: 'key2drive' });
        if (!general) query.set('id', id);
        if (topic === 'alternativen') query.set('ansicht', 'alternativen');
        record = await facts(query);
      } catch {
        return { status: 503 };
      }
      if (record.status !== 200) return { status: record.status };
      if (!general && topic !== 'alternativen' && record.body.fahrzeug?.fahrzeugnummer !== id) return { status: 503 };
    }
    let text;
    const filter = stockFilters.get(topic);
    if (filter) {
      const [field, value, label] = filter;
      const result = await stockLookup(null, JSON.stringify({aktion: 'suche', ausgabe: 'anzahl', [field]: value}));
      if (result.status !== 'vollstaendig_geprueft' || !Number.isSafeInteger(result.anzahl_passender_inserate)) {
        return { status: 503 };
      }
      const count = result.anzahl_passender_inserate;
      const number = count === 1 ? 'ein Fahrzeug' : formatNumber.format(count) + ' Fahrzeuge';
      text = 'Rolf Automobile bietet aktuell ' + number + ' ' + label + ' an.';
    } else {
      text = spokenAnswer(topic, record?.body);
    }
    if (text.length > MAX_TEXT) return { status: 503 };
    const key = createHash('sha256').update(text).digest('hex');
    if (cache.has(key)) return cache.get(key);
    if (pending.has(key)) return pending.get(key);

    const time = now();
    while (attempts.length && attempts[0] <= time - DAY) attempts.shift();
    for (const [failed, expires] of recentFailures) {
      if (expires <= time) recentFailures.delete(failed);
    }
    if (recentFailures.has(key)) return { status: 503, retryAfter: 60 };
    if (attempts.length >= MAX_DAILY_SYNTHESIS) {
      return { status: 429, retryAfter: Math.max(1, Math.ceil((attempts[0] + DAY - time) / 1000)) };
    }
    if (pending.size >= MAX_ACTIVE) return { status: 429, retryAfter: 3 };
    attempts.push(time);
    const job = Promise.resolve().then(() => synthesize(text)).then(audio => {
      const entry = { status: 200, audio, text };
      if (cache.size >= MAX_CACHE_ENTRIES) cache.delete(cache.keys().next().value);
      cache.set(key, entry);
      return entry;
    }).catch(() => {
      recentFailures.set(key, now() + 60_000);
      return { status: 503, retryAfter: 60 };
    }).finally(() => pending.delete(key));
    pending.set(key, job);
    return job;
  };
}

function sendAudio(req, res, entry, cors) {
  const audio = entry.audio;
  const headers = { ...cors, 'Content-Type': 'audio/mpeg', 'X-Content-Type-Options': 'nosniff',
    'X-Rolfi-Text': encodeURIComponent(entry.text), 'Access-Control-Expose-Headers': 'X-Rolfi-Text',
    'Cache-Control': 'no-store', 'Accept-Ranges': 'bytes' };
  if (!req.headers.range) {
    res.writeHead(200, { ...headers, 'Content-Length': audio.length });
    return res.end(audio);
  }
  const range = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range);
  const start = range?.[1] ? Number(range[1]) : Math.max(0, audio.length - Number(range?.[2]));
  const end = range?.[1] && range[2] ? Math.min(Number(range[2]), audio.length - 1) : audio.length - 1;
  if (!range || (!range[1] && !range[2]) || start > end || !Number.isSafeInteger(start)) {
    res.writeHead(416, { ...headers, 'Content-Range': 'bytes */' + audio.length });
    return res.end();
  }
  res.writeHead(206, { ...headers, 'Content-Length': end - start + 1,
    'Content-Range': 'bytes ' + start + '-' + end + '/' + audio.length });
  return res.end(audio.subarray(start, end + 1));
}

module.exports = { PATH, createVehicleAudio, synthesizeRex, sendAudio };
