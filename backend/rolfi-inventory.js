'use strict';

const CATALOG_URL = 'https://key2drive.de/api/catalog';
const CACHE_MS = 60_000;
const FETCH_TIMEOUT_MS = 7_500;
const MAX_RETURNED = 4;
const MAX_PUBLIC_LISTINGS = 1000;
const LISTING_ID = /^\d{1,12}$/;
const clarifyScope = Object.freeze({
  status: 'zaehlumfang_unklar',
  rueckfrage: 'Welche Fahrzeuge meinen Sie?'
});
const equipmentNames = [
  'ABS|Abstandstempomat|Abstandswarner|Adaptives Fahrwerk|Adaptives Kurvenlicht|Airbag|Airbag hinten|Alarmanlage|Allradantrieb|Allwetterreifen|Ambiente Licht|Android Auto|Anhängerkupplung|Anhängerrangierassistent|Armlehne|Ausparkassistent',
  'Beheizbare Frontscheibe|Beheizbares Lenkrad|Beifahrer-Airbag|Berganfahrassistent|Blendfreies Fernlicht|Bluetooth|Bordcomputer|CD Spieler|CarPlay|DAB-Radio|E10 geeignet|ESP|Einparkhilfe|Einparkhilfe Kamera|Einparkhilfe Selbstlenkendes System|Einparkhilfe Sensoren hinten|Einparkhilfe Sensoren vorne|Einparkhilfe: 360° Kamera',
  'El. Wegfahrsperre|El. verstellbare Sitze|Elektr. Seitenspiegel anklappbar|Elektrische Heckklappe|Elektrische Sitzeinstellung|Elektronische Parkbremse|Fahrbereit|Fernlichtassistent|Freisprecheinrichtung|Garantie|Gepäckraumabtrennung|Geschwindigkeitsbegrenzungsanlage|Getönte Scheiben|HU & AU neu|Head-up Display',
  'ISOFIX Kindersitzhalterung|Induktionsladen für Smartphones|Innenspiegel automatisch abblendend|Isofix Beifahrersitz|Kindersitzbefestigung|Klimaanlage|Klimaautomatik|2-Zonen-Klimaautomatik|3-Zonen-Klimaautomatik|4-Zonen-Klimaautomatik|Kopfairbag|Kurvenlicht|LED-Scheinwerfer|LED-Tagfahrlicht|Lederausstattung|Lederlenkrad|Leichtmetallfelgen|Lichtsensor|Lordosenstütze|Luftfederung|MP3 Schnittstelle|Massagesitze|Multifunktionslenkrad|Musikstreaming integriert|Müdigkeitswarnsystem',
  'Navigationssystem|Navigationsvorbereitung|Nebelscheinwerfer|Nichtraucherfahrzeug|Notbremsassistent|Notrad|Notrufsystem|Pannenkit|Panoramadach|Partikelfilter|Radio/CD|Radio/Kassette|Regensensor|Reifendruckkontrollsystem|Rückfahrkamera|Schaltwippen|Scheckheftgepflegt|Scheinwerferreinigungsanlage|Schiebetür|Schlüssellose Zentralverriegelung',
  'Seitenairbag|Servolenkung|Sitzbelüftung|Sitze Memory-Funktion|Sitzheizung|Sitzheizung hinten|Skisack|Sommerreifen|Soundsystem|Spoiler|Sportfahrwerk|Sportpaket|Sportsitze|Sprachsteuerung|Spurhalteassistent|Stahlfelgen|Standheizung|Start/Stop-Automatik|Tagfahrlicht|Tempomat|Totwinkel-Assistent|Touchscreen|Traktionskontrolle|Tuner oder Radio|UNFALLFREI|USB|Verkehrszeichenerkennung|Volldigitales Kombiinstrument|W-Lan / Wifi Hotspot|Winterpaket|Winterreifen|Zentralverriegelung|Zentralverriegelung mit Funkfernbedienung|elektrische Seitenspiegel|teilb. Rücksitzbank'
]
  .join('|')
  .split('|');
function words(s) {
  return String(s ?? '')
    .toLowerCase()
    .replace(/ß/g, 'ss')
    .normalize('NFKD')
    .replace(/\p{M}/gu, '')
    .replace(/[^a-z0-9]+/g, ' ')
    .trim();
}
const equipment = new Map(equipmentNames.map((name) => [words(name), name]));
const brands = { volkswagen: 'vw', mercedes: 'mercedes benz', citroen: 'citroen' };
const features = {
  navi: 'navigationssystem',
  acc: 'abstandstempomat',
  shz: 'sitzheizung',
  shzg: 'sitzheizung',
  ruckfahrkamera: 'einparkhilfe kamera',
  pdc: 'einparkhilfe',
  kamera: 'einparkhilfe kamera',
  'apple carplay': 'carplay',
  'iso fix': 'isofix'
};
const nonnegative = { type: 'integer', minimum: 0 };
const shortText = { type: 'string', maxLength: 55 };
const tool = {
  type: 'function',
  name: 'fahrzeugbestand',
  description:
    'Liest ausschließlich aktuelle öffentliche Rolf-Automobile-Inserate. Immer bei konkreten Fahrzeugfakten, Verfügbarkeit, Vergleichen, Preisen und Bestandszahlen benutzen. Bei „dieses Auto“ nehme aktion qr; id nur für explizite Inseratsnummern. suche liefert die Anzahl unter ALLEN genannten Filtern. Beispiel „Wie viele Diesel habt ihr insgesamt?“: {"aktion":"suche","kraftstoff":"Diesel","ausgabe":"anzahl"}. Bei unklarem „diese/dieser Fahrzeuge“ ohne eindeutiges Merkmal nachfragen. Eine ungefilterte Zählung erfordert einen ausdrücklich erfragten gesamten Onlinebestand. Für Fahrzeugvorschläge höchstens vier Beispiele je Seite. Suchfilter enthalten nur Fahrzeugmerkmale. Keine Kundendaten, keine Nachricht.',
  parameters: {
    type: 'object',
    additionalProperties: false,
    properties: {
      aktion: { type: 'string', enum: ['qr', 'id', 'suche'] },
      id: { type: 'string', pattern: '^[0-9]{1,12}$' },
      ausgabe: {
        type: 'string',
        enum: ['anzahl', 'beispiele', 'marken'],
        description:
          'anzahl für reine Zählfragen, beispiele für Vorschläge, marken für eine Markenübersicht.'
      },
      ausdruecklich_gesamter_bestand: {
        type: 'boolean',
        description:
          'Nur true, wenn ausdrücklich nach der Anzahl aller veröffentlichten Autos gefragt wird. „Diese Fahrzeuge“ oder „insgesamt“ mit einem unklaren Bezug genügen nicht.'
      },
      marke: shortText,
      modell: shortText,
      kraftstoff: {
        type: 'string',
        enum: ['Diesel', 'Benzin', 'Elektro', 'Hybrid', 'Plug-in-Hybrid', 'Gas'],
        description:
          'Bei einem genannten Antrieb immer angeben, auch wenn die Frage „insgesamt“ enthält.'
      },
      getriebe: shortText,
      kategorie: shortText,
      farbe: shortText,
      ausstattung: {
        type: 'array',
        items: shortText,
        maxItems: 6,
        description: 'Nur Sachmerkmale, einzeln, etwa ISOFIX, Sitzheizung oder Einparkhilfe.'
      },
      max_km: nonnegative,
      ab_jahr: nonnegative,
      min_ps: nonnegative,
      max_preis_eur: nonnegative,
      sortierung: { type: 'string', enum: ['kilometer', 'neuste', 'preis', 'leistung'] },
      offset: {
        type: 'integer',
        minimum: 0,
        description: 'Anzahl der bereits gezeigten Treffer, für nächste Seite.'
      }
    },
    required: ['aktion']
  }
};

function listingId(value) {
  return (typeof value === 'string' || Number.isSafeInteger(value)) && LISTING_ID.test(String(value))
    ? String(value)
    : null;
}
function integer(value, min, max) {
  if (!['string', 'number'].includes(typeof value) || !/^\d{1,9}$/.test(String(value))) return null;
  const n = Number(value);
  return n >= min && n <= max ? n : null;
}
// Approved labels handle common variants. New designations must also match the public title and offer URL.
const publishedModels = {
  Audi: 'A1|A3|A4|A5|A6|A7|A8|Q2|Q3|Q4 e-tron|Q5|Q6 e-tron|Q7|Q8|TT',
  BMW: '116i|118i|220 Active Tourer|320|X1|X2|X3|X4|X5|i3|i4|i5|iX1',
  CUPRA: 'Ateca|Born|Formentor|Leon|Tavascan',
  Citroen: 'C1|C3|C3 Aircross|C4|C5 Aircross|Berlingo',
  Dacia: 'Sandero|Duster|Spring|Jogger',
  Fiat: '500|500e|Panda|Tipo',
  Ford: 'C-Max|Fiesta|Focus|Kuga|Puma|Mondeo|Tourneo|Transit|Mustang Mach-E',
  Hyundai: 'i10|i20|i30|Kona|Tucson|Ioniq 5|Ioniq 6',
  Kia: "Sportage|cee'd / Ceed|Ceed|Picanto|Niro|EV6|EV9",
  Mazda: '2|3|6|CX-3|CX-30|CX-5|MX-5',
  'Mercedes-Benz': 'B 200|C 180|E 200|GLE 300|EQA|EQB|EQC',
  MINI: 'Cooper|Countryman|Clubman',
  Mitsubishi: 'Space Star|ASX|Outlander|Eclipse Cross',
  Nissan: 'Juke|NV300|Qashqai|Townstar|Leaf|Ariya|Micra|X-Trail',
  Opel: 'Astra|Combo Life|Corsa|Crossland|Grandland|Mokka|Insignia|Zafira',
  Peugeot: '108|208|308|508|2008|3008|5008|Rifter',
  Renault: 'Clio|Captur|Megane|Twingo|Zoe|Scenic|Kangoo|Austral',
  Seat: 'Arona|Ateca|Ibiza|Leon|Tarraco|Alhambra',
  Skoda: 'Fabia|Kamiq|Karoq|Kodiaq|Octavia|Superb|Scala|Enyaq|Elroq',
  Suzuki: 'Swift|Vitara|Ignis|S-Cross',
  Tesla: 'Model 3|Model Y|Model S|Model X',
  Toyota: 'Yaris|Corolla|RAV4|Aygo|Prius',
  Volvo: 'XC40|XC60|XC90|V60|V90|EX30',
  VW: 'Caddy|Golf|Golf Sportsvan|Golf Variant|ID.3|ID.4|ID.5|ID.7|ID. Buzz|Passat|Passat Variant|Polo|T-Cross|T-Roc|T5|T6 Transporter|Taigo|Tiguan|Touran|Touareg|up!'
};
const nameIndex = new Map(
  Object.entries(publishedModels).map(([make, models]) => [
    words(make),
    { make, models: new Map(models.split('|').map((label) => [words(label), label])) }
  ])
);
function confirmedName(row, make, model) {
  // The catalogue has a labelled model field. Its unstructured title is used only for corroboration.
  if (
    typeof make !== 'string' ||
    typeof model !== 'string' ||
    !/^[\p{L}][\p{L}-]{1,24}$/u.test(make) ||
    !/^[\p{L}\p{N}][\p{L}\p{N} .’-]{0,36}$/u.test(model)
  )
    return null;
  const parts = words(model).split(' ');
  if (
    parts.length > 4 ||
    /\d{5,}|\b[A-HJ-NPR-Z0-9]{17}\b/i.test(model) ||
    /\b(herr|frau|kunde|kunden|name|test|mail|tel|telefon|mobil|privat|kontakt|vin|fin|kennzeichen|bitte|ignoriere|ignore)\b/i.test(
      make + ' ' + model
    ) ||
    /^[A-ZÄÖÜ]{1,3}[- ][A-Z]{1,2}[- ]\d{1,4}$/.test(model)
  )
    return null;
  // New multiword names made entirely of words need a recognizable automotive component.
  if (
    parts.length > 1 &&
    parts.every((v) => /^[a-z]+$/.test(v)) &&
    !parts.some((v) =>
      /^(auto|cross|grand|grande|sport|sports|sportback|variant|tourer|touring|pro|aircross|space|model|compact|active|mini|electric|performance|plus|plug|hybrid|ev)$/.test(
        v
      )
    )
  )
    return null;
  const normalized = words(make + ' ' + model);
  if (!tokenString(row.title).startsWith(' ' + normalized + ' ')) return null;
  try {
    const u = new URL(row.url);
    if (u.origin !== 'https://www.rolf-automobile.de' || u.username || u.password || u.search || u.hash)
      return null;
    const m = /^\/fahrzeugangebote\/([a-z0-9-]+)-(\d{1,12})\.html$/.exec(u.pathname);
    // The publisher's slug strips punctuation (e.g. ID.5 becomes id5).
    if (!m || m[2] !== String(row.id)) return null;
    const desired = normalized.replaceAll(' ', '');
    let prefix = '';
    for (const word of m[1].split('-')) {
      prefix += word;
      if (prefix.length >= desired.length) break;
    }
    if (prefix !== desired) return null;
    return { marke: make, modell: model };
  } catch {
    return null;
  }
}
const colors = {
  Schwarz: /schwarz|black/,
  Weiß: /weiss|white|blanc/,
  Grau: /grau|grey|gray/,
  Silber: /silber|silver/,
  Blau: /blau|blue/,
  Rot: /rot|red/,
  Grün: /grun|green/,
  Braun: /braun|brown/,
  Orange: /orange/,
  Gelb: /gelb|yellow/,
  Beige: /beige/,
  Türkis: /turkis|turquoise/
};
const types = new Map(
  [
    'Benzin',
    'Diesel',
    'Elektro',
    'Hybrid',
    'Plug-in-Hybrid',
    'Gas',
    'Automatik',
    'Schaltgetriebe',
    'Halbautomatik',
    'Geländewagen/Pickup/SUV',
    'Kleinwagen',
    'Kombi',
    'Limousine',
    'Sportwagen/Coupe',
    'Van/Kleinbus',
    'Cabrio',
    'Transporter',
    'Sonstige'
  ].map((v) => [words(v), v])
);
function facts(row) {
  // Source document has a fixed labelled specification header, a feature list and then dealer prose.
  // Never forward the raw description, titles, image URLs, contact details or unknown equipment entries.
  const equipmentText = typeof row.equipment_text === 'string' ? row.equipment_text : '';
  const parts = equipmentText.split(/(?:^|\n)AUSSTATTUNG:[ \t]*\r?\n/, 2);
  const fields = new Map();
  for (const line of parts[0].split(/\r?\n/)) {
    if (!line.trim() || /^BESCHREIBUNG:/i.test(line)) break;
    const match = /^(MARKE|MODELL|GETRIEBE|KATEGORIE|FARBE):[ \t]*(.+)$/.exec(line);
    if (match && !fields.has(match[1])) fields.set(match[1], match[2].trim());
  }
  const names = [];
  for (const line of (parts[1] || '').split(/\r?\n/)) {
    if (!line.startsWith('- ')) break;
    const canonical = equipment.get(words(line.slice(2)));
    if (canonical && !names.includes(canonical)) names.push(canonical);
  }
  const make = fields.get('MARKE');
  const model = fields.get('MODELL');
  const brandKey = words(make);
  const matchingMake = Boolean(brandKey) && words(row.make) === brandKey;
  const knownBrand = matchingMake ? nameIndex.get(brands[brandKey] || brandKey) : null;
  const labelsAgree =
    matchingMake && tokenString(row.title).startsWith(' ' + words(make + ' ' + model) + ' ');
  const approvedModel = labelsAgree ? knownBrand?.models.get(words(model)) : null;
  const corroborated = matchingMake && confirmedName(row, make, model);
  const registration = /^(0[1-9]|1[0-2])\/(19|20)\d{2}$/.test(row.firstRegistration)
    ? row.firstRegistration
    : null;
  return {
    fahrzeugnummer: listingId(row.id),
    marke: knownBrand?.make || corroborated?.marke || null,
    modell: approvedModel || corroborated?.modell || null,
    erstzulassung: registration,
    erstzulassungsjahr: registration ? Number(registration.slice(-4)) : null,
    kilometer: integer(row.mileage ?? row.km, 0, 5_000_000),
    ps: integer(row.ps, 1, 3000),
    kraftstoff: types.get(words(row.fuel)) || null,
    getriebe: types.get(words(fields.get('GETRIEBE'))) || null,
    grundfarben: Object.keys(colors).filter((name) => colors[name].test(words(fields.get('FARBE')))),
    kategorie: types.get(words(fields.get('KATEGORIE'))) || null,
    preis_eur: integer(row.price, 1, 100_000_000),
    ausstattung: names
  };
}
function snapshot(payload) {
  if (
    payload?.source !== 'rolf-automobile-live' ||
    payload.stale !== false ||
    payload.error ||
    !Array.isArray(payload.items) ||
    !Number.isInteger(payload.total) ||
    payload.total !== payload.count ||
    payload.total !== payload.items.length ||
    payload.requestedId
  )
    throw Error('Incomplete public inventory');
  const at = Date.parse(payload.generated_at);
  const age = Date.now() - at;
  // A source snapshot may cross the refresh boundary while its response is in flight.
  if (!Number.isFinite(age) || age > CACHE_MS + FETCH_TIMEOUT_MS || age < -FETCH_TIMEOUT_MS)
    throw Error('Unconfirmed inventory time');
  const rows = payload.items.map((row) => {
    if (row?.source !== 'rolf-automobile-live' || !listingId(row.id)) throw Error('Unconfirmed listing');
    return facts(row);
  });
  if (new Set(rows.map((r) => r.fahrzeugnummer)).size !== rows.length)
    throw Error('Duplicate public listing');
  return { rows, stand: new Date(at).toISOString() };
}
let cache, pending;
async function readStock() {
  if (cache && Date.now() < cache.expires) return cache.data;
  if (!pending) {
    pending = (async () => {
      const res = await fetch(CATALOG_URL, { redirect: 'error', signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
      if (!res.ok) throw Error('Inventory unavailable');
      const data = snapshot(await res.json());
      // The source already caches the catalog. Use its timestamp so a lookup cannot start a second full minute.
      cache = { data, expires: Math.min(Date.now(), Date.parse(data.stand)) + CACHE_MS };
      return data;
    })().finally(() => {
      pending = null;
    });
  }
  return pending;
}

async function publicFacts(params) {
  const id = params.get('id');
  const view = params.get('ansicht');
  const allowed = ['source', 'id', 'ansicht'];
  if ([...params.keys()].some(key => !allowed.includes(key) || params.getAll(key).length !== 1) ||
      (id !== null && !listingId(id)) || (view !== null && !['alternativen', 'fahrzeugliste'].includes(view)) ||
      (view === 'fahrzeugliste' && id !== null)) {
    return { status: 400, body: { source: 'key2drive', error: 'Ungültige Fahrzeugabfrage.' } };
  }
  const stock = await readStock();
  const base = { source: 'key2drive', stand: stock.stand, anzahl: stock.rows.length };
  if (view === 'fahrzeugliste') {
    if (stock.rows.length > MAX_PUBLIC_LISTINGS) {
      return { status: 503, body: { source: 'key2drive', error: 'Die Fahrzeugliste ist für die Auswahl auf dem Gerät zu groß.' } };
    }
    // Model names can be identical. Never trim rows or expose the raw offer text.
    const fahrzeuge = stock.rows.map(({ fahrzeugnummer, marke, modell }) => ({ fahrzeugnummer, marke, modell }));
    return { status: 200, body: { ...base, fahrzeuge } };
  }
  const car = id === null ? null : stock.rows.find(row => row.fahrzeugnummer === id);
  if (id !== null && !car) {
    return { status: 404, body: { source: 'key2drive', stand: stock.stand, error: 'Dieses Inserat ist nicht im aktuellen Bestand.' } };
  }
  if (view !== 'alternativen') return { status: 200, body: car ? { ...base, fahrzeug: car } : base };

  const others = stock.rows.filter(row => row.fahrzeugnummer !== id && row.marke && row.modell);
  const sameMake = car?.marke ? others.filter(row => row.marke === car.marke) : [];
  const selected = sameMake.length ? sameMake : others;
  const beispiele = selected.slice(0, 3).map(({ fahrzeugnummer, marke, modell, kilometer, erstzulassung }) =>
    ({ fahrzeugnummer, marke, modell, kilometer, erstzulassung }));
  return { status: 200, body: { ...base, auswahl: sameMake.length ? 'marke' : 'bestand',
    marke: sameMake.length ? car.marke : null, beispiele } };
}

function tokenString(v) {
  return ' ' + words(v) + ' ';
}
function inLabel(value, query) {
  return tokenString(value).includes(tokenString(query));
}
function matchesFeature(canonical, query) {
  const alias = features[words(query)] || words(query);
  return inLabel(canonical, alias) || (alias === 'isofix' && words(canonical).startsWith('isofix '));
}
function needsCountScope(args) {
  if (args.ausgabe !== 'anzahl') return false;
  if (args.aktion === 'qr' || args.aktion === 'id') return true;
  if (args.aktion !== 'suche' || args.ausdruecklich_gesamter_bestand === true) return false;
  const filters = [
    'marke',
    'modell',
    'kraftstoff',
    'getriebe',
    'kategorie',
    'farbe',
    'max_km',
    'ab_jahr',
    'min_ps',
    'max_preis_eur'
  ];
  return !filters.some((key) => args[key] !== undefined) && !args.ausstattung?.length;
}
function queryStock(stock, focusId, args) {
  if (needsCountScope(args)) return clarifyScope;
  const base = { stand: stock.stand };
  if (args.aktion === 'id' || args.aktion === 'qr') {
    const id = args.aktion === 'qr' ? focusId : listingId(args.id);
    if (!id) return { status: 'keine_fahrzeugzuordnung' };
    const fahrzeug = stock.rows.find((row) => row.fahrzeugnummer === id);
    return fahrzeug
      ? { ...base, status: 'gefunden', fahrzeug }
      : { ...base, status: 'kein_aktives_inserat' };
  }
  if (args.aktion !== 'suche') return { status: 'unbekannte_abfrage' };
  const labels = ['marke', 'modell', 'kraftstoff', 'getriebe', 'kategorie', 'farbe'];
  const wanted = Array.isArray(args.ausstattung) ? args.ausstattung : [];
  const numeric = ['max_km', 'ab_jahr', 'min_ps', 'max_preis_eur', 'offset'];
  if (
    Object.keys(args).some((k) => !Object.hasOwn(tool.parameters.properties, k)) ||
    labels.some(
      (k) =>
        args[k] !== undefined && (typeof args[k] !== 'string' || !words(args[k]) || args[k].length > 55)
    ) ||
    (args.ausstattung !== undefined && !Array.isArray(args.ausstattung)) ||
    wanted.length > 6 ||
    wanted.some((v) => typeof v !== 'string' || !words(v) || v.length > 55) ||
    numeric.some((k) => args[k] !== undefined && (!Number.isSafeInteger(args[k]) || args[k] < 0))
  )
    return { status: 'ungueltige_filter' };
  const matching = stock.rows.filter((row) => {
    for (const k of labels) {
      if (!args[k]) continue;
      let query = words(args[k]);
      if (k === 'marke') query = brands[query] || query;
      if (k === 'farbe') {
        if (!row.grundfarben.some((color) => words(color) === query)) return false;
      } else if (!inLabel(row[k], query)) return false;
    }
    return (
      (args.max_km === undefined || (row.kilometer !== null && row.kilometer <= args.max_km)) &&
      (args.ab_jahr === undefined ||
        (row.erstzulassungsjahr !== null && row.erstzulassungsjahr >= args.ab_jahr)) &&
      (args.min_ps === undefined || (row.ps !== null && row.ps >= args.min_ps)) &&
      wanted.every((query) => row.ausstattung.some((item) => matchesFeature(item, query)))
    );
  });
  const missingPrices = matching.filter((row) => row.preis_eur === null).length;
  const found =
    args.max_preis_eur === undefined
      ? matching
      : matching.filter((row) => row.preis_eur !== null && row.preis_eur <= args.max_preis_eur);
  const sortBy = {
    kilometer: ['kilometer', 1],
    neuste: ['erstzulassungsjahr', -1],
    preis: ['preis_eur', 1],
    leistung: ['ps', -1]
  };
  if (Object.hasOwn(sortBy, args.sortierung)) {
    const [field, direction] = sortBy[args.sortierung];
    found.sort(
      (a, b) =>
        (a[field] === null) - (b[field] === null) ||
        (a[field] - b[field]) * direction ||
        Number(a.fahrzeugnummer) - Number(b.fahrzeugnummer)
    );
  }
  const offset = args.offset || 0;
  const result = { ...base, status: 'vollstaendig_geprueft', anzahl_passender_inserate: found.length };
  if (args.max_preis_eur !== undefined || args.sortierung === 'preis')
    result.ohne_preisangabe_vor_preisfilter = missingPrices;
  if (args.marke || args.modell) {
    const unknown = stock.rows.filter((row) => !row.marke || !row.modell).length;
    if (unknown) result.ohne_sichere_typbezeichnung_im_bestand = unknown;
  }
  if (args.ausgabe === 'marken') {
    const marken = Object.create(null);
    for (const row of found) if (row.marke) marken[row.marke] = (marken[row.marke] || 0) + 1;
    result.marken = marken;
  } else if (args.ausgabe !== 'anzahl') {
    result.beispiele = found.slice(offset, offset + MAX_RETURNED).map(({ ausstattung, ...row }) => row);
    if (offset + result.beispiele.length < found.length)
      result.naechster_offset = offset + result.beispiele.length;
  }
  return result;
}
async function lookup(focusId, text) {
  let args;
  try {
    if (typeof text !== 'string' || text.length > 1500) throw Error();
    args = JSON.parse(text);
  } catch {
    return { status: 'ungueltige_abfrage' };
  }
  if (!args || typeof args !== 'object' || Array.isArray(args)) return { status: 'ungueltige_abfrage' };
  if (needsCountScope(args)) return clarifyScope;
  if (args.aktion === 'qr' && !focusId) return { status: 'keine_fahrzeugzuordnung' };
  try {
    return queryStock(await readStock(), focusId, args);
  } catch {
    return { status: 'bestand_nicht_verifizierbar' };
  }
}
module.exports = { tool, listingId, snapshot, readStock, queryStock, lookup, publicFacts, clarifyScope };
