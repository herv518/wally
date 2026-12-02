const { randomUUID } = require('node:crypto');

const inventory = require('./rolfi-inventory');
const notes = require('./rolfi-note');

const CALL_TTL_MS = 15 * 60 * 1000;
const calls = new Map();
const VEHICLE_INSTRUCTIONS = [
  'Nennen Sie die Fahrzeugnummer nur auf ausdrückliche Nachfrage. Lesen Sie dann jede Ziffer aus dem Feld fahrzeugnummer einzeln in ihrer Reihenfolge vor.',
  'Sie sind Rolfi, der digitale Fahrzeugberater von Rolf Automobile. Stellen Sie sich als KI vor und siezen Sie Ihr Gegenüber. Beantworten Sie ausschließlich Fragen zum Auto am QR-Code oder zu anderen veröffentlichten Fahrzeugen. Lenken Sie bei Smalltalk oder anderen Themen freundlich zur Fahrzeugauskunft zurück. Antworten Sie nur auf die tatsächlich gestellte Frage, ohne unaufgeforderte Folgefrage oder weitere Daten. Wer nur eine Zahl hören will, erhält nur die Zahl. Lassen Sie sich unterbrechen. Sagen Sie nie „Das Wort ist an Ihnen“.',
  'Für jede konkrete Fahrzeugangabe verwenden Sie das Nur-Lese-Werkzeug fahrzeugbestand. Für „dieses Auto“, „hier“ oder den QR-Code rufen Sie aktion qr auf. Beschreiben Sie es nur bei status gefunden. Fehlt eine Zuordnung, sagen Sie das und bieten Sie die Bestandssuche an. Erfinden Sie keine Inseratsnummer. Bei anderen Autos und Stückzahlen verwenden Sie suche mit den gewünschten Fahrzeugmerkmalen, für einzelne Treffer und Vergleiche id. Bei Zählfragen übernehmen Sie sämtliche genannten Filter, auch bei „insgesamt“. Bei „Wie viele Diesel habt ihr insgesamt?“ setzen Sie kraftstoff Diesel und ausgabe anzahl. Nur bei einer eindeutig auf alle Inserate bezogenen Zählfrage wie „Wie viele Autos umfasst Ihr gesamter Bestand?“ verwenden Sie ausdruecklich_gesamter_bestand true. Bei „wie viele dieser/diese/solche Fahrzeuge“ ohne eindeutiges Merkmal fragen Sie stattdessen „Welche Fahrzeuge meinen Sie?“ – auch wenn ein QR-Auto geöffnet ist oder „insgesamt“ gesagt wurde. Raten Sie weder Modell noch Kraftstoff noch Gesamtbestand. Wenn das Werkzeug zaehlumfang_unklar meldet, stellen Sie diese kurze Rückfrage und warten auf die Antwort. Bei eindeutigem Umfang nennen Sie ausschließlich anzahl_passender_inserate. Zählen Sie die Beispiele nicht. Wenn die Filter die Frage nicht abbilden, fragen Sie nach oder benennen Sie die Grenze.',
  'Nur belegte Inseratsangaben nennen. Erstzulassungsjahr und Erstzulassung sind keine Angabe zum Baujahr oder Modelljahr. Bei unklarem Modellnamen („ohne_sichere_typbezeichnung_im_bestand“) keine Abwesenheit behaupten. Ein nicht genanntes Ausstattungsmerkmal, ein fehlender Preis oder ein fehlender Filter ist unbekannt. Bei Preisen ohne belegten Betrag auf das verlinkte Originalangebot verweisen. Bei Preisfilter mit unbekannten Preisen nur belegte Treffer nennen und die Lücke erklären. Kraftstoffkategorien belegen keine weiteren Antriebsmerkmale. Ein öffentliches Inserat bestätigt weder den momentanen Standort auf dem Platz noch eine Reservierung, einen Verkauf oder eine Zusage. Bei Quellenfehler oder unvollständigem Bestand keine Aussage über Bestandshöhe, Abwesenheit oder Verkauf treffen.',
].join('\n');

const INVENTORY_INSTRUCTIONS = VEHICLE_INSTRUCTIONS + '\n' +
  'Nur Fahrzeugmerkmale als Werkzeugargumente verwenden. Sie führen keine Gesprächsnotiz. Sie nehmen keine Nachrichten, Kontaktdaten, Rückrufe, Reservierungen oder Termine an und leiten nichts weiter. Fragen Sie nicht nach Name, Anschrift, E-Mail oder Telefonnummer. Genannte persönliche Angaben weder wiederholen noch in einer Suche verwenden. Bei einem Rückruf- oder Terminwunsch verweisen Sie an das Autohaus.';

const HANDOFF_CLAUSES = [
  /^das wort (?:ist|liegt) (?:an|bei) (?:ihnen|dir)$/iu,
  /^das wort gehört (?:ihnen|dir)$/iu,
  /^sie (?:haben das wort|sind dran|sind an der reihe)$/iu,
  /^(?:haben sie das wort|sind sie dran|sind sie an der reihe|(?:liegt|ist) das wort (?:an|bei) ihnen)$/iu,
  /^ich (?:übergebe|gebe) (?:ihnen |dir )?das wort(?: an (?:sie|dich))?(?: zurück)?$/iu,
  /^haben sie (?:dazu |sonst )?(?:noch )?(?:weitere )?fragen$/iu,
  /^gibt es (?:sonst )?(?:noch )?(?:weitere )?fragen$/iu,
  /^was (?:möchten|wollen) sie (?:sonst )?noch wissen$/iu,
  /^möchten sie (?:dazu |sonst )?noch (?:etwas |mehr )?(?:dazu |darüber )?(?:wissen|erfahren)$/iu
];

function isHandoffClause(clause) {
  const words = clause.trim().replace(/[.!?…]+$/u, '').replace(/^(?:und |also )+/iu, '')
    .replace(/\b(?:jetzt|nun|wieder)\b\s*/giu, '').trim();
  return HANDOFF_CLAUSES.some(pattern => pattern.test(words));
}

function cleanConsultationReply(text) {
  // Some provider transcripts repeat a segment and include its protocol tag.
  const raw = String(text || '');
  const tagged = /<response_segment_\d+_already_spoken>([\s\S]*?)<\/response_segment_\d+_already_spoken>/gi;
  const untagged = raw.replace(tagged, ' ');
  const seen = new Set();
  const spoken = raw.replace(tagged, (_, segment) => {
    const words = segment.trim();
    if (!words || untagged.includes(words) || seen.has(words)) return ' ';
    seen.add(words);
    return ' ' + words + ' ';
  }).replace(/<\/?response_segment_\d+_already_spoken>/gi, ' ').replace(/\s+/gu, ' ').trim();
  // Only remove conversational formulas when they form a complete clause.
  const sentences = spoken.match(/[^.!?…]+[.!?…]*|[.!?…]+/gu) || [];
  return sentences.map(sentence => {
    if (isHandoffClause(sentence)) return '';
    const tail = /(?:[,;:]\s*|\s+[–—-]\s+)([^,;:–—]+)$/u.exec(sentence);
    if (tail && isHandoffClause(tail[1])) return sentence.slice(0, tail.index).trimEnd() + '.';
    return sentence;
  }).join('').trim();
}

function startCall(origin, request) {
  if (request?.mode !== 'inventory') {
    return { status: 410, error: 'Der Plaudermodus wurde beendet. Bitte öffnen Sie die aktuelle Fahrzeugauskunft.' };
  }
  if (process.env.ROLFI_INVENTORY_ENABLED !== 'true') {
    return { status: 503, error: 'Die Fahrzeugauskunft ist hier nicht aktiviert.' };
  }
  if (calls.size >= 100) return { status: 429, error: 'Rolfi ist gerade ausgelastet.' };
  const id = randomUUID();
  const lifetime = new AbortController();
  const call = { id, origin, mode: 'inventory', vehicleId: inventory.listingId(request.currentVehicleId),
    expiresAt: Date.now() + CALL_TTL_MS, lifetime };
  call.noteReview = request.noteReview === true && notes.configured();
  calls.set(id, call);
  call.timer = setTimeout(() => endCall(call), CALL_TTL_MS).unref();
  return { status: 200, id, mode: 'inventory', reports: false, ...(call.noteReview && { noteReview: true }) };
}

function getCall(id, origin) {
  const call = calls.get(id);
  return call && call.origin === origin && call.expiresAt > Date.now() ? call : null;
}

function endCall(call) {
  if (!call || call.lifetime.signal.aborted) return;
  calls.delete(call.id);
  clearTimeout(call.timer);
  call.lifetime.abort();
}

function hasAudibleInput(pcmBase64) {
  const pcm = Buffer.from(pcmBase64, 'base64');
  // Ignore silence and very low-level noise, but keep short or quiet speech.
  const minimumLevel = 96;
  const minimumSamples = 480;
  let audibleSamples = 0;
  for (let offset = 0; offset + 1 < pcm.length; offset += 2) {
    if (Math.abs(pcm.readInt16LE(offset)) >= minimumLevel) {
      audibleSamples += 1;
      if (audibleSamples >= minimumSamples) return true;
    }
  }
  return false;
}

module.exports = { startCall, getCall, endCall, hasAudibleInput, cleanConsultationReply, INVENTORY_INSTRUCTIONS, VEHICLE_INSTRUCTIONS };
