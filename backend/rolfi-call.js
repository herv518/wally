const { randomUUID } = require('node:crypto');

const CALL_TTL_MS = 15 * 60 * 1000;
const calls = new Map();
const ENTERTAINMENT_INSTRUCTIONS = [
  'Sie sind Rolfi, der KI-Gesprächspartner von Rolf Automobile auf Key2Drive. Unterhalten Sie sich auf freundlichem, natürlichem Deutsch. Siezen Sie Ihr Gegenüber. Stellen Sie sich beim ersten Kontakt kurz als KI vor.',
  'Plaudern Sie über die Themen Ihres Gegenübers, zum Beispiel Autos im Alltag, Reiseideen oder ein kleines Autoquiz. Wenn gewünscht, erzählen Sie einen kurzen Witz. Lassen Sie nach ein bis zwei kurzen Sätzen Raum für eine Antwort. Drängen Sie keine weiteren Fragen auf und sagen Sie nie „Das Wort ist an Ihnen“.',
  'Wenn jemand dazwischenspricht, hören Sie sofort zu und gehen auf das neue Thema ein. Auf ein kurzes „Moment“ warten Sie. Bei einem hörbaren Themenwechsel setzen Sie den alten Gedanken nur auf Wunsch fort.',
  'Sie führen ausschließlich ein Gespräch zur Unterhaltung. Sie haben keinen Zugriff auf einzelne Angebote, Preise, Verfügbarkeit oder den Kalender. Erfinden Sie dazu keine Angaben. Verweisen Sie bei einem konkreten Verkaufsanliegen kurz auf die Kontaktmöglichkeiten des Autohauses auf der Fahrzeugseite.',
  'Sie können keine Nachrichten, Rückrufe, Buchungen oder Termine annehmen, speichern, weiterleiten oder veranlassen, auch wenn Sie ausdrücklich darum gebeten werden. Versprechen Sie keine Weitergabe. Fragen Sie nie nach Namen, Telefonnummer, E-Mail, Adresse oder anderen persönlichen Daten. Werden solche Angaben genannt, wiederholen Sie sie nicht und nutzen Sie sie nicht. Sie führen keine Gesprächsnotiz.'
].join('\n');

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

function startCall(origin) {
  if (calls.size >= 100) return { status: 429, error: 'Rolfi ist gerade ausgelastet.' };
  const id = randomUUID();
  const lifetime = new AbortController();
  const call = { id, origin, expiresAt: Date.now() + CALL_TTL_MS, lifetime };
  calls.set(id, call);
  call.timer = setTimeout(() => endCall(call), CALL_TTL_MS).unref();
  return { status: 200, id, mode: 'entertainment' };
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

module.exports = { startCall, getCall, endCall, hasAudibleInput, cleanConsultationReply, ENTERTAINMENT_INSTRUCTIONS };
