'use strict';

const { randomUUID } = require('node:crypto');
const inventory = require('./rolfi-inventory');

const goals = { callback: 'Rückruf erbeten', test_drive: 'Probefahrt angefragt' };
const tool = {
  type: 'function',
  name: 'kontaktentwurf',
  description: 'Öffnet einen prüfbaren Entwurf für einen ausdrücklich gewünschten Rückruf oder eine Probefahrt. Das Werkzeug versendet keine E-Mail.',
  parameters: {
    type: 'object',
    additionalProperties: false,
    properties: {
      kind: { type: 'string', enum: Object.keys(goals) },
      vehicle_id: { type: 'string', description: 'Bestätigte öffentliche Inseratsnummer, qr bei ausdrücklichem Bezug zum gescannten Fahrzeug, sonst leer.' }
    },
    required: ['kind', 'vehicle_id']
  }
};

const instructions = 'Nur wenn der Kunde ausdrücklich einen Rückruf durch das Autohaus oder eine Probefahrt wünscht, rufen Sie kontaktentwurf auf. Einfache Fragen zu Kontakt oder Probefahrten lösen keinen Entwurf aus. Fordern Sie den Kunden auf, Rückrufnummer und optionale Angaben im Formular zu prüfen und dort ausdrücklich zu bestätigen. Fragen Sie nicht nach Kontaktdaten im Sprachgespräch und übergeben Sie an kontaktentwurf ausschließlich die beiden vorgesehenen Felder. Melden Sie vor der Bestätigung keinen Versand und sagen Sie keinen Termin zu.';

function configured() {
  return process.env.ROLFI_NOTE_ENABLED === 'true' &&
    Boolean(process.env.ROLFI_REPORT_URL && process.env.ROLFI_REPORT_TOKEN);
}

async function propose(call, raw, isCurrent) {
  let args;
  try { args = JSON.parse(raw); } catch { return null; }
  if (!call.noteReview || call.note || !args || !Object.hasOwn(goals, args.kind) ||
      typeof args.vehicle_id !== 'string' || (args.vehicle_id && args.vehicle_id !== 'qr' && !inventory.listingId(args.vehicle_id)) ||
      Object.keys(args).some(key => key !== 'kind' && key !== 'vehicle_id')) return null;
  let vehicle;
  const id = args.vehicle_id === 'qr' ? call.vehicleId : args.vehicle_id;
  if (id) {
    const result = await inventory.lookup(id, '{"aktion":"qr"}');
    if (result.status !== 'gefunden') return null;
    const { marke, modell } = result.fahrzeug;
    vehicle = { id, label: [marke, modell].filter(Boolean).join(' ') };
  }
  if (!isCurrent() || call.note || call.lifetime.signal.aborted) return null;
  const draft = { id: randomUUID(), goal: goals[args.kind], vehicle };
  call.note = { draft };
  return draft;
}

function cleanField(value, limit) {
  if (typeof value !== 'string' || value.length > limit || /[\u0000-\u001f\u007f]/u.test(value)) return null;
  return value.trim();
}

async function review(call, request) {
  const note = call?.note;
  if (!call?.noteReview || !note || note.draft?.id !== request.draftId) {
    return { status: 404, sent: false };
  }
  if (request.action === 'discard') {
    if (note.delivery) return { status: 409, sent: false };
    call.note = null;
    return { status: 200, sent: false };
  }
  if (request.action !== 'confirm') return { status: 400, sent: false };
  if (note.delivery) return note.delivery;
  const phone = cleanField(request.phone, 32);
  const name = cleanField(request.name, 80);
  const time = cleanField(request.time, 80);
  const digits = phone?.replace(/\D/g, '').length;
  if (!phone || !/^\+?[\d ()/.-]+$/u.test(phone) || digits < 5 || digits > 18 || name === null || time === null) {
    return { status: 400, sent: false };
  }
  const { goal, vehicle } = note.draft;
  const report = { customer_goal: goal, phone, name, desired_appointment: time,
    vehicle_reference: vehicle?.id || '', interested_vehicle: vehicle?.label || '' };
  note.delivery = (async () => {
    try {
      const result = await fetch(process.env.ROLFI_REPORT_URL, {
        method: 'POST', redirect: 'error', signal: AbortSignal.timeout(12000),
        headers: { authorization: 'Bearer ' + process.env.ROLFI_REPORT_TOKEN, 'content-type': 'application/json' },
        body: JSON.stringify({ id: note.draft.id, report })
      });
      if (result.ok && (await result.json()).sent === true) {
        note.draft = { id: note.draft.id };
        return { status: 200, sent: true };
      }
    } catch { /* No customer fields in diagnostics. */ }
    note.delivery = null;
    return { status: 502, sent: false };
  })();
  return note.delivery;
}

module.exports = { configured, instructions, tool, propose, review };
