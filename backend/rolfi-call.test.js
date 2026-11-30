const { test } = require('node:test');
const assert = require('node:assert/strict');
const { cleanConsultationReply, upsertUserTranscript, addMessage } = require('./rolfi-call');

test('a factual answer ends after the fact across common handoff variants', () => {
  for (const ending of [
    'Das Wort ist an Ihnen.', 'Das Wort liegt jetzt wieder bei Ihnen.',
    'Nun haben Sie das Wort.', 'Sie sind dran.', 'Möchten Sie dazu noch etwas wissen?',
    'Möchten Sie noch etwas dazu erfahren?', 'Haben Sie dazu noch Fragen?'
  ]) {
    assert.equal(cleanConsultationReply('Sechs Gänge. ' + ending), 'Sechs Gänge.');
  }
  assert.equal(cleanConsultationReply('Sechs Gänge, das Wort ist an Ihnen.'), 'Sechs Gänge.');
  assert.equal(cleanConsultationReply('Das Wort ist an Ihnen.'), '');
});

test('specific follow-ups, quoted phrases and numerical facts keep their wording', () => {
  for (const reply of [
    '9.535 Kilometer.', 'Welche Rückrufnummer dürfen wir notieren?',
    'Haben Sie dazu noch Fragen zur Anhängelast?',
    'Mit „Das Wort ist an Ihnen“ ist gemeint, dass Sie sprechen können.'
  ]) assert.equal(cleanConsultationReply(reply), reply);
});

test('provider segment annotations never repeat or swallow the actual fact', () => {
  const fact = 'Der Seat hat 9.535 Kilometer.';
  const tagged = '<response_segment_0_already_spoken>' + fact + '</response_segment_0_already_spoken>';
  assert.equal(cleanConsultationReply(fact + ' ' + tagged), fact);
  assert.equal(cleanConsultationReply(tagged), fact);
});

test('cumulative corrections update the same caller turn in place for the telephone note', () => {
  const call = { messages: [] };
  upsertUserTranscript(call, 'Ich wünsche einen Rückruf zur', 'first');
  addMessage(call, 'assistant', 'Um welches Auto geht es?', 'answer');
  upsertUserTranscript(call, 'Ich wünsche einen Rückruf zur Probefahrt.', 'first');
  upsertUserTranscript(call, 'Es geht um den Seat.', 'second');
  upsertUserTranscript(call, 'Den Seat Ibiza.', 'second');
  assert.deepEqual(call.messages.map(entry => entry.content), [
    'Ich wünsche einen Rückruf zur Probefahrt.', 'Um welches Auto geht es?', 'Den Seat Ibiza.'
  ]);
});
