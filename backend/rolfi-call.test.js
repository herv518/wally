const { test } = require('node:test');
const assert = require('node:assert/strict');
const { cleanConsultationReply, startCall, getCall } = require('./rolfi-call');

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
    '9.535 Kilometer.', 'Lust auf ein kurzes Autoquiz?',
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

test('legacy, missing and unknown modes cannot open a Rolfi call', t => {
  const network = t.mock.method(globalThis, 'fetch', async () => { throw Error('Unexpected outbound request'); });
  const origin = 'https://key2drive.de';
  for (const request of [{}, undefined, null, '20044', { mode: 'entertainment' }, { mode: 'unknown' }]) {
    const result = startCall(origin, request);
    assert.equal(result.status, 410);
    assert.equal(result.id, undefined);
    assert.equal(getCall(result.id, origin), null);
  }
  assert.equal(network.mock.callCount(), 0);
});
