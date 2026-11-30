const { test } = require('node:test');
const assert = require('node:assert/strict');
const { cleanConsultationReply, startCall, getCall, endCall } = require('./rolfi-call');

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

test('entertainment calls accept no listing or contact handoff, even on repeated hangup', t => {
  const network = t.mock.method(globalThis, 'fetch', async () => { throw Error('Unexpected outbound request'); });
  const origin = 'https://key2drive.de';
  for (let i = 0; i < 105; i++) {
    const { id, status, mode } = startCall(origin, '20044');
    assert.equal(status, 200);
    assert.equal(mode, 'entertainment');
    const call = getCall(id, origin);
    assert.ok(call);
    assert.equal(getCall(id, 'https://example.org'), null);
    assert.equal(call.messages, undefined);
    assert.equal(call.listing, undefined);
    endCall(call);
    endCall(call);
    assert.equal(call.lifetime.signal.aborted, true);
    assert.equal(getCall(id, origin), null);
  }
  assert.equal(network.mock.callCount(), 0);
});
