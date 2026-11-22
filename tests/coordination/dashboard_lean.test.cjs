'use strict';

const assert = require('node:assert/strict');
const {test} = require('node:test');
const {LEAN_SETTINGS, LEAN_LANES, leanDraft, leanSettingChanges, leanJobActions} = require('../../src/formal_geyser/coordination/dashboard.js');

const setting = (value, configured = value, extra = {}) => ({value, configured, source: value === configured ? 'config' : 'operator', ...extra});
const settings = {
  integrator_first: setting(false), integrator_threads: setting(16), integrator_min_threads: setting(null),
  integrator_spare_threads: setting(0), validation_threads: setting(4), validation_idle_threads: setting(null),
  validation_slots: setting(8), per_owner: setting(2), compile_threads: setting(2),
  compile_permits: setting(false, false, {running: false}), paused_lanes: {value: [], configured: [], source: 'config'},
};

test('the page shows each setting the service lets the operator change', () => {
  assert.deepEqual(LEAN_SETTINGS.map(item => item.name).sort(), Object.keys(settings).filter(name => name !== 'paused_lanes').sort());
  assert.deepEqual(LEAN_LANES.map(item => item[0]), ['integrator', 'interactive', 'official']);
  const draft = leanDraft(settings);
  assert.equal(draft.integrator_first, false);
  assert.equal(draft.integrator_threads, '16');
  assert.equal(draft.integrator_min_threads, '');  // Not set: a quarter of the machine.
  assert.deepEqual(draft.paused_lanes, []);
  assert.deepEqual(leanDraft(undefined).paused_lanes, []);
});

test('only what the operator changed is sent, and an emptied number goes back to project.toml', () => {
  const draft = leanDraft(settings);
  assert.deepEqual(leanSettingChanges(settings, draft), {changes: {}, error: null});
  Object.assign(draft, {integrator_first: true, integrator_threads: ' 32 ', integrator_min_threads: '16', compile_permits: true,
    paused_lanes: ['official', 'interactive']});
  assert.deepEqual(leanSettingChanges(settings, draft).changes, {integrator_first: true, integrator_threads: 32,
    integrator_min_threads: 16, compile_permits: true, paused_lanes: ['interactive', 'official']});
  const changed = {...settings, integrator_threads: setting(32, 16), paused_lanes: {value: ['official'], configured: [], source: 'operator'}};
  const emptied = {...leanDraft(changed), integrator_threads: '', paused_lanes: []};
  assert.deepEqual(leanSettingChanges(changed, emptied).changes, {integrator_threads: null, paused_lanes: []});
});

test('a value that is not a whole number in range sends nothing', () => {
  for (const [name, value] of [['integrator_threads', '0'], ['validation_threads', '2.5'], ['per_owner', 'many'],
    ['integrator_spare_threads', '-1'], ['compile_threads', '5000']]) {
    const result = leanSettingChanges(settings, {...leanDraft(settings), integrator_first: true, [name]: value});
    assert.deepEqual(result.changes, {});
    assert.match(result.error, /whole number/);
  }
  assert.equal(leanSettingChanges(settings, {...leanDraft(settings), integrator_spare_threads: '0'}).error, null);
});

test('what the operator can do with one check follows its state', () => {
  const labels = job => leanJobActions(job).map(item => item.label);
  assert.deepEqual(labels({id: 'a', state: 'queued', lane: 'official'}), ['Pin first', 'Hold', 'Threads…', 'Cancel']);
  assert.deepEqual(labels({id: 'a', state: 'queued', lane: 'official', pinned: true, paused: true}),
    ['Unpin', 'Let it run', 'Threads…', 'Cancel']);
  assert.deepEqual(labels({id: 'a', state: 'running', lane: 'integrator'}), ['Freeze', 'Threads…', 'Start over', 'Cancel']);
  assert.deepEqual(labels({id: 'a', state: 'suspended', lane: 'official', paused: true}),
    ['Let it run', 'Threads…', 'Start over', 'Cancel']);
  const actions = Object.fromEntries(leanJobActions({id: 'a', state: 'running', lane: 'official', most: 4}).map(item => [item.action, item]));
  assert.deepEqual(actions.pause.payload, {paused: true});
  assert.equal(actions.threads.ask, 'threads');
  assert.match(actions.threads.title, /now 4/);
  // Cancelling a validation fails whoever waits for it: the page asks first, and says so.
  assert.match(actions.cancel.confirm, /validated again/);
  assert.match(actions.requeue.confirm, /kept/);
  assert.doesNotMatch(leanJobActions({id: 'b', state: 'queued', lane: 'interactive'}).at(-1).confirm, /validated again/);
});
