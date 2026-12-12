'use strict';

const assert = require('node:assert/strict');
const {randomUUID} = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');
const {test} = require('node:test');
const vm = require('node:vm');
const {arrangeMembers, agentDraft, agentSettingCommands, rotationDraft, rotationSettingCommands, rotationSources,
  profileRows, profileBadge, profileHistoryRows, durationLabel, keyRows,
  pollsToSkip, projectStatus, poolDescription, roleBackendSummary} = require('../../src/formal_geyser/coordination/dashboard.js');

const directory = path.resolve(__dirname, '../../src/formal_geyser/coordination');
const source = fs.readFileSync(path.join(directory, 'dashboard.js'), 'utf8');
const markup = fs.readFileSync(path.join(directory, 'dashboard.html'), 'utf8');

// Enough DOM to run the dashboard script and its handlers; requests are synthetic.
class Element {
  constructor(tag = 'div') {
    this.tag = tag; this.children = []; this.parent = null; this.dataset = {}; this.style = {};
    this.attributes = {}; this.events = {}; this.className = ''; this.value = '';
    this.open = false; this.disabled = false; this.scrollTop = 0; this.scrollLeft = 0;
    this.scrollHeight = 500; this.clientHeight = 500;
    this.classList = {
      contains: name => this.className.split(' ').includes(name),
      toggle: (name, force) => {
        const enabled = force ?? !this.classList.contains(name);
        const classes = new Set(this.className.split(' ').filter(Boolean));
        if (enabled) classes.add(name); else classes.delete(name);
        this.className = [...classes].join(' '); return enabled;
      },
      add: name => this.classList.toggle(name, true),
      remove: name => this.classList.toggle(name, false),
    };
  }
  get textContent() { return this.children.map(child => child instanceof Element ? child.textContent : String(child)).join(''); }
  set textContent(value) { this.replaceChildren(String(value)); }
  append(...children) {
    for (const child of children) if (child instanceof Element) child.parent = this;
    this.children.push(...children);
  }
  replaceChildren(...children) { this.children = []; this.append(...children); }
  setAttribute(name, value) { this.attributes[name] = String(value); }
  addEventListener(name, callback) { (this.events[name] ||= []).push(callback); }
  dispatchEvent(event) { for (const callback of this.events[event.type] || []) callback(event); }
  getBoundingClientRect() { return {top: 0}; }
  close() { this.open = false; this.dispatchEvent({type: 'close'}); }
  showModal() { this.open = true; }
  matches(selector) { return this.tag === selector; }
  querySelectorAll(selector) {
    return this.children.flatMap(child => child instanceof Element
      ? [...(child.matches(selector) ? [child] : []), ...child.querySelectorAll(selector)] : []);
  }
  querySelector(selector) { return this.querySelectorAll(selector)[0] || null; }
  closest() { return null; }
}

const settle = () => new Promise(resolve => setImmediate(resolve));
const person = (number, extra = {}) => ({id: 'w' + number, kind: 'ordinary', worker_number: number,
  display_name: 'Worker ' + number, state: 'idle', work_intention: 'idle', backend: 'codex', ...extra});
const backendStatus = () => ({new_worker_backend: 'codex', new_worker_source: 'plan',
  next_worker: {number: 9, backend: 'codex'},
  role_models: {worker: {codex: {model: 'gpt-6-astra', effort: 'xhigh', source: 'config'},
    claude: {model: 'claude-opus-5-5', effort: 'xhigh', source: 'config'}},
  review: {codex: {model: 'gpt-6-astra', effort: 'max', source: 'config'}},
  integrator: {codex: {model: 'gpt-6-astra', effort: 'max', source: 'config'}}},
  decision_model: {model: 'gpt-6.1-sol', effort: 'high', source: 'config'},
  waker_model: {model: 'gpt-6.1-sol', effort: 'low', source: 'config'},
  answer_deadline: {minutes: 60, source: 'config'}, missing_choices: [],
  sessions: {codex: {live: 3, limit: 60, source: 'config'}, claude: {live: 0, limit: 12, source: 'config'}},
  rotation: {mode: 'aggressive', source: 'operator', new_workers: {choice: null, mode: 'aggressive', source: 'project'},
    idle_by_backend: {codex: {minutes: 40, source: 'config'}, claude: {minutes: 40, source: 'config'}},
    context_by_backend: {codex: {tokens: 100000, source: 'default'}, claude: {tokens: 130000, source: 'default'}}}});
const catalog = () => ({models: [
  {id: 'gpt-6-astra', name: 'GPT-6 Astra', efforts: [{id: 'high'}, {id: 'xhigh'}, {id: 'max'}], default_effort: 'xhigh'},
  {id: 'gpt-6.1-sol', name: 'GPT-6.1 Sol', efforts: [{id: 'low'}, {id: 'high'}], default_effort: 'high'}],
authentication_required: false});

function harness(workers, {setup = false} = {}) {
  const elements = new Map();
  for (const [, tag, attributes, id] of markup.matchAll(/<([a-z]+)([^>]*\bid="([^"]+)"[^>]*)>/g)) {
    const element = new Element(tag);
    element.id = id; element.className = attributes.match(/class="([^"]*)"/)?.[1] || '';
    element.open = /\bopen(?:\s|$)/.test(attributes); elements.set(id, element);
  }
  const el = id => { assert.ok(elements.has(id), 'Missing markup element: ' + id); return elements.get(id); };
  const state = {overview: {name: 'Synthetic project', task_count: 0, tasks: [], workers, requests: [],
    runs: setup ? [] : [{id: 'run', state: 'running'}], drivers: {}, delivery_holds: []}, backend: backendStatus(), starts: []};
  const commands = []; let refresh;
  const context = vm.createContext({document: {getElementById: el,
    createElement: tag => new Element(tag), querySelectorAll: () => [], body: new Element('body'),
    addEventListener() {}},
    sessionStorage: {getItem: () => '', setItem() {}, removeItem() {}},
    crypto: {randomUUID}, TextEncoder, Event: class { constructor(type) { this.type = type; } },
    setInterval(callback) { refresh = callback; }, setTimeout, clearTimeout, location: {reload() {}}, confirm: () => true,
    async fetch(url, options) {
      let result;
      if (options.method === 'POST' && url === '/v1/setup/start') {
        state.starts.push(JSON.parse(options.body));
        result = {task_id: 't0', run_id: 'run', replayed: false, armed: true, driving: true};
      } else if (options.method === 'POST' && url.startsWith('/v1/runtime/claude-keys/')) {
        (state.keyPosts ||= []).push([url, JSON.parse(options.body)]);
        result = state.keys;
      } else if (options.method === 'POST') {
        assert.equal(url, '/v1/commands');
        const body = JSON.parse(options.body);
        commands.push([body.name, body.payload]);
        result = {};
      } else if (url === '/v1/overview?compact=true') result = state.overview;
      else if (url === '/v1/runtime/backend') result = state.backend;
      else if (url === '/v1/runtime/claude-profiles') result = state.claude;
      else if (url === '/v1/runtime/codex-profiles') result = state.codex;
      else if (url === '/v1/runtime/claude-keys') result = state.keys;
      else if (url === '/v1/retired-workers') { state.retiredReads = (state.retiredReads || 0) + 1; result = state.retired; }
      else if (state.details?.[url]) result = state.details[url];
      else if (url === '/v1/setup/models') result = catalog();
      else if (url === '/v1/setup' && setup) result = {project_id: 'p', can_configure: true, reason: null, task: null,
        settings: {model: 'gpt-6-astra', effort: 'xhigh'}, repository: {enabled: true, initialized: false}, run: null,
        can_drive: false, receipt: null};
      else if (url === '/v1/setup') result = {project_id: 'p', can_configure: false, reason: 'This project already has a run.',
        task: {id: 't0', objective: 'Goal', revision: 1}, settings: {model: 'gpt-6-astra', effort: 'xhigh'},
        repository: {enabled: true, initialized: true}, run: {id: 'run', state: 'running'}, can_drive: false, receipt: null};
      else if (/^\/v1\/workers\//.test(url)) result = url.includes('/messages')
        ? {messages: [], delivery_updates: [], next_after: 0, has_more: false} : {sessions: []};
      else if (url.startsWith('/v1/')) result = {};
      return {ok: true, json: async () => result, headers: {get: () => null}};
    },
  });
  vm.runInContext(source, context);
  return {el, state, commands, load: settle, refresh: () => refresh(),
    names: () => el('worker-list').querySelectorAll('strong').map(item => item.textContent)};
}

test('members sort either way within a group and filter by state, backend and text', () => {
  const members = [person(3), person(1, {backend: 'claude', active_attempt: 'a', state: 'running'}), person(10), person(2, {backend: 'claude'})];
  const names = list => list.map(item => item.display_name);
  assert.deepEqual(names(arrangeMembers(members)), ['Worker 1', 'Worker 2', 'Worker 3', 'Worker 10']);
  assert.deepEqual(names(arrangeMembers(members, {descending: true})), ['Worker 10', 'Worker 3', 'Worker 2', 'Worker 1']);
  assert.deepEqual(names(arrangeMembers(members, {backend: 'claude'})), ['Worker 1', 'Worker 2']);
  assert.deepEqual(names(arrangeMembers(members, {state: 'Working'})), ['Worker 1']);
  assert.deepEqual(names(arrangeMembers(members, {state: 'Idle', backend: 'codex', descending: true})), ['Worker 10', 'Worker 3']);
  assert.deepEqual(names(arrangeMembers(members, {query: 'worker 1'})), ['Worker 1', 'Worker 10']);
  // A worker recorded before backends were reported is on Codex.
  assert.equal(arrangeMembers([{...person(4), backend: undefined}], {backend: 'codex'}).length, 1);
});

test('saving sends only what changed and refuses an invalid session limit', () => {
  const status = backendStatus(), draft = agentDraft(status);
  assert.deepEqual(agentSettingCommands(status, draft), []);
  draft.nextBackend = 'claude';
  draft.models.worker_claude = {model: ' claude-sonnet-5-5 ', effort: 'high'};
  draft.models.review_codex.effort = 'xhigh';
  draft.models.integrator_codex.model = 'gpt-6.1-sol';
  draft.dispatcher = {model: 'gpt-6-astra', effort: 'high'};
  draft.waker = {model: 'gpt-6-astra', effort: 'high'};
  draft.deadline = ' 45 ';
  draft.usageRecording = 'off';
  draft.sessions = {codex: '40', claude: '12'};
  assert.deepEqual(agentSettingCommands(status, draft), [
    ['runtime.select_backend', {backend: 'claude'}],
    ['runtime.set_role_model', {role: 'worker', backend: 'claude', model: 'claude-sonnet-5-5', effort: 'high', apply_to_existing: false}],
    ['runtime.set_role_model', {role: 'review', backend: 'codex', model: 'gpt-6-astra', effort: 'xhigh', apply_to_existing: false}],
    ['runtime.set_role_model', {role: 'integrator', backend: 'codex', model: 'gpt-6.1-sol', effort: 'max', apply_to_existing: false}],
    ['runtime.set_decision_model', {model: 'gpt-6-astra', effort: 'high'}],
    ['runtime.set_waker_model', {model: 'gpt-6-astra', effort: 'high'}],
    ['runtime.set_answer_deadline', {minutes: 45}],
    ['runtime.set_usage_recording', {mode: 'off'}],
    ['runtime.set_concurrency', {backend: 'codex', sessions: 40}]]);
  // Rotation settings are the Rotation tab's: this panel neither holds nor sends them.
  assert.deepEqual(Object.keys(agentDraft(status)).filter(key => /idle|rotation|context/i.test(key)), []);
  assert.deepEqual(agentSettingCommands(status, {...agentDraft(status), ...rotationDraft(status),
    idle: {codex: '0', claude: '5'}, context: {codex: '50000', claude: ''}, newWorkerRotation: 'conservative'}), []);
  // The Waker needs both choices, and the deadline whole minutes.
  assert.throws(() => agentSettingCommands(status, {...agentDraft(status), waker: {model: 'gpt-6-astra', effort: ''}}), /Waker/);
  // Usage is recorded as it comes unless the status says otherwise; an unknown mode is not sent.
  assert.equal(agentDraft(status).usageRecording, 'live');
  assert.equal(agentDraft({...status, usage_recording: {mode: 'turn', source: 'operator'}}).usageRecording, 'turn');
  assert.throws(() => agentSettingCommands(status, {...agentDraft(status), usageRecording: 'sometimes'}), /usage/);
  for (const deadline of ['', '0', '1.5', '43201']) {
    assert.throws(() => agentSettingCommands(status, {...agentDraft(status), deadline}), /answer deadline/);
  }
  // An emptied Claude model leaves the choice to project.toml; no limit is -1, and 0 starts no worker.
  const cleared = agentDraft(status);
  cleared.models.worker_claude.model = '';
  cleared.sessions = {codex: '0', claude: '-1'};
  assert.deepEqual(agentSettingCommands(status, cleared), [
    ['runtime.set_role_model', {role: 'worker', backend: 'claude', model: null, effort: 'xhigh', apply_to_existing: false}],
    ['runtime.set_concurrency', {backend: 'codex', sessions: 0}],
    ['runtime.set_concurrency', {backend: 'claude', sessions: -1}]]);
  for (const value of ['-2', '-0', '2.5', 'ten', '2000']) {
    assert.throws(() => agentSettingCommands(status, {...agentDraft(status), sessions: {codex: value, claude: '12'}}));
  }
  // Ticked alone, it is sent only while existing workers keep earlier choices.
  const ticked = agentDraft(status);
  ticked.models.worker_codex.existing = true;
  assert.deepEqual(agentSettingCommands(status, ticked), []);
  const keeping = {...status, role_models: {...status.role_models, worker: {...status.role_models.worker,
    codex: {...status.role_models.worker.codex, kept_by_existing: 4}}}};
  assert.deepEqual(agentSettingCommands(keeping, ticked), [
    ['runtime.set_role_model', {role: 'worker', backend: 'codex', model: 'gpt-6-astra', effort: 'xhigh', apply_to_existing: true}]]);
  // The project having no limit reads as -1; a limit of 0 stays 0.
  assert.equal(agentDraft({...status, sessions: {codex: {limit: null}, claude: {limit: 12}}}).sessions.codex, '-1');
  assert.equal(agentDraft({...status, sessions: {codex: {limit: 0}, claude: {limit: 12}}}).sessions.codex, '0');
});

test('the workers per task are one unless the status says two, and only a change is sent', () => {
  const status = backendStatus();
  // Single-worker is the default, also for a status from a service that does not report it.
  assert.equal(agentDraft(status).teamMode, 'single-worker');
  assert.equal(agentDraft({...status, team_mode: {mode: 'two-worker', source: 'operator'}}).teamMode, 'two-worker');
  assert.deepEqual(agentSettingCommands(status, agentDraft(status)), []);
  assert.deepEqual(agentSettingCommands(status, {...agentDraft(status), teamMode: 'two-worker'}),
    [['runtime.set_team_mode', {mode: 'two-worker'}]]);
  const two = {...status, team_mode: {mode: 'two-worker', source: 'config'}};
  assert.deepEqual(agentSettingCommands(two, {...agentDraft(two), teamMode: 'single-worker'}),
    [['runtime.set_team_mode', {mode: 'single-worker'}]]);
  assert.throws(() => agentSettingCommands(status, {...agentDraft(status), teamMode: 'pair'}), /workers per task/);
});

test('every contribution is reviewed unless the status says otherwise, and only a change is sent', () => {
  const status = backendStatus();
  // All is the default, also for a status from a service that does not report the scope.
  assert.equal(agentDraft(status).reviewScope, 'all');
  assert.equal(agentDraft({...status, review_scope: {scope: 'none', source: 'operator'}}).reviewScope, 'none');
  assert.deepEqual(agentSettingCommands(status, agentDraft(status)), []);
  assert.deepEqual(agentSettingCommands(status, {...agentDraft(status), reviewScope: 'definitions'}),
    [['runtime.set_review_scope', {scope: 'definitions'}]]);
  const lenient = {...status, review_scope: {scope: 'none', source: 'config'}};
  assert.deepEqual(agentSettingCommands(lenient, {...agentDraft(lenient), reviewScope: 'all'}),
    [['runtime.set_review_scope', {scope: 'all'}]]);
  assert.throws(() => agentSettingCommands(status, {...agentDraft(status), reviewScope: 'some'}), /contributions are reviewed/);
});

test('the Task pool speaks of recruiting only in the two-worker mode', () => {
  assert.doesNotMatch(poolDescription('single-worker'), /recruit/);
  assert.doesNotMatch(poolDescription(undefined), /recruit/);
  assert.match(poolDescription('two-worker'), /A running task may also be recruiting\.$/);
  assert.ok(poolDescription('two-worker').startsWith(poolDescription('single-worker')));
});

test("the Integrator's batch rule is saved, emptied to its default, and checked", () => {
  const status = {...backendStatus(), integrator_batch: {delay_minutes: 13, threshold: 5,
    source: {delay_minutes: 'config', threshold: 'config'}}};
  const draft = agentDraft(status);
  assert.deepEqual(draft.batch, {delay: '13', threshold: '5'});
  assert.deepEqual(agentSettingCommands(status, draft), []);
  draft.batch = {delay: '30', threshold: '8'};
  assert.deepEqual(agentSettingCommands(status, draft), [
    ['runtime.set_integrator_batch', {delay_minutes: 30, threshold: 8}]]);
  draft.batch = {delay: '', threshold: '5'};
  assert.deepEqual(agentSettingCommands(status, draft), [
    ['runtime.set_integrator_batch', {delay_minutes: null, threshold: 5}]]);
  for (const batch of [{delay: '-1', threshold: '5'}, {delay: '20000', threshold: '5'},
    {delay: '13', threshold: '0'}, {delay: '13', threshold: '2.5'}]) {
    assert.throws(() => agentSettingCommands(status, {...agentDraft(status), batch}));
  }
});

test('the Rotation tab sends only the rotation settings that changed and refuses invalid ones', () => {
  const status = backendStatus(), draft = rotationDraft(status);
  assert.deepEqual(draft, {mode: 'aggressive', newWorkerRotation: '', idle: {codex: '40', claude: '40'},
    context: {codex: '100000', claude: '130000'}});
  assert.deepEqual(rotationSettingCommands(status, draft), []);
  // The project mode is saved by itself, and only one of the two modes is taken.
  assert.deepEqual(rotationSettingCommands(status, {...draft, mode: 'conservative'}), [
    ['runtime.set_rotation_mode', {mode: 'conservative'}]]);
  for (const mode of ['', 'project', 'always']) {
    assert.throws(() => rotationSettingCommands(status, {...rotationDraft(status), mode}), /project mode/);
  }
  draft.mode = 'conservative';
  draft.newWorkerRotation = 'conservative';
  draft.idle = {codex: '0', claude: '40'};
  draft.context = {codex: '100000', claude: ' 145000 '};
  assert.deepEqual(rotationSettingCommands(status, draft), [
    ['runtime.set_rotation_mode', {mode: 'conservative'}],
    ['runtime.set_new_worker_rotation', {mode: 'conservative'}],
    ['runtime.set_rotation_idle', {backend: 'codex', minutes: 0}],
    ['runtime.set_rotation_context', {backend: 'claude', tokens: 145000}]]);
  // Emptied, each returns to what the project or the plan gives.
  const chosen = {...status, rotation: {...status.rotation,
    new_workers: {choice: 'aggressive', mode: 'aggressive', source: 'operator'},
    idle_by_backend: {codex: {minutes: 720, source: 'operator'}, claude: {minutes: 40, source: 'config'}},
    context_by_backend: {codex: {tokens: 90000, source: 'config'}, claude: {tokens: 160000, source: 'operator'}}}};
  assert.deepEqual(rotationDraft(chosen), {mode: 'aggressive', newWorkerRotation: 'aggressive', idle: {codex: '720', claude: '40'},
    context: {codex: '90000', claude: '160000'}});
  assert.deepEqual(rotationSettingCommands(chosen, {mode: 'aggressive', newWorkerRotation: '', idle: {codex: '', claude: '40'},
    context: {codex: '90000', claude: ''}}), [
    ['runtime.set_new_worker_rotation', {mode: null}],
    ['runtime.set_rotation_idle', {backend: 'codex', minutes: null}],
    ['runtime.set_rotation_context', {backend: 'claude', tokens: null}]]);
  assert.throws(() => rotationSettingCommands(status, {...rotationDraft(status), newWorkerRotation: 'always'}), /new workers/);
  for (const value of ['-1', '2.5', 'ten', '20000']) {
    assert.throws(() => rotationSettingCommands(status, {...rotationDraft(status), idle: {codex: '40', claude: value}}), /Idle rotation/);
  }
  for (const value of ['19999', '1000001', '-100000', '100000.5', '1e5', 'large']) {
    assert.throws(() => rotationSettingCommands(status, {...rotationDraft(status), context: {codex: value, claude: '130000'}}),
      /rotation point/);
  }
  assert.deepEqual(rotationSettingCommands(status, {...rotationDraft(status), context: {codex: '20000', claude: '1000000'}}), [
    ['runtime.set_rotation_context', {backend: 'codex', tokens: 20000}],
    ['runtime.set_rotation_context', {backend: 'claude', tokens: 1000000}]]);
  // Where each value comes from: the operator, project.toml, or the built-in default.
  assert.deepEqual(rotationSources(status), {mode: 'aggressive', modeSource: 'your choice',
    newWorkers: 'project mode: aggressive', idle: {codex: 'project default', claude: 'project default'},
    context: {codex: 'default', claude: 'default'}});
  assert.deepEqual(rotationSources({rotation: {mode: 'conservative', source: 'config',
    new_workers: {choice: null, mode: 'aggressive', source: 'plan'},
    idle_by_backend: {codex: {minutes: 0, source: 'operator'}, claude: {minutes: 40, source: 'config'}},
    context_by_backend: {codex: {tokens: 90000, source: 'config'}, claude: {tokens: 160000, source: 'operator'}}}}),
  {mode: 'conservative', modeSource: 'project.toml', newWorkers: 'assignment plan: aggressive',
    idle: {codex: 'off · your choice', claude: 'project default'}, context: {codex: 'project.toml', claude: 'your choice'}});
  assert.equal(rotationSources(chosen).newWorkers, 'your choice');
  // Before the settings are read there is nothing to show or to send.
  assert.deepEqual(rotationDraft(null), {mode: '', newWorkerRotation: '', idle: {codex: '', claude: ''}, context: {codex: '', claude: ''}});
  assert.deepEqual(rotationSettingCommands(null, rotationDraft(null)), []);
});

test('the sidebar applies its order and filters to every refresh', async () => {
  const app = harness([person(3), person(1, {backend: 'claude'}), person(2, {active_attempt: 'a', state: 'running',
    work_intention: 'working', active_since: Date.now()})]);
  await app.load();
  assert.deepEqual(app.names(), ['Worker 1', 'Worker 2', 'Worker 3']);
  // Only states someone is in are offered.
  assert.deepEqual(app.el('worker-state-filter').children.map(option => option.value), ['', 'Working', 'Idle']);
  app.el('worker-sort').onclick();
  assert.deepEqual(app.names(), ['Worker 3', 'Worker 2', 'Worker 1']);
  assert.equal(app.el('worker-sort').attributes['aria-pressed'], 'true');
  app.el('worker-state-filter').value = 'Idle'; app.el('worker-state-filter').onchange();
  assert.deepEqual(app.names(), ['Worker 3', 'Worker 1']);
  assert.equal(app.el('worker-count').textContent, '(2/3)');
  app.el('worker-backend-filter').value = 'claude'; app.el('worker-backend-filter').onchange();
  assert.deepEqual(app.names(), ['Worker 1']);
  assert.equal(app.el('worker-count').textContent, '(1/3)');
  // A group the filters empty says so and offers to show everyone.
  app.el('worker-state-filter').value = 'Working'; app.el('worker-state-filter').onchange();
  const empty = app.el('worker-list').children[0];
  assert.match(empty.textContent, /^Hidden by the state or backend filter\. Show everyone$/);
  empty.children.at(-1).onclick();
  assert.deepEqual(app.names(), ['Worker 3', 'Worker 2', 'Worker 1']);
  assert.equal(app.el('worker-count').textContent, '(3)');
  assert.deepEqual(app.commands, []);
});

test('a worker switches backend at its next turn', async () => {
  const app = harness([person(1, {thread_id: 't', session_settings: {model: 'gpt-6-astra', effort: 'xhigh'}}),
    {...person(0), id: 'r1', kind: 'review', reviewer_number: 1, display_name: 'Reviewer 1'}]);
  await app.load();
  app.el('worker-list').children[0].onclick(); await settle();
  assert.equal(app.el('worker-backend-text').textContent, 'Backend: Codex · this conversation: gpt-6-astra · xhigh effort');
  assert.equal(app.el('worker-backend-button').textContent, 'Switch to Claude');
  await app.el('worker-backend-button').onclick();
  assert.deepEqual(app.commands, [['worker.select_backend', {worker_id: 'w1', backend: 'claude'}]]);
  app.state.overview = {...app.state.overview, workers: [{...app.state.overview.workers[0], requested_backend: 'claude'},
    app.state.overview.workers[1]]};
  await app.refresh(); await settle();
  assert.match(app.el('worker-backend-text').textContent, /moves to Claude at its next turn$/);
  assert.equal(app.el('worker-backend-button').textContent, 'Stay on Codex');
  // Reviewers stay on Codex: no switch is offered.
  app.el('reviewer-list').children[0].onclick(); await settle();
  assert.equal(app.el('worker-backend-button').classList.contains('hidden'), true);
});

test("a person's conversations follow the project rotation mode or get one of their own", async () => {
  const app = harness([person(1), person(2, {rotation_mode: 'aggressive'}),
    {...person(0), id: 'r1', kind: 'review', reviewer_number: 1, display_name: 'Reviewer 1'},
    {...person(0), id: 'd1', kind: 'dispatcher', display_name: 'Dispatcher'}]);
  await app.load();
  const select = app.el('worker-rotation-select'), text = app.el('worker-rotation-text');
  assert.equal(select.tag, 'select');
  assert.match(markup, /<select id="worker-rotation-select"[^>]*><option value="">Project mode<\/option><option value="conservative">Conservative<\/option><option value="aggressive">Aggressive<\/option><\/select>/);
  // A worker without a mode of its own follows the project's, which is named once it is read.
  app.el('worker-list').children[0].onclick(); await settle(); await settle();
  assert.equal(app.el('conversation-title').textContent, 'Worker 1');
  assert.equal(app.el('worker-rotation').classList.contains('hidden'), false);
  assert.equal(select.value, '');
  assert.equal(text.textContent, 'Conversation rotation: the project mode (aggressive)');
  select.value = 'conservative'; await select.onchange(); await settle();
  assert.deepEqual(app.commands, [['worker.set_rotation_mode', {worker_id: 'w1', mode: 'conservative'}]]);
  app.state.overview = {...app.state.overview, workers: [{...app.state.overview.workers[0], rotation_mode: 'conservative'},
    ...app.state.overview.workers.slice(1)]};
  await app.refresh(); await settle();
  assert.equal(text.textContent, 'Conversation rotation: conservative (its own mode)');
  assert.equal(select.value, 'conservative');
  assert.equal(select.disabled, false);
  // A worker with a mode of its own returns to the project's.
  app.el('worker-list').children[1].onclick(); await settle();
  assert.equal(app.el('conversation-title').textContent, 'Worker 2');
  assert.equal(select.value, 'aggressive');
  assert.equal(text.textContent, 'Conversation rotation: aggressive (its own mode)');
  select.value = ''; await select.onchange(); await settle();
  assert.deepEqual(app.commands.at(-1), ['worker.set_rotation_mode', {worker_id: 'w2', mode: null}]);
  // Reviewers have conversations to rotate as well.
  app.el('reviewer-list').children[0].onclick(); await settle();
  assert.equal(app.el('worker-rotation').classList.contains('hidden'), false);
  assert.equal(select.value, '');
});

test('a worker gets its own model and effort for its next conversation', async () => {
  const app = harness([person(1, {thread_id: 't', session_settings: {model: 'gpt-6-astra', effort: 'xhigh'}}),
    person(2, {backend: 'claude', own_model: 'claude-opus-5-5', own_effort: 'max'}),
    {...person(0), id: 'r1', kind: 'review', reviewer_number: 1, display_name: 'Reviewer 1'}]);
  app.state.backend = {...app.state.backend, claude_efforts: ['low', 'medium', 'high', 'xhigh', 'max'],
    claude_models: [{id: 'claude-fable-5-2', name: 'Claude Fable 5.2'}, {id: 'claude-opus-5-5', name: 'Claude Opus 5.5'}]};
  await app.load();
  app.el('worker-list').children[0].onclick(); await settle(); await settle();
  assert.equal(app.el('worker-model-text').textContent, "Next conversation on Codex: gpt-6-astra · xhigh effort (its role's choice).");
  assert.equal(app.el('worker-model-form').classList.contains('hidden'), true);
  // Changing it lists Codex's models; a model without the effort takes its default.
  app.el('worker-model-edit').onclick(); await settle(); await settle();
  assert.deepEqual(app.el('worker-model-model').children.map(option => option.value), ['gpt-6-astra', 'gpt-6.1-sol']);
  app.el('worker-model-model').value = 'gpt-6.1-sol'; app.el('worker-model-model').onchange();
  assert.equal(app.el('worker-model-effort').value, 'high');
  assert.equal(app.el('worker-model-clear').classList.contains('hidden'), true);
  await app.el('worker-model-save').onclick(); await settle();
  assert.deepEqual(app.commands.at(-1), ['worker.select_model', {worker_id: 'w1', model: 'gpt-6.1-sol', effort: 'high'}]);
  // Saved, the conversation in progress keeps its own.
  app.state.overview = {...app.state.overview, workers: [{...app.state.overview.workers[0], own_model: 'gpt-6.1-sol',
    own_effort: 'high'}, ...app.state.overview.workers.slice(1)]};
  await app.refresh(); await settle();
  assert.equal(app.el('worker-model-text').textContent,
    'Next conversation on Codex: gpt-6.1-sol · high effort (its own choice). The conversation in progress keeps its own.');
  // On Claude, the listed Claude models; its own choice can return to the role's.
  app.el('worker-list').children[1].onclick(); await settle(); await settle();
  assert.equal(app.el('worker-model-text').textContent, 'Next conversation on Claude: claude-opus-5-5 · max effort (its own choice).');
  app.el('worker-model-edit').onclick(); await settle();
  assert.deepEqual(app.el('worker-model-model').children.map(option => option.value), ['claude-fable-5-2', 'claude-opus-5-5']);
  assert.equal(app.el('worker-model-clear').classList.contains('hidden'), false);
  await app.el('worker-model-clear').onclick(); await settle();
  assert.deepEqual(app.commands.at(-1), ['worker.select_model', {worker_id: 'w2', model: null, effort: null}]);
  // Reviewers follow their role's choice.
  app.el('reviewer-list').children[0].onclick(); await settle();
  assert.equal(app.el('worker-model').classList.contains('hidden'), true);
});

test('project settings save choices for new conversations and session limits', async () => {
  const app = harness([person(1)]);
  await app.load();
  app.el('show-setup').onclick(); await settle(); await settle();
  assert.equal(app.el('agent-settings').classList.contains('hidden'), false);
  assert.equal(app.el('agent-worker-codex-model').value, 'gpt-6-astra');
  assert.deepEqual(app.el('agent-worker-codex-effort').children.map(option => option.value), ['high', 'xhigh', 'max']);
  assert.equal(app.el('agent-sessions-codex').value, '60');
  assert.equal(app.el('agent-sessions-codex-live').textContent, '3 running · project limit');
  assert.equal(app.el('agent-next-source').textContent, 'from the assignment plan');
  // A model without the chosen effort takes its default.
  app.el('agent-worker-codex-model').value = 'gpt-6.1-sol'; app.el('agent-worker-codex-model').onchange();
  assert.equal(app.el('agent-worker-codex-effort').value, 'high');
  app.el('agent-sessions-claude').value = '20'; app.el('agent-sessions-claude').oninput();
  app.el('agent-next-backend').value = 'claude'; app.el('agent-next-backend').onchange();
  // Rotation settings are the Rotation tab's: typed there without its Save, this panel's Save sends none.
  app.el('show-rotation').onclick(); await settle(); await settle();
  app.el('agent-idle-codex').value = '720'; app.el('agent-idle-codex').oninput();
  app.el('agent-new-worker-rotation').value = 'conservative'; app.el('agent-new-worker-rotation').onchange();
  app.el('rotation-context-claude').value = '150000'; app.el('rotation-context-claude').oninput();
  // Unticked by default; ticked, the new choice reaches existing workers too.
  assert.equal(app.el('agent-worker-codex-existing').checked, false);
  app.el('agent-worker-codex-existing').checked = true; app.el('agent-worker-codex-existing').onchange();
  await app.el('agent-settings-save').onclick(); await settle(); await settle();
  assert.deepEqual(app.commands, [
    ['runtime.select_backend', {backend: 'claude'}],
    ['runtime.set_role_model', {role: 'worker', backend: 'codex', model: 'gpt-6.1-sol', effort: 'high', apply_to_existing: true}],
    ['runtime.set_concurrency', {backend: 'claude', sessions: 20}]]);
  assert.match(app.el('agent-settings-state').textContent, /^Saved\. .*only where you ticked/);
  assert.equal(app.el('agent-worker-codex-existing').checked, false);  // Unticked again after saving.
  app.el('agent-sessions-codex').value = '-3'; app.el('agent-sessions-codex').oninput();
  await app.el('agent-settings-save').onclick(); await settle();
  assert.match(app.el('agent-settings-error').textContent, /whole number/);
  assert.equal(app.commands.length, 3);
  // The panel has no rotation rows of its own.
  const panel = markup.slice(markup.indexOf('id="agent-settings"'), markup.indexOf('id="claude-dialog"'));
  assert.ok(panel.length > 1000);
  assert.doesNotMatch(panel, /agent-idle-|agent-new-worker-rotation|rotation-context-/);
  assert.match(panel, /in the Rotation tab/);
});

test('project settings show the workers per task, with their source, and save a change', async () => {
  const app = harness([person(1)]);
  await app.load();
  app.el('show-setup').onclick(); await settle(); await settle();
  const select = app.el('agent-team-mode');
  assert.equal(select.tag, 'select');
  assert.equal(select.value, 'single-worker');
  assert.equal(app.el('agent-team-mode-source').textContent, '');  // The status reports none: the default.
  const panel = markup.slice(markup.indexOf('id="agent-settings"'), markup.indexOf('id="claude-dialog"'));
  assert.match(panel, /<option value="single-worker">One \(single-worker\)<\/option><option value="two-worker">Up to two \(two-worker\)<\/option>/);
  assert.match(panel, /id="agent-team-help"[^>]*>Single-worker: a task keeps the one worker that takes it/);
  select.value = 'two-worker'; select.onchange();
  app.state.backend = {...app.state.backend, team_mode: {mode: 'two-worker', source: 'operator', configured: 'single-worker'}};
  await app.el('agent-settings-save').onclick(); await settle(); await settle();
  assert.deepEqual(app.commands, [['runtime.set_team_mode', {mode: 'two-worker'}]]);
  assert.equal(select.value, 'two-worker');
  assert.equal(app.el('agent-team-mode-source').textContent, 'your choice');
  // A project whose mode is project.toml's says so.
  app.state.backend = {...app.state.backend, team_mode: {mode: 'two-worker', source: 'config', configured: 'two-worker'}};
  app.el('agent-settings-reload').onclick(); await settle(); await settle();
  assert.equal(app.el('agent-team-mode-source').textContent, 'project default');
});

test('project settings show which contributions are reviewed, beside the reviewers, and save a change', async () => {
  const app = harness([person(1)]);
  await app.load();
  app.el('show-setup').onclick(); await settle(); await settle();
  const select = app.el('agent-review-scope');
  assert.equal(select.tag, 'select');
  assert.equal(select.value, 'all');
  assert.equal(app.el('agent-review-scope-source').textContent, '');  // The status reports none: the default.
  const panel = markup.slice(markup.indexOf('id="agent-settings"'), markup.indexOf('id="claude-dialog"'));
  assert.match(panel, /<option value="all">All \(strict\)<\/option><option value="definitions">Only new or changed definitions and statements \(medium\)<\/option><option value="none">None \(lenient\)<\/option>/);
  assert.match(panel, /id="agent-review-scope-help"[^>]*>Contributions reviewed\. Strict: every contribution gets an independent reviewer/);
  // The row comes after the reviewers' rows and before the Integrator's.
  const at = name => panel.indexOf(name);
  assert.ok(at('agent-review-claude-existing-row') < at('id="agent-review-scope"'));
  assert.ok(at('id="agent-review-scope"') < at('The Integrator runs on'));
  select.value = 'definitions'; select.onchange();
  app.state.backend = {...app.state.backend, review_scope: {scope: 'definitions', source: 'operator', configured: 'all'}};
  await app.el('agent-settings-save').onclick(); await settle(); await settle();
  assert.deepEqual(app.commands, [['runtime.set_review_scope', {scope: 'definitions'}]]);
  assert.equal(select.value, 'definitions');
  assert.equal(app.el('agent-review-scope-source').textContent, 'your choice');
  app.state.backend = {...app.state.backend, review_scope: {scope: 'none', source: 'config', configured: 'none'}};
  app.el('agent-settings-reload').onclick(); await settle(); await settle();
  assert.equal(select.value, 'none');
  assert.equal(app.el('agent-review-scope-source').textContent, 'project default');
});

test('before the first run, Start saves the chosen workers per task first', async () => {
  const app = harness([], {setup: true});
  await app.load();
  app.el('show-setup').onclick(); for (let i = 0; i < 6; i += 1) await settle();
  assert.equal(app.el('agent-team-mode').value, 'single-worker');
  app.el('agent-team-mode').value = 'two-worker'; app.el('agent-team-mode').onchange();
  assert.deepEqual(app.commands, []);  // Nothing is sent before Start.
  app.el('setup-goal').value = 'Prove it.'; app.el('setup-goal').oninput();
  app.el('setup-form').onsubmit({preventDefault() {}}); for (let i = 0; i < 8; i += 1) await settle();
  assert.deepEqual(app.commands, [['runtime.set_team_mode', {mode: 'two-worker'}]]);
  assert.equal(app.state.starts.length, 1);
});

test('workers on Claude choose from the listed Claude models, as Codex rows do', async () => {
  const app = harness([person(1)]);
  app.state.backend = {...app.state.backend, claude_efforts: ['low', 'medium', 'high', 'xhigh', 'max'],
    claude_models: [{id: 'claude-fable-5-2', name: 'Claude Fable 5.2'}, {id: 'claude-opus-5-5', name: 'Claude Opus 5.5'},
      {id: 'claude-sonnet-5-5', name: 'Claude Sonnet 5.5'}]};
  await app.load();
  app.el('show-setup').onclick(); await settle(); await settle();
  const model = app.el('agent-worker-claude-model');
  assert.equal(model.tag, 'select');  // A list, not a text field that filters its suggestions by what it holds.
  assert.deepEqual(model.children.map(option => option.value), ['claude-fable-5-2', 'claude-opus-5-5', 'claude-sonnet-5-5']);
  assert.equal(model.children[0].textContent, 'Claude Fable 5.2');
  assert.equal(model.value, 'claude-opus-5-5');
  model.value = 'claude-fable-5-2'; model.onchange();
  await app.el('agent-settings-save').onclick(); await settle(); await settle();
  assert.deepEqual(app.commands, [['runtime.set_role_model', {role: 'worker', backend: 'claude', model: 'claude-fable-5-2',
    effort: 'xhigh', apply_to_existing: false}]]);
  // A model the list lacks stays chosen, shown as the current one.
  app.state.backend = {...app.state.backend, role_models: {...app.state.backend.role_models,
    worker: {...app.state.backend.role_models.worker, claude: {model: 'claude-custom-9', effort: 'high', source: 'operator'}}}};
  app.el('agent-settings-reload').onclick(); await settle(); await settle();
  assert.equal(model.children[0].textContent, 'claude-custom-9 (current)');
  assert.equal(model.value, 'claude-custom-9');
});

test('the Rotation tab shows every rotation setting with its source and saves its own changes', async () => {
  const app = harness([person(1)]);
  assert.match(markup, /<button id="show-rotation" disabled /);  // Offered once the project is read.
  app.el('show-rotation').disabled = true;
  await app.load();
  assert.equal(app.el('show-rotation').disabled, false);
  app.el('show-rotation').onclick(); await settle(); await settle();
  assert.equal(app.el('rotation-dialog').open, true);
  // The project mode is a choice of the tab; new workers follow it until the operator chooses for them.
  assert.equal(app.el('rotation-project-mode').tag, 'select');
  assert.match(markup, /<select id="rotation-project-mode"[^>]*><option value="conservative">Conservative<\/option><option value="aggressive">Aggressive<\/option><\/select>/);
  assert.equal(app.el('rotation-project-mode').value, 'aggressive');
  assert.equal(app.el('rotation-project-mode-source').textContent, 'your choice');
  assert.equal(app.el('agent-new-worker-rotation').value, '');
  assert.equal(app.el('agent-new-worker-rotation-source').textContent, 'project mode: aggressive');
  assert.deepEqual(['codex', 'claude'].map(backend => [app.el('agent-idle-' + backend).value,
    app.el('agent-idle-' + backend + '-source').textContent, app.el('rotation-context-' + backend).value,
    app.el('rotation-context-' + backend + '-source').textContent]),
  [['40', 'project default', '100000', 'default'], ['40', 'project default', '130000', 'default']]);
  await app.el('rotation-save').onclick(); await settle();
  assert.equal(app.el('rotation-state').textContent, 'Nothing has changed.');
  // An invalid rotation point is said, and nothing is sent.
  app.el('agent-new-worker-rotation').value = 'conservative'; app.el('agent-new-worker-rotation').onchange();
  app.el('agent-idle-codex').value = '720'; app.el('agent-idle-codex').oninput();
  app.el('rotation-context-claude').value = '5000'; app.el('rotation-context-claude').oninput();
  await app.el('rotation-save').onclick(); await settle();
  assert.match(app.el('rotation-error').textContent, /rotation point must be a whole number of tokens from 20000 to 1000000/);
  assert.deepEqual(app.commands, []);
  app.el('rotation-context-claude').value = '145000'; app.el('rotation-context-claude').oninput();
  assert.equal(app.el('rotation-error').textContent, '');
  app.el('rotation-project-mode').value = 'conservative'; app.el('rotation-project-mode').onchange();
  // What the service answers after the save is what the tab then shows.
  const rotation = app.state.backend.rotation;
  app.state.backend = {...app.state.backend, rotation: {...rotation, mode: 'conservative',
    new_workers: {choice: 'conservative', mode: 'conservative', source: 'operator'},
    idle_by_backend: {...rotation.idle_by_backend, codex: {minutes: 720, source: 'operator'}},
    context_by_backend: {codex: {tokens: 100000, source: 'config'}, claude: {tokens: 145000, source: 'operator'}}}};
  await app.el('rotation-save').onclick(); await settle(); await settle();
  assert.deepEqual(app.commands, [
    ['runtime.set_rotation_mode', {mode: 'conservative'}],
    ['runtime.set_new_worker_rotation', {mode: 'conservative'}],
    ['runtime.set_rotation_idle', {backend: 'codex', minutes: 720}],
    ['runtime.set_rotation_context', {backend: 'claude', tokens: 145000}]]);
  assert.match(app.el('rotation-state').textContent, /^Saved\. The project mode reaches reviewers and the workers without a mode of their own.*from each conversation's next turn/);
  assert.equal(app.el('rotation-project-mode').value, 'conservative');
  assert.deepEqual([app.el('agent-new-worker-rotation-source').textContent, app.el('agent-idle-codex-source').textContent,
    app.el('rotation-context-codex-source').textContent, app.el('rotation-context-claude-source').textContent],
  ['your choice', 'your choice', 'project.toml', 'your choice']);
  assert.equal(app.el('rotation-context-claude').value, '145000');
  // An emptied rotation point returns to the default; Reload discards what was typed.
  app.el('rotation-context-claude').value = ''; app.el('rotation-context-claude').oninput();
  await app.el('rotation-save').onclick(); await settle(); await settle();
  assert.deepEqual(app.commands.at(-1), ['runtime.set_rotation_context', {backend: 'claude', tokens: null}]);
  app.el('rotation-context-codex').value = '999'; app.el('rotation-context-codex').oninput();
  app.el('rotation-reload').onclick(); await settle(); await settle();
  assert.equal(app.el('rotation-context-codex').value, '100000');
  assert.equal(app.commands.length, 5);
});

test('before the first run, setup chooses every role in Agents and sessions and Start saves them', async () => {
  const app = harness([], {setup: true});
  app.state.backend.missing_choices = ['The Waker: model', 'The answer deadline'];
  await app.load();
  app.el('show-setup').onclick(); for (let i = 0; i < 6; i += 1) await settle();
  assert.equal(app.el('agent-settings').classList.contains('hidden'), false);
  assert.equal(app.el('agent-settings-setup').classList.contains('hidden'), false);
  assert.equal(app.el('agent-worker-codex-existing-row').classList.contains('hidden'), true);
  assert.equal(app.el('agent-settings-missing').textContent,
    'Still to choose before a run starts: The Waker: model; The answer deadline.');
  // Worker · Codex is the project's own model and effort; every other role has its own choice.
  assert.equal(app.el('agent-worker-codex-model').value, 'gpt-6-astra');
  assert.equal(app.el('agent-worker-codex-effort').value, 'xhigh');
  assert.equal(app.el('agent-review-codex-model').value, 'gpt-6-astra');
  assert.equal(app.el('agent-review-codex-effort').value, 'max');
  app.el('agent-worker-codex-model').value = 'gpt-6.1-sol'; app.el('agent-worker-codex-model').onchange();
  assert.equal(app.el('agent-worker-codex-effort').value, 'high');  // The model's default effort.
  assert.equal(app.el('agent-review-codex-model').value, 'gpt-6-astra');  // Reviewers do not follow it.
  app.el('agent-review-codex-effort').value = 'high'; app.el('agent-review-codex-effort').onchange();
  app.el('agent-integrator-codex-model').value = 'gpt-6.1-sol'; app.el('agent-integrator-codex-model').onchange();
  assert.equal(app.el('agent-integrator-codex-effort').value, 'high');
  app.el('agent-waker-effort').value = 'high'; app.el('agent-waker-effort').onchange();
  app.el('agent-answer-deadline').value = '45'; app.el('agent-answer-deadline').oninput();
  app.el('agent-sessions-claude').value = '7'; app.el('agent-sessions-claude').oninput();
  assert.deepEqual(app.commands, []);  // Nothing is sent before Start.
  app.el('setup-goal').value = 'Prove it.'; app.el('setup-goal').oninput();
  app.el('setup-form').onsubmit({preventDefault() {}}); for (let i = 0; i < 8; i += 1) await settle();
  assert.deepEqual(app.commands, [
    ['runtime.set_role_model', {role: 'review', backend: 'codex', model: 'gpt-6-astra', effort: 'high', apply_to_existing: false}],
    ['runtime.set_role_model', {role: 'integrator', backend: 'codex', model: 'gpt-6.1-sol', effort: 'high', apply_to_existing: false}],
    ['runtime.set_waker_model', {model: 'gpt-6.1-sol', effort: 'high'}],
    ['runtime.set_answer_deadline', {minutes: 45}],
    ['runtime.set_concurrency', {backend: 'claude', sessions: 7}]]);
  assert.equal(app.state.starts.length, 1);
  assert.deepEqual([app.state.starts[0].goal, app.state.starts[0].model, app.state.starts[0].effort], ['Prove it.', 'gpt-6.1-sol', 'high']);
});

test('a setup save that fails starts nothing', async () => {
  const app = harness([], {setup: true});
  await app.load();
  app.el('show-setup').onclick(); for (let i = 0; i < 6; i += 1) await settle();
  app.el('agent-sessions-codex').value = 'many'; app.el('agent-sessions-codex').oninput();
  app.el('setup-goal').value = 'Prove it.'; app.el('setup-goal').oninput();
  app.el('setup-form').onsubmit({preventDefault() {}}); for (let i = 0; i < 6; i += 1) await settle();
  assert.match(app.el('agent-settings-error').textContent, /whole number/);
  assert.deepEqual(app.commands, []); assert.equal(app.state.starts.length, 0);
});

const HOUR = 3600000, NOW = Date.UTC(2026, 9, 25, 18, 0);
const claudeView = (overrides = {}) => ({selected: 'second', held_until: null, history: [], profiles: [
  {name: 'main', home: '/h', selected: false, signed_in: true, problem: null, limited_until: NOW + 2 * HOUR + 15 * 60000,
    limit_type: '5h', last_limited_at: NOW - HOUR, usage: [
      {window: 'five_hour', status: 'rejected', utilization: 1, resets_at: NOW + 2 * HOUR + 15 * 60000, observed_at: NOW - HOUR}]},
  {name: 'second', home: '/h/profiles/second', selected: true, signed_in: true, problem: null, limited_until: null,
    limit_type: null, last_limited_at: null, usage: [
      {window: 'seven_day', status: 'allowed_warning', utilization: 0.82, resets_at: NOW + 3 * 24 * HOUR, observed_at: NOW}]},
  {name: 'third', home: '/h/profiles/third', selected: false, signed_in: false, problem: null, limited_until: null,
    limit_type: null, last_limited_at: null, usage: []},
  {name: 'fourth', home: '/h/profiles/fourth', selected: false, signed_in: true, problem: 'keeps conversations of its own',
    limited_until: null, limit_type: null, last_limited_at: null, usage: []}], ...overrides});

test('the Claude tab says which profile is in use, until when the others are limited, and their usage', () => {
  const rows = profileRows(claudeView(), NOW);
  assert.match(rows[0].status, /^At its 5-hour limit until .* \(in 2 h 15 min\)$/);
  assert.match(rows[0].usage[0], /^5-hour: at its limit, 100% used · resets .* \(in 2 h 15 min\) · reported /);
  assert.match(rows[0].last_limited, /^Last at a limit /);
  assert.match(rows[1].usage[0], /^Weekly: approaching its limit, 82% used · resets .* \(in 3 d\) · reported /);
  assert.deepEqual(rows.slice(1).map(row => [row.status, row.usable, row.attention]), [
    ['In use', false, false], ['Not signed in', false, true], ['Cannot be used: keeps conversations of its own', false, true]]);
  assert.equal(rows[0].usable, true);  // Selecting a limited profile clears its limit.
  assert.deepEqual(profileRows(null), []);
  assert.deepEqual([durationLabel(-5), durationLabel(45 * 60000), durationLabel(HOUR), durationLabel(26 * HOUR + 1)],
    ['now', '45 min', '1 h', '1 d 2 h']);
  assert.deepEqual(profileBadge({selected: 'second', held_until: null}), {text: 'Claude: second', held: false});
  assert.match(profileBadge({selected: 'third', held_until: NOW}).text, /^Claude: every profile at its limit until /);
  assert.equal(profileBadge(null), null);
});

test('a Console API key profile says so, whether it has a key, its limit, and what it spent', () => {
  const view = claudeView();
  view.profiles[2] = {...view.profiles[2], api_key: true};  // No key written yet.
  view.profiles[1] = {...view.profiles[1], api_key: true, usage: [], spent_usd: 12.345, spent_since: NOW - HOUR};
  view.profiles[0] = {...view.profiles[0], api_key: true, limit_type: 'unknown', usage: []};
  const rows = profileRows(view, NOW);
  assert.equal(rows[2].status, 'Console API key · No API key: run taskctl backend claude-key third');
  assert.equal(rows[2].attention, true);
  assert.equal(rows[1].status, 'Console API key · In use');
  assert.match(rows[1].usage[0], /^Spent \$12\.35 of Console credit since .* \(as Claude Code prices it\)$/);
  assert.match(rows[0].status, /^Console API key · Key refused or out of credit; tried again from .* \(in 2 h 15 min\) or when a new key is written$/);
});

test('an OpenAI profile says so and what it spent at the configured prices', () => {
  const view = claudeView();
  view.profiles[1] = {...view.profiles[1], api_key: true, key_provider: 'openai', usage: [], spent_usd: 3.5,
    spent_since: NOW - HOUR};
  const rows = profileRows(view, NOW);
  assert.equal(rows[1].status, 'OpenAI API key · In use');
  assert.match(rows[1].usage[0], /^Spent \$3\.50 of OpenAI credit since .* \(at the configured prices\)$/);
});

test('the Claude tab lists recent limits and switches, newest first', () => {
  const history = profileHistoryRows({history: [
    {at: NOW, kind: 'all_limited', profile: null, until: NOW + HOUR},
    {at: NOW - 60000, kind: 'selected', profile: 'third', previous: 'second', reason: 'limit'},
    {at: NOW - 120000, kind: 'limited', profile: 'second', limit_type: 'weekly', until: NOW + 72 * HOUR},
    {at: NOW - 180000, kind: 'selected', profile: 'main', previous: 'main', reason: 'operator'}]});
  assert.deepEqual(history.map(row => row.text.replace(/ resets .*| until .*/, '')), [
    'Every profile at its limit; Claude waits', 'Switched to third from second: the previous one reached its limit',
    'second reached its weekly limit;', 'Switched to main: selected by you']);
  assert.deepEqual(profileHistoryRows(null), []);
});

test('the header opens the Claude tab, which selects another profile', async () => {
  const app = harness([person(1)]);
  await app.load();
  assert.equal(app.el('claude-profile').classList.contains('hidden'), true);  // No Claude profiles reported.
  assert.equal(app.el('show-claude').disabled, true);
  app.state.overview = {...app.state.overview, claude_profile: {selected: 'second', held_until: null, count: 4}};
  app.state.claude = claudeView({history: [{at: NOW, kind: 'selected', profile: 'second', previous: 'main', reason: 'limit'}]});
  await app.refresh(); await settle();
  assert.equal(app.el('claude-profile').textContent, 'Claude: second');
  assert.equal(app.el('show-claude').disabled, false);
  app.el('claude-profile').onclick(); await settle(); await settle();
  assert.equal(app.el('claude-dialog').open, true);
  const list = app.el('claude-profile-list').children;
  assert.deepEqual(list.filter(item => item.tag === 'label' && item.className === 'profile-name').map(item => item.textContent),
    ['main', 'second', 'third', 'fourth']);
  const buttons = list.filter(item => item.tag === 'button');
  assert.deepEqual(buttons.map(button => button.disabled), [false, true, true, true]);
  assert.match(app.el('claude-history').textContent, /Switched to second from main/);
  await buttons[0].onclick(); await settle(); await settle();
  assert.deepEqual(app.commands, [['runtime.select_claude_profile', {profile: 'main'}]]);
  assert.match(app.el('claude-state').textContent, /use main from their next activation/);
  // Every profile at its limit: the tab says until when Claude waits.
  app.state.claude = claudeView({held_until: Date.now() + HOUR});
  app.el('show-claude').onclick(); await settle(); await settle();
  assert.equal(app.el('claude-held').classList.contains('hidden'), false);
  assert.match(app.el('claude-held').textContent, /start again at .*, in (1 h|60 min), without Resume/);
});

test('a profile out of the rotation is said so, and its box takes it out or puts it back', async () => {
  const view = claudeView();
  view.profiles[0] = {...view.profiles[0], in_rotation: false, limited_until: null, usage: []};
  const rows = profileRows(view, NOW);
  assert.deepEqual([rows[0].rotation, rows[0].status, rows[0].usable, rows[1].rotation], [false, 'Not in the rotation · Available', true, true]);
  // Selecting it again is offered even while it is in use, to put it back in.
  view.profiles[0].selected = true;
  assert.equal(profileRows(view, NOW)[0].usable, true);
  assert.deepEqual(profileHistoryRows({history: [{at: NOW, kind: 'selected', profile: 'second', previous: 'main', reason: 'excluded'},
    {at: NOW, kind: 'excluded', profile: 'main'}, {at: NOW, kind: 'included', profile: 'third'}]}).map(row => row.text), [
    'Switched to second from main: you took the previous one out of the rotation', 'main taken out of the rotation',
    'third put in the rotation']);
  assert.deepEqual(profileBadge({selected: 'main', held_until: null, held: 'claudeProfilesUnavailable'}),
    {text: 'Claude: no usable profile in the rotation', held: true});

  const app = harness([person(1)]);
  await app.load();
  app.state.overview = {...app.state.overview, claude_profile: {selected: 'second', held_until: null, count: 4}};
  app.state.claude = claudeView();
  await app.refresh(); await settle();
  app.el('show-claude').onclick(); await settle(); await settle();
  const boxes = app.el('claude-profile-list').children.filter(item => item.tag === 'label')
    .map(label => label.children.find(child => child.tag === 'input'));
  assert.deepEqual(boxes.map(box => box.checked), [true, true, true, true]);
  boxes[1].checked = false; await boxes[1].onchange(); await settle(); await settle();
  assert.deepEqual(app.commands, [['runtime.set_claude_profile_rotation', {profile: 'second', in_rotation: false}]]);
  assert.match(app.el('claude-state').textContent, /second is out of the rotation/);
  // No profile in the rotation can be used: the tab says why Claude waits.
  app.state.claude = claudeView({hold: {code: 'claudeProfilesUnavailable', message: 'No Claude profile is in the rotation: tick one in the Claude tab.', until: null}});
  app.el('show-claude').onclick(); await settle(); await settle();
  assert.equal(app.el('claude-held').textContent, 'No Claude profile is in the rotation: tick one in the Claude tab.');
});

test('the Codex tab works as the Claude tab, with Codex commands and its own usage windows', async () => {
  const codexView = () => ({...claudeView(), profiles: claudeView().profiles.map((profile, index) =>
    ({...profile, usage: [], priority: index + 1}))});
  const view = codexView();
  view.profiles[1].usage = [{window: '5h', status: 'allowed', utilization: 0.4, resets_at: NOW + HOUR, observed_at: NOW},
    {window: 'weekly', status: 'rejected', utilization: 1, resets_at: NOW + 50 * HOUR, observed_at: NOW}];
  assert.deepEqual(profileRows(view, NOW)[1].usage.map(line => line.replace(/ · resets .*/, '')),
    ['5-hour: 40% used', 'Weekly: at its limit, 100% used']);
  assert.deepEqual(profileBadge({selected: 'main', held_until: null}, 'Codex'), {text: 'Codex: main', held: false});
  assert.deepEqual(profileBadge({selected: 'main', held_until: null, held: 'codexProfilesUnavailable'}, 'Codex'),
    {text: 'Codex: no usable profile in the rotation', held: true});
  assert.match(profileHistoryRows({history: [{at: NOW, kind: 'all_limited', profile: null, until: NOW + HOUR}]}, 'Codex')[0].text,
    /^Every profile at its limit; Codex waits until /);
  // A hold while every Codex profile is at its limit ends by itself: Resume is not offered for it.
  const held = {name: 'p', task_count: 0, runs: [{id: 'run', state: 'running', dispatch_holds: {codex: {
    backend: 'codex', code: 'codexProfilesLimited', message: 'Every Codex profile in the rotation is at its usage limit.'}}}]};
  assert.equal(projectStatus(held).actions.includes('resume'), false);

  const app = harness([person(1)]);
  await app.load();
  assert.equal(app.el('show-codex').disabled, true);  // No Codex profiles configured.
  app.state.overview = {...app.state.overview, codex_profile: {selected: 'second', held_until: null, count: 4}};
  app.state.codex = codexView();
  await app.refresh(); await settle();
  assert.equal(app.el('codex-profile').textContent, 'Codex: second');
  assert.equal(app.el('claude-profile').classList.contains('hidden'), true);  // Claude's badge is apart.
  app.el('show-codex').onclick(); await settle(); await settle();
  assert.equal(app.el('codex-dialog').open, true);
  const list = app.el('codex-profile-list').children;
  await list.filter(item => item.tag === 'button')[0].onclick(); await settle(); await settle();
  const box = list.filter(item => item.tag === 'label')[2].children.find(child => child.tag === 'input');
  box.checked = false; await box.onchange(); await settle(); await settle();
  assert.deepEqual(app.commands, [['runtime.select_codex_profile', {profile: 'main'}],
    ['runtime.set_codex_profile_rotation', {profile: 'third', in_rotation: false}]]);
  assert.match(app.el('codex-state').textContent, /third is out of the rotation: Codex never switches to it/);
  // The priority: numbered, and changed with the arrows beside each profile.
  const rows = app.el('codex-profile-list').children;
  assert.deepEqual(rows.filter(item => item.tag === 'label').map(item => item.textContent),
    ['1. main', '2. second', '3. third', '4. fourth']);
  const arrows = rows.filter(item => item.className === 'profile-order').map(item => item.children);
  assert.deepEqual(arrows.map(([up, down]) => [up.disabled, down.disabled]),
    [[true, false], [false, false], [false, false], [false, true]]);
  await arrows[0][1].onclick(); await settle(); await settle();
  assert.deepEqual(app.commands.at(-1), ['runtime.set_codex_profile_priority', {order: ['second', 'main', 'third', 'fourth']}]);
  assert.match(app.el('codex-state').textContent, /^Priority: second → main → third → fourth\./);
  assert.equal(profileHistoryRows({history: [{at: NOW, kind: 'priority', reason: 'second,main'},
    {at: NOW, kind: 'selected', profile: 'second', previous: 'main', reason: 'priority'}]}, 'Codex').map(row => row.text).join(' | '),
  'Priority set: second → main | Switched to second from main: it is ahead in the priority');
});

test('retired people are read apart once, named everywhere, and listed only under their state', async () => {
  // Retired workers are left out of the overview and read apart.
  const app = harness([person(1), person(2)]);
  app.state.overview = {...app.state.overview, retired_count: 2,
    requests: [{id: 'q', kind: 'question', state: 'pending', workers: ['w9'], created_at: 1}]};
  app.state.retired = {count: 2, workers: [['r7', 'Reviewer 7', 'review', 'codex'], ['w9', 'Worker 9', 'ordinary', 'claude']]};
  await app.load(); await app.refresh(); await settle(); await settle();
  assert.equal(app.state.retiredReads, 1);
  assert.deepEqual(app.names(), ['Worker 1', 'Worker 2']);  // Any state: the retired are left out.
  assert.match(app.el('counts').textContent, /2 workers · 0 reviewers · 2 retired$/);
  await app.refresh(); await settle();
  assert.equal(app.state.retiredReads, 1);  // The same count: not read again.
  app.el('worker-state-filter').value = 'Retired'; app.el('worker-state-filter').onchange();
  assert.deepEqual(app.names(), ['Worker 9']);
  assert.deepEqual(app.el('reviewer-list').querySelectorAll('strong').map(item => item.textContent), ['Reviewer 7']);
  // Opened, a retired person's own record fills in what the list leaves out.
  app.state.details = {'/v1/workers/w9': {id: 'w9', kind: 'ordinary', backend: 'claude', state: 'retired',
    work_intention: 'retired', thread_id: 'thread-9', created_at: 1, profile_json: '{"large": true}'}};
  app.el('worker-list').children[0].onclick(); await settle(); await settle();
  assert.match(app.el('worker-ids').textContent, /Native thread ID: thread-9/);
  assert.equal(app.el('conversation-title').textContent, 'Worker 9');
  app.state.overview = {...app.state.overview, retired_count: 3};
  app.state.retired = {count: 3, workers: [...app.state.retired.workers, ['w10', 'Worker 10', 'ordinary', 'codex']]};
  await app.refresh(); await settle(); await settle();
  assert.equal(app.state.retiredReads, 2);
  assert.deepEqual(app.names(), ['Worker 9', 'Worker 10']);
});

test('after a slow overview the dashboard asks less often, at most 20 s apart', () => {
  assert.deepEqual([0, 500, 1000, 3000, 7000, 60000].map(pollsToSkip), [0, 0, 1, 4, 9, 9]);
});

test('the Claude tab lists each key profile\'s keys by label and mask, and key changes in its history', () => {
  const NOW = Date.UTC(2026, 10, 19, 12, 0);
  const groups = keyRows({profiles: {
    console: {provider: 'anthropic', active: {mask: 'sk-ant-…9999', kept: false}, keys: [
      {id: 'a', label: 'First', mask: 'sk-ant-…cdef', saved_at: NOW - 3600000, used_at: NOW - 60000, in_use: false,
        limited_at: NOW - 30000, limited_reason: 'Credit balance is too low'}]},
    pro: {provider: 'openai', active: {mask: 'sk-proj…1111', kept: true}, keys: [
      {id: 'b', label: 'Pro500', mask: 'sk-proj…1111', saved_at: NOW, in_use: true}]},
    spare: {provider: 'openai', active: null, keys: []}}});
  assert.deepEqual(groups.map(group => group.title), ['console · Claude Console API keys', 'pro · OpenAI API keys',
    'spare · OpenAI API keys']);
  assert.equal(groups[0].active, 'In use: sk-ant-…9999, a key not kept here (written before keys were kept)');
  assert.equal(groups[1].active, '');
  assert.equal(groups[2].active, 'No key in use: keep one below, or run taskctl backend claude-key spare');
  assert.equal(groups[0].keys[0].name, 'First · sk-ant-…cdef');
  assert.match(groups[0].keys[0].state, /^Kept .* · last used .* · refused or out of credit .*: Credit balance is too low$/);
  assert.equal(groups[1].keys[0].state, 'In use');
  assert.equal(groups[1].keys[0].inUse, true);
  assert.deepEqual(keyRows(null), []);
  const history = profileHistoryRows({history: [{at: NOW, kind: 'key', profile: 'pro', reason: 'in use: Pro500 (sk-proj…1111)'}]});
  assert.equal(history[0].text, 'pro: key in use: Pro500 (sk-proj…1111)');
});

test('the Claude tab keeps a typed key across refreshes, sends it once, and switches keys', async () => {
  const app = harness([person(1)]);
  await app.load();
  app.state.overview = {...app.state.overview, claude_profile: {selected: 'main', held_until: null, count: 4}};
  app.state.claude = claudeView();
  app.state.keys = {profiles: {console: {provider: 'anthropic', active: null, keys: [
    {id: 'a', label: 'First', mask: 'sk-ant-…cdef', saved_at: NOW, in_use: false}]}}};
  await app.refresh(); await settle();
  app.el('claude-profile').onclick(); await settle(); await settle();
  const section = () => app.el('claude-keys').children[0];
  assert.equal(section().children[0].textContent, 'console · Claude Console API keys');
  assert.match(section().children[1].textContent, /^No key in use/);
  const form = section().children.find(item => item.tag === 'form');
  const [label, secret] = form.children;
  assert.equal(secret.type, 'password');
  label.value = 'Second'; secret.value = ' sk-ant-api03-typed-key-0000000000 ';
  // A refresh renders the tab again: the form, and what was typed in it, stay.
  app.el('show-claude').onclick(); await settle(); await settle();
  assert.equal(section().children.find(item => item.tag === 'form'), form);
  assert.equal(secret.value, ' sk-ant-api03-typed-key-0000000000 ');
  await form.onsubmit({preventDefault() {}}); await settle(); await settle();
  assert.deepEqual(app.state.keyPosts[0], ['/v1/runtime/claude-keys/save',
    {profile: 'console', label: 'Second', key: 'sk-ant-api03-typed-key-0000000000', use: true}]);
  assert.equal(secret.value, '');  // Cleared once kept.
  assert.match(app.el('claude-state').textContent, /kept for console and in use/);
  const list = section().children.find(item => item.className === 'key-list');
  const use = list.children.find(item => item.tag === 'button' && item.textContent === 'Use');
  await use.onclick(); await settle(); await settle();
  assert.deepEqual(app.state.keyPosts[1], ['/v1/runtime/claude-keys/use', {profile: 'console', id: 'a'}]);
  assert.deepEqual(app.commands, []);  // Keys never go through recorded commands.
});

test('the settings panel says which backend each role other than the workers runs on', () => {
  assert.equal(roleBackendSummary(undefined), '');
  assert.equal(roleBackendSummary({}), '');
  const codex = {review: {backend: 'codex', source: null}, integrator: {backend: 'codex', source: null},
    dispatcher: {backend: 'codex', source: null}, waker: {backend: 'codex', source: null}};
  assert.equal(roleBackendSummary({role_backends: codex}),
    'Running on: New reviewers: Codex · The Integrator: Codex · The Dispatcher: Codex · The Waker: Codex.');
  const status = {
    role_backends: {...codex, review: {backend: 'claude', source: 'operator'},
      dispatcher: {backend: 'claude', source: 'operator'}, waker: {backend: 'claude', source: 'operator'}},
    role_models: {review: {codex: {model: 'gpt-6.2-sol', effort: 'max'}, claude: {model: 'claude-opus-5-5', effort: 'xhigh'}},
      integrator: {claude: {model: 'claude-fable-5-2', effort: 'xhigh'}}},
    claude_decision_models: {dispatcher: {model: 'claude-haiku-5-5', effort: 'medium', source: 'operator'},
      waker: {model: null, effort: null, source: null}}};
  // A role on Claude shows its model and effort there; the Integrator's Claude choice is not
  // shown while it runs on Codex.
  assert.equal(roleBackendSummary(status), 'Running on: New reviewers: Claude (claude-opus-5-5, xhigh) · '
    + 'The Integrator: Codex · The Dispatcher: Claude (claude-haiku-5-5, medium) · The Waker: Claude.');
});

// A status in which every role has a model on both backends.
const roleStatus = () => {
  const status = backendStatus();
  return {...status,
    claude_efforts: ['low', 'medium', 'high', 'xhigh', 'max'],
    claude_models: [{id: 'claude-fable-5-2', name: 'Claude Fable 5.2'}, {id: 'claude-opus-5-5', name: 'Claude Opus 5.5'},
      {id: 'claude-haiku-5-5', name: 'Claude Haiku 5.5'}],
    role_models: {...status.role_models,
      review: {...status.role_models.review, claude: {model: 'claude-opus-5-5', effort: 'xhigh', source: 'operator'}},
      integrator: {...status.role_models.integrator, claude: {model: null, effort: null, source: null}}},
    role_backends: {review: {backend: 'codex', source: null}, integrator: {backend: 'codex', source: null},
      dispatcher: {backend: 'claude', source: 'operator'}, waker: {backend: 'codex', source: null}},
    claude_decision_models: {dispatcher: {model: 'claude-haiku-5-5', effort: 'medium', source: 'operator'},
      waker: {model: null, effort: null, source: null}}};
};

test("a role's backend is saved after its models, and only where it has a model and effort", () => {
  const status = roleStatus(), draft = agentDraft(status);
  assert.deepEqual(draft.roleBackends, {review: 'codex', integrator: 'codex', dispatcher: 'claude', waker: 'codex'});
  assert.deepEqual(draft.dispatcherClaude, {model: 'claude-haiku-5-5', effort: 'medium'});
  assert.deepEqual(draft.wakerClaude, {model: '', effort: ''});
  assert.deepEqual(agentSettingCommands(status, draft), []);
  // A status from before roles had backends: every role on Codex, nothing to send.
  assert.deepEqual(agentDraft(backendStatus()).roleBackends,
    {review: 'codex', integrator: 'codex', dispatcher: 'codex', waker: 'codex'});
  assert.deepEqual(agentSettingCommands(backendStatus(), agentDraft(backendStatus())), []);

  // Reviewers already have a model on Claude: the backend alone is sent.
  draft.roleBackends.review = 'claude';
  assert.deepEqual(agentSettingCommands(status, draft), [['runtime.set_role_backend', {role: 'review', backend: 'claude'}]]);

  // The Integrator and the Waker have none there yet: the page says so and sends nothing.
  draft.roleBackends.integrator = 'claude';
  assert.throws(() => agentSettingCommands(status, draft),
    /Choose the Integrator's model and effort on Claude before the Integrator runs there/);
  draft.models.integrator_claude.model = 'claude-fable-5-2';
  assert.throws(() => agentSettingCommands(status, draft), /the Integrator's model and effort on Claude/);
  draft.models.integrator_claude.effort = 'xhigh';
  draft.roleBackends.waker = 'claude';
  assert.throws(() => agentSettingCommands(status, draft),
    /Choose the Waker's model and effort on Claude before the Waker runs there/);
  draft.wakerClaude.model = 'claude-haiku-5-5';
  assert.throws(() => agentSettingCommands(status, draft), /Choose both the Waker's model and its effort on Claude/);
  draft.wakerClaude.effort = 'medium';
  // The Dispatcher goes back to Codex, where it has a model.
  draft.roleBackends.dispatcher = 'codex';
  draft.dispatcherClaude.effort = 'low';
  assert.deepEqual(agentSettingCommands(status, draft), [
    ['runtime.set_role_model', {role: 'integrator', backend: 'claude', model: 'claude-fable-5-2', effort: 'xhigh',
      apply_to_existing: false}],
    ['runtime.set_decision_model', {backend: 'claude', model: 'claude-haiku-5-5', effort: 'low'}],
    ['runtime.set_waker_model', {backend: 'claude', model: 'claude-haiku-5-5', effort: 'medium'}],
    ['runtime.set_role_backend', {role: 'review', backend: 'claude'}],
    ['runtime.set_role_backend', {role: 'integrator', backend: 'claude'}],
    ['runtime.set_role_backend', {role: 'dispatcher', backend: 'codex'}],
    ['runtime.set_role_backend', {role: 'waker', backend: 'claude'}]]);

  // A role cannot go to Codex without a model there either.
  const bare = {...status, waker_model: {model: null, effort: null, source: null},
    role_backends: {...status.role_backends, waker: {backend: 'claude', source: 'operator'}},
    claude_decision_models: {...status.claude_decision_models, waker: {model: 'claude-haiku-5-5', effort: 'medium'}}};
  const back = agentDraft(bare);
  back.roleBackends.waker = 'codex';
  assert.throws(() => agentSettingCommands(bare, back), /Choose the Waker's model and effort on Codex before the Waker runs there/);
});

test('project settings choose the backend of reviewers, the Integrator, the Dispatcher and the Waker', async () => {
  const app = harness([person(1)]);
  app.state.backend = roleStatus();
  await app.load();
  app.el('show-setup').onclick(); await settle(); await settle();
  // Each role's row shows where it runs and whether that was chosen.
  assert.equal(app.el('agent-review-backend').value, 'codex');
  assert.equal(app.el('agent-review-backend-source').textContent, 'not chosen: Codex');
  assert.equal(app.el('agent-dispatcher-backend').value, 'claude');
  assert.equal(app.el('agent-dispatcher-backend-source').textContent, 'your choice');
  // The rows on Claude list Claude's models, with what is saved selected.
  const reviewModel = app.el('agent-review-claude-model');
  assert.deepEqual(reviewModel.children.map(option => option.value), ['claude-fable-5-2', 'claude-opus-5-5', 'claude-haiku-5-5']);
  assert.equal(reviewModel.value, 'claude-opus-5-5');
  assert.equal(app.el('agent-review-claude-effort').value, 'xhigh');
  assert.equal(app.el('agent-dispatcher-claude-model').value, 'claude-haiku-5-5');
  assert.equal(app.el('agent-dispatcher-claude-effort').value, 'medium');
  assert.equal(app.el('agent-waker-claude-model').value, '');

  // The Integrator moves to Claude with a model chosen in the same save; reviewers move too.
  const integrator = app.el('agent-integrator-backend');
  integrator.value = 'claude'; integrator.onchange();
  assert.equal(app.el('agent-integrator-backend-source').textContent, 'now Codex; changes when you save');
  await app.el('agent-settings-save').onclick(); await settle(); await settle();
  assert.deepEqual(app.commands, []);
  assert.match(app.el('agent-settings-error').textContent, /the Integrator's model and effort on Claude/);
  const model = app.el('agent-integrator-claude-model'), effort = app.el('agent-integrator-claude-effort');
  model.value = 'claude-fable-5-2'; model.onchange();
  effort.value = 'xhigh'; effort.onchange();
  const review = app.el('agent-review-backend');
  review.value = 'claude'; review.onchange();
  await app.el('agent-settings-save').onclick(); await settle(); await settle();
  assert.deepEqual(app.commands, [
    ['runtime.set_role_model', {role: 'integrator', backend: 'claude', model: 'claude-fable-5-2', effort: 'xhigh',
      apply_to_existing: false}],
    ['runtime.set_role_backend', {role: 'review', backend: 'claude'}],
    ['runtime.set_role_backend', {role: 'integrator', backend: 'claude'}]]);
  assert.equal(app.el('agent-settings-error').textContent, '');
});
