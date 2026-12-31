// Run with node --test crates/console/tests/dashboard.cjs. No network or browser required.
const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const source = require('node:fs').readFileSync(__dirname + '/../src/assets/dashboard.js', 'utf8');

class Element {
  children = [];
  append(...parts) { this.children.push(...parts); }
  replaceChildren(...parts) { this.children = parts; }
  setAttribute() {}
  remove() { this.children = []; }
  close() { this.open = false; }
  get textContent() { return this.children.map(p => p.textContent ?? p).join(''); }
}

async function dashboard() {
  const elements = {};
  const select = key => elements[key] ??= new Element();
  const storage = new Map();
  let stream;
  const context = vm.createContext({
    AbortController, TextDecoderStream,
    // Keep retries and timeouts dormant, exercise EOF and failed reads explicitly.
    setTimeout() {}, clearTimeout() {},
    document: {
      querySelector: select, createElement: () => new Element(), createElementNS: () => new Element(),
      documentElement: {dataset: {}}, body: select('body'), addEventListener() {}
    },
    location: {hash: '#test'}, history: {replaceState() {}}, window: {addEventListener() {}},
    sessionStorage: {
      getItem: k => storage.get(k), setItem: (k,v) => storage.set(k,v), removeItem: k => storage.delete(k)
    },
    fetch: async path => path === '/session' ? Response.json({csrf:'test'}) :
      new Response(new ReadableStream({start(controller) { stream = controller; }}))
  });
  const run = code => vm.runInContext(code, context);
  run(source);
  await new Promise(setImmediate);
  assert.ok(stream);
  run("state={}; selected='private'; offline=false; lastSynced='12:34'");
  for (const key of ['header','main','dialog','nav','#tools','#announce']) select(key).append('sensitive');
  return {run, select, storage, stream, context};
}

for (const status of [401,403,410]) {
  test('HTTP '+status+' wipes all views and stops reconnects', async () => {
    const {context, run, storage, select} = await dashboard();
    context.fetch = async () => Response.json({}, {status});
    await assert.rejects(run("request('/api/v1/work')"), /access_denied/);
    assert.ok(run('session.signal.aborted && connection.signal.aborted && !state && !token && !csrf'));
    assert.equal(storage.has('session'), false);
    for (const key of ['header','main','dialog','nav','#tools','#announce']) assert.equal(select(key).textContent,'');
    assert.match(select('body').textContent,/session expired/);
  });
}

for (const mode of ['EOF','poll']) {
  test(mode+' clears content and shows last sync', async () => {
    const {context, run, stream, select} = await dashboard();
    if (mode === 'EOF') {
      stream.close();
      await new Promise(setImmediate);
    } else {
      context.fetch = async () => { throw TypeError('offline'); };
      await assert.rejects(run("request('/api/v1/overview')"), /offline/);
    }
    assert.ok(run('offline && !state && !selected && connection.signal.aborted && !session.signal.aborted'));
    assert.equal(select('header').textContent,'Disconnected');
    assert.match(select('main').textContent,/Last synced: 12:34/);
    assert.doesNotMatch(select('main').textContent,/sensitive/);
    assert.equal(select('dialog').textContent,'');
  });
}

test('facts and conflict siblings display exact digits despite rounded JS values', async () => {
  const {context, run} = await dashboard();
  for (const raw of ['9007199254740993','-9223372036854775808']) {
    context.entry = {value_json: JSON.parse(raw), value_raw_json: raw};
    assert.ok(run('fact({},entry).textContent').includes(raw));
    assert.ok(run('fact({},{conflict_set:[entry]}).textContent').includes(raw));
  }
});

test('outside reconciliation alone prevents an all-clear', async () => {
  const {run} = await dashboard();
  const text = run('hazardNotice({uncertain_effects:0,reconciliation_required:1,inaccessible_uncertain_effects:0,inaccessible_reconciliation_required:1}).textContent');
  assert.match(text,/Outside access: 0 uncertain effects, 1 requiring reconciliation/);
  assert.doesNotMatch(text,/No uncertain/);
});

test('recovery banner follows the interlock independently of the head', async () => {
  const {run} = await dashboard();
  assert.match(run("recoveryBanner({recovery_interlock:true,recovery_cutoff_seq:'9007199254740993'}).textContent"),
    /Recovery interlock active through sequence 9007199254740993.*ctxbus --operator recovery list/);
  assert.equal(run("recoveryBanner({recovery_interlock:false})"), null);
});

test('lease renewal preserves expanded Work rows and the exact older cursor', async () => {
  const {run,select} = await dashboard();
  run(`
    selected='';view='Work';chrome=()=>{};
    state={work_revision:'1',execution_counts:{}};
    request=async()=>({...state,work_revision:'2'});
    const seen=[];
    page=(path,params,ticket,show)=>{
      seen.push(params.before_seq);
      show({items:[{seq:String(seen.length)}],inbox:[],inbox_summary:{},summary:{},
        next_before_seq:seen.length===1?'9007199254740994':'9007199254740993'});
    };
    metadata=row=>txt('entry '+row.seq);
    const panel=main;
    work(revision);
    const rows=panel.children.at(-1);
    rows.children.at(-1).onclick();
  `);
  await run("refresh({domains:['work'],room_ids:[]})");
  assert.match(select('main').textContent,/Work changed/);
  assert.match(select('main').textContent,/entry 2/);
  run('rows.children.at(-1).onclick()');
  assert.equal(run('seen.join()'),',9007199254740994,9007199254740993');
});
