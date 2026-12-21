#!/usr/bin/env node
// Browser-side logic without a browser (Node only, no packages): Library Review page script against a stub DOM,
// config export encryption with Node's Web Crypto (same API as browsers). Run from the repo root:
//   node tests/ui_check.js
// minimal DOM stub: every element id resolves to a fake element; enough to run review.html's script
const els = {};
const mk = id => els[id] ||= { id, value: '', checked: false, hidden: false, disabled: false, textContent: '', innerHTML: '', dataset: {}, style: {},
  // selects: 1 fixed option on top, like the page's; setting length drops the rest
  options: [], get length() { return 1 + this.options.length; }, set length(n) { this.options.length = Math.max(0, n - 1); }, classList: { add(){}, remove(){}, toggle(){}, contains: () => true },
  add(o) { this.options.push(o.value); }, appendChild(c) { (this.children ||= []).push(c); }, insertAdjacentHTML(){},
  get lastElementChild() { return mk('top'); }, querySelectorAll: () => [], setPointerCapture(){}, closest() { return this; }, firstChild: {}, querySelector() { return mk('q'); }, remove(){} };
const defaults = { status: '', sort: 'size', show: 'none', rating: '0', maxrating: '99', q: '', kind: '', source: '', folder: '', genre: '', xgenre: '' };
Object.entries(defaults).forEach(([k, v]) => mk(k).value = v);
const store = () => { const m = {}; return { getItem: k => m[k] ?? null, setItem: (k, v) => m[k] = String(v) }; };
global.localStorage = store(); global.sessionStorage = store();
global.document = { getElementById: mk, querySelectorAll: () => [], addEventListener(){}, createElement: () => mk('x' + Math.random()) };
global.matchMedia = () => ({ matches: true }); global.alert = m => console.log('ALERT', m); global.Image = class {}; global.toasts = []; global.toast = (m, k) => toasts.push([k || 'success', m]); global.setInterval = () => 0; global.clearInterval = () => {}; global.Option = class { constructor(t, v) { this.value = v; } };
global.setTimeout = f => f();
const posts = [];
const lib = { errors: [], items: [
  { key: 'movie:r1:1', kind: 'movie', quality: 'Bluray-1080p', title: 'Big Movie', year: 2010, genres: ['Action'], rating: 5, size: 30e9, poster: '', overview: '', added: '2010', decision: null, seasons: [], folder: '/movies' },
  { key: 'movie:r1:2', kind: 'movie', title: 'Kids Movie', year: 2020, genres: ['Animation'], rating: 8, size: 2e9, poster: '', overview: '', added: '2020', decision: null, seasons: [], folder: '/movies/kids' },
  { key: 'series:n1:5', kind: 'series', status: 'ended', title: 'Show', year: 2015, genres: ['Drama'], rating: 7, size: 10e9, poster: '', overview: '', added: '2015', decision: null, folder: '/tv',
    seasons: [{ key: 'series:n1:5:s1', n: 1, size: 4e9, files: 8, decision: null }, { key: 'series:n1:5:s2', n: 2, size: 6e9, files: 8, decision: null }] },
  { key: 'media:s1:x', kind: 'movie', title: 'Home Video', year: 2019, genres: [], rating: 0, size: 1e9, poster: '/api/poster/s1/x', overview: '', added: '', decision: null, seasons: [], noarr: true, instance: 'jf', folder: '/media/home' },
]};
const libUrls = [], marks = {};
global.fetch = async (url, o) => {
  if (url.startsWith('/api/library')) { libUrls.push(url); return { json: async () => JSON.parse(JSON.stringify(lib)) }; }
  if (url === '/api/decisions' && !o) return { json: async () => ({...marks}) };
  const body = JSON.parse(o.body); posts.push([url, body]);
  return { json: async () => url === '/api/review/delete' ? { ok: true, deleted: body.keys, failed: [] } : { ok: true } };
};
const src = require('fs').readFileSync('app/templates/review.html', 'utf8');
const js0 = src.split('<script>')[1].split('</script>')[0];
if (/\{[{%#]/.test(js0)) { console.log('FAIL: Jinja syntax ({{ {% {#) inside the script'); process.exit(1); }
const assert = require('assert');
async function reviewChecks() {
  eval(src.split('<script>')[1].split('</script>')[0] + `
  ;globalThis.T = { filtered, setView, saveOpts, renderList, paging: (n, p) => { perPage = n; page = p; }, swipeDelete, fly, dropDeleted, stats, get items() { return items; }, opts, askDelete, bulk, selected, cancel: () => cancelDelete && cancelDelete(), get confirmed() { return confirmed; }, setUsers: u => USERS = u, openSeasons, swipeBtn, seasonPop, seasonPopAll, seasonPopClose, resetDecisions, toggleDecisions, setShow, load };`);
  await new Promise(r => setImmediate(r));
  const t = T, keys = l => l.map(i => i.key);
  // library loading: default once per login (saved library), ↻ Refresh / "Every time" read fresh; marks come from /api/decisions
  assert.deepStrictEqual(libUrls, ['/api/library'], 'first load: saved library');
  marks['movie:r1:2'] = 'keep'; await t.load(true);
  assert.strictEqual(libUrls.at(-1), '/api/library?refresh=1', 'refresh reads fresh');
  assert.strictEqual(t.items.find(i => i.key === 'movie:r1:2').decision, 'keep', 'current marks win over the saved library');
  t.opts.reload = 'always'; await t.load(); assert.strictEqual(libUrls.at(-1), '/api/library?refresh=1', 'every time');
  t.opts.reload = 'login'; delete marks['movie:r1:2']; await t.load();
  assert.deepStrictEqual(keys(t.filtered(true)), ['movie:r1:1', 'series:n1:5', 'movie:r1:2', 'media:s1:x'], 'deck: undecided, largest first, no seasons');
  els.genre.value = 'Animation'; assert.deepStrictEqual(keys(t.filtered(true)), ['movie:r1:2'], 'genre'); els.genre.value = '';
  els.xgenre.value = 'Animation'; assert.ok(!keys(t.filtered(true)).includes('movie:r1:2'), 'exclude genre'); els.xgenre.value = '';
  els.rating.value = '6'; assert.deepStrictEqual(keys(t.filtered(true)), ['series:n1:5', 'movie:r1:2'], 'min rating'); els.rating.value = '0';
  els.maxrating.value = '5'; assert.deepStrictEqual(keys(t.filtered(true)), ['movie:r1:1'], 'max rating (unrated home video left out)'); els.maxrating.value = '99';
  els.source.value = 'noarr'; assert.deepStrictEqual(keys(t.filtered(true)), ['media:s1:x'], 'source not in arr'); els.source.value = '';
  els.folder.value = '/movies/kids'; assert.deepStrictEqual(keys(t.filtered(true)), ['movie:r1:2'], 'folder'); els.folder.value = '';
  els.status.value = 'ended'; assert.deepStrictEqual(keys(t.filtered(true)), ['series:n1:5'], 'show status'); els.status.value = 'continuing'; assert.deepStrictEqual(keys(t.filtered(true)), [], 'status continuing: none'); els.status.value = '';
  els.yfrom.value = '2016'; assert.deepStrictEqual(keys(t.filtered(true)), ['movie:r1:2', 'media:s1:x'], 'year from'); els.yfrom.value = '';
  els.yto.value = '2015'; assert.deepStrictEqual(keys(t.filtered(true)), ['movie:r1:1', 'series:n1:5'], 'year to'); els.yto.value = '';
  els.yfrom.value = '2015'; els.yto.value = '2019'; assert.deepStrictEqual(keys(t.filtered(true)), ['series:n1:5', 'media:s1:x'], 'year range'); els.yfrom.value = els.yto.value = '';
  els.kind.value = 'series'; assert.deepStrictEqual(keys(t.filtered(true)), ['series:n1:5'], 'type'); els.kind.value = '';
  assert.deepStrictEqual(els.folder.options, ['/media/home', '/movies', '/movies/kids', '/tv'], 'folder options');

  // poster views: tiles instead of rows, same items and checkboxes; back to list keeps rows
  t.setView('large');
  assert.strictEqual(els['list-view'].className, 'large', 'large poster view');
  assert.strictEqual((els.rows.innerHTML.match(/class="tile /g) || []).length, t.filtered(false).length, 'one tile per item');
  assert.ok(els.rows.innerHTML.includes('src="/api/poster/s1/x"') && els.rows.innerHTML.includes('data-key="series:n1:5"'), 'tile poster + checkbox key');
  assert.ok(els.rows.innerHTML.includes('<span class="tq">Bluray-1080p</span>') && (els.rows.innerHTML.match(/class="tq"/g) || []).length === 1, 'quality on the poster, only where known');
  t.setView('list'); assert.ok(!els.rows.innerHTML.includes('class="tile ') && els.rows.innerHTML.includes('class="row '), 'list rows again');
  // delete options: exclusion row only for "remove", Options tooltip names the mode
  assert.ok(els['exclude-row'].hidden && els['opts-btn'].title.endsWith('delete files + unmonitor'), 'options: default mode shown, no exclusion row');
  mk('mode-remove').checked = true; mk('del-exclude').checked = true; t.saveOpts();
  assert.ok(!els['exclude-row'].hidden && els['opts-btn'].title.endsWith('+ import list exclusion') && t.opts.mode === 'remove' && t.opts.exclude, 'options: remove + exclude');
  els['mode-remove'].checked = false; els['del-exclude'].checked = false; t.saveOpts();
  assert.ok(els['exclude-row'].hidden && t.opts.mode === 'unmonitor', 'options: back to default');
  // pages: N per page, page controls, last page clamps after the list shrinks
  t.paging(2, 0); t.setView('list'); t.paging(2, 0); t.renderList();
  const nRows = () => (els.rows.innerHTML.match(/class="row /g) || []).length, total = t.filtered(false).length;
  assert.ok(nRows() === 2 && els.pager.innerHTML.includes(`Page 1 of ${Math.ceil(total / 2)}`), 'page 1: 2 rows (' + total + ' items)');
  t.paging(2, 99); t.renderList(); assert.ok(nRows() === total - 2 * (Math.ceil(total / 2) - 1) && els.pager.innerHTML.includes(`Page ${Math.ceil(total / 2)} of`), 'page past the end → last page');
  t.paging(100, 0); t.renderList(); assert.strictEqual(nRows(), total, 'all on one page');

  // swipe-delete the show in unmonitor mode: one call per season, then the show
  const show = t.items.find(i => i.key === 'series:n1:5');
  await t.swipeDelete(mk('cardS'), show, false, ['series:n1:5:s1']);
  assert.deepStrictEqual(posts.at(-1)[1].keys, ['series:n1:5:s1'], 'picked season only');
  assert.ok(t.items.includes(show) && show.size === 6e9 && !t.items.some(i => i.key === 'series:n1:5:s1'), 'show stays, smaller, season gone');
  await t.swipeDelete(mk('card'), show);
  assert.deepStrictEqual(posts.filter(p => p[0] === '/api/review/delete').map(p => p[1].keys[0]),
    ['series:n1:5:s1', 'series:n1:5:s2', 'series:n1:5'], 'show: seasons one by one, then the show');
  assert.ok(!t.items.some(i => i.key.startsWith('series:n1:5')), 'show + seasons gone from the library');
  // remove mode on a movie: one call with mode remove
  t.opts.mode = 'remove';
  await t.swipeDelete(mk('card2'), t.items.find(i => i.key === 'movie:r1:1'));
  assert.deepStrictEqual(posts.at(-1)[1], { keys: ['movie:r1:1'], mode: 'remove', exclude: false }, 'remove mode');
  // stats: 10 GB show (as two seasons) + 30 GB movie, per folder
  assert.strictEqual(t.stats.deleted.reduce((a, d) => a + d.size, 0), 40e9, 'freed total');
  assert.deepStrictEqual([...new Set(t.stats.deleted.map(d => d.folder))].sort(), ['/movies', '/tv'], 'freed per folder (seasons → show folder)');
  // keep via fly counts as kept
  t.fly(mk('card3'), t.items.find(i => i.key === 'movie:r1:2'), 'keep');
  assert.strictEqual(t.stats.kept, 1, 'kept counted');
  assert.deepStrictEqual(posts.at(-1), ['/api/decisions', { decision: 'keep', items: [{ key: 'movie:r1:2', title: 'Kids Movie' }] }], 'keep saved');
  // countdown: ↺ during it cancels (no delete call); letting it run out deletes
  t.opts.mode = 'unmonitor';
  let before = posts.length;
  const run = t.swipeDelete(mk('card4'), t.items.find(i => i.key === 'media:s1:x'), true);
  t.cancel(); await run;
  assert.strictEqual(posts.length, before, 'cancelled countdown: nothing deleted');
  assert.ok(t.items.some(i => i.key === 'media:s1:x'), 'cancelled: item still there');
  await t.swipeDelete(mk('card5'), t.items.find(i => i.key === 'media:s1:x'), true);
  assert.deepStrictEqual(posts.at(-1)[1].keys, ['media:s1:x'], 'countdown ran out: deleted');
  // countdown off: a single delete runs at once (no countdown); on again by default for the rest
  t.opts.countdown = false;
  t.items.push({ key: 'movie:r1:80', kind: 'movie', title: 'Now', genres: [], size: 1e9, folder: '/m' });
  t.askDelete([t.items.find(i => i.key === 'movie:r1:80')]);
  await new Promise(r => setImmediate(r));
  assert.deepStrictEqual(posts.at(-1)[1].keys, ['movie:r1:80'], 'countdown off: single delete runs at once');
  t.opts.countdown = true;
  // list delete of several (confirmed): toast with freed size from the deleted items
  t.items.push({ key: 'movie:r1:90', kind: 'movie', title: 'T1', genres: [], size: 3e9, decision: 'delete', folder: '/m' },
               { key: 'movie:r1:91', kind: 'movie', title: 'T2', genres: [], size: 2e9, decision: 'delete', folder: '/m' });
  t.askDelete(t.items.filter(i => i.key.startsWith('movie:r1:9'))); await T.confirmed();
  assert.ok(toasts.some(([k, m]) => k === 'success' && m === 'Deleted 2 items — 4.7 GB freed'), 'toast: count + freed (' + JSON.stringify(toasts.at(-1)) + ')');
  // several items → confirmation modal, no delete call yet
  const n = posts.length; t.askDelete([{ key: 'a', title: 'A', year: '', size: 1 }, { key: 'b', title: 'B', year: '', size: 1 }]); assert.strictEqual(posts.length, n, 'multi delete waits for confirmation');
  // season list open (tapped a show, picked nothing): Keep still works, it closes the list and keeps the show
  mk('watched').value = ''; mk('show').value = 'none';
  t.items.push({ key: 'series:k:1', kind: 'series', title: 'K', genres: [], rating: 5, size: 9e12, added: '', folder: '/tv' });
  const top = t.filtered(true)[0], np = posts.length;
  t.openSeasons(mk('card9'), top);
  t.swipeBtn('keep');
  await new Promise(r => setImmediate(r));
  assert.ok(posts.slice(np).some(([u, b]) => u === '/api/decisions' && b.decision === 'keep' && b.items[0].key === top.key), 'keep with the season list open');
  // posters: seasons popup, "Select all" puts the show's seasons into the selection
  t.items.push({ key: 'series:k:1:s1', parent: 'series:k:1', kind: 'season', n: 1, files: 2, title: 'K — Season 1', genres: [], size: 1 },
               { key: 'series:k:1:s2', parent: 'series:k:1', kind: 'season', n: 2, files: 2, title: 'K — Season 2', genres: [], size: 1 });
  t.selected.clear(); t.seasonPop({ preventDefault() {}, stopPropagation() {} }, 'series:k:1');
  t.seasonPopAll(); t.seasonPopClose();
  assert.deepStrictEqual([...t.selected].sort(), ['series:k:1:s1', 'series:k:1:s2'], 'season popup: select all');
  t.selected.clear();
  // max rating: items without a rating (0, shown as ★ –) don't count as low rated
  t.items.length = 0;
  t.items.push({ key: 'movie:q:1', kind: 'movie', title: 'Low', genres: [], rating: 2.5, size: 2, added: '' },
               { key: 'movie:q:2', kind: 'movie', title: 'Unrated', genres: [], rating: 0, size: 1, added: '' });
  mk('maxrating').value = '3'; assert.deepStrictEqual(keys(t.filtered(true)), ['movie:q:1'], 'max rating: unrated left out');
  mk('maxrating').value = 'none'; assert.deepStrictEqual(keys(t.filtered(true)), ['movie:q:2'], 'max rating "No rating": only unrated');
  mk('maxrating').value = '99'; assert.strictEqual(t.filtered(true).length, 2, 'max rating Any: unrated listed');
  // Options → Reset all decisions: every decided item (seasons too) back to undecided, one request
  global.confirm = () => true;
  t.items.length = 0;
  t.items.push({ key: 'movie:z:1', kind: 'movie', title: 'Z1', genres: [], rating: 5, size: 1, added: '', decision: 'keep' },
               { key: 'series:z:2:s1', parent: 'series:z:2', kind: 'season', title: 'Z2 — Season 1', genres: [], rating: 5, size: 1, added: '', decision: 'delete' },
               { key: 'movie:z:3', kind: 'movie', title: 'Z3', genres: [], size: 1 });
  mk('show').value = 'decided'; assert.deepStrictEqual(keys(t.filtered(false)).sort(), ['movie:z:1', 'series:z:2:s1'], 'show decided: kept + marked, seasons too'); mk('show').value = 'none';
  // ☑ Decisions: opens the buttons (list view), a tab filters, pressing it again closes them and goes back to Undecided
  t.setView('list'); t.toggleDecisions(); assert.ok(!mk('show-tabs').hidden, 'decisions buttons shown');
  t.setShow('keep'); assert.deepStrictEqual(keys(t.filtered(false)), ['movie:z:1'], 'kept tab');
  t.toggleDecisions(); assert.ok(mk('show').value === 'none' && mk('show-tabs').hidden, 'decisions closed: back to undecided');
  const nr = posts.length; const pr = t.resetDecisions(); mk('ask-ok').onclick(); await pr;  // OK in Erasarr's confirm window
  assert.ok(t.items.every(i => !i.decision) && posts.length === nr + 1 && posts.at(-1)[1].decision === null
    && posts.at(-1)[1].items.length === 2, 'reset all decisions');
  // watched filter: someone / nobody / everyone finished / one user; a show counts as finished at all its episodes
  t.setUsers(['anna', 'ivo']);
  t.items.length = 0;
  t.items.push({ key: 'movie:w:1', kind: 'movie', title: 'W1', genres: [], rating: 5, size: 3, added: '', watched: { anna: 1, ivo: 1 } },
               { key: 'series:w:2', kind: 'series', title: 'W2', genres: [], rating: 5, size: 2, added: '', episodes: 10, watched: { anna: 10, ivo: 4 } },
               { key: 'movie:w:3', kind: 'movie', title: 'W3', genres: [], rating: 5, size: 1, added: '', watched: {} });
  const w = f => { mk('watched').value = f; return keys(t.filtered(true)); };
  assert.deepStrictEqual([w('_any'), w('_none'), w('_all'), w('ivo')], [['movie:w:1', 'series:w:2'], ['movie:w:3'], ['movie:w:1'], ['movie:w:1', 'series:w:2']], 'watched filter');
  mk('show').value = 'delete';  // seasons are listed on their own there: filtered by their own numbers
  t.items.push({ key: 'series:w:2:s1', parent: 'series:w:2', kind: 'season', n: 1, files: 4, title: 'W2 — Season 1', genres: [], rating: 5, size: 1, added: '', decision: 'delete', watched: { anna: 4, ivo: 4 } },
               { key: 'series:w:2:s2', parent: 'series:w:2', kind: 'season', n: 2, files: 6, title: 'W2 — Season 2', genres: [], rating: 5, size: 1, added: '', decision: 'delete', watched: { anna: 6 } });
  mk('watched').value = '_all'; assert.deepStrictEqual(keys(t.filtered(false)), ['series:w:2:s1'], 'watched filter on seasons: everyone finished S1 only');
  mk('show').value = 'none';
  mk('watched').value = '';
  console.log('ok   review.html: filters, swipe delete, seasons, countdown, stats, toasts');
}

const base = require('fs').readFileSync('app/templates/base.html', 'utf8');

async function cryptoChecks() {
  eval(base.slice(base.indexOf('const CFG_ITER'), base.indexOf('// resolves with the password')) + ';globalThis.C = {encryptConfig, decryptConfig};');
  const plain = JSON.stringify({radarr_instances: [{api_key: 'SECRET-KEY-123', address: 'http://radarr:7878'}]});
  const enc = await C.encryptConfig(plain, 'correct horse');
  const e = JSON.parse(enc);
  assert.ok(e.erasarr_encrypted === 1 && e.iterations === 600000 && !enc.includes('SECRET'), 'encrypted, no plaintext');
  assert.strictEqual(await C.decryptConfig(e, 'correct horse'), plain, 'round trip');
  await assert.rejects(C.decryptConfig(e, 'wrong'), 'wrong password rejected');
  const e2 = JSON.parse(await C.encryptConfig(plain, 'correct horse'));
  assert.ok(e2.salt !== e.salt && e2.iv !== e.iv, 'fresh salt + iv per export');
  e.data = e.data.slice(0, -4) + 'AAAA';
  await assert.rejects(C.decryptConfig(e, 'correct horse'), 'tampered file rejected');
  console.log('ok   base.html: config encryption round trip, wrong password, fresh salt/iv, tampering');
}

// theme: device setting unless chosen by hand; live device switch; picking the device's theme = follow it again
function themeChecks() {
  const code = base.slice(base.indexOf('// theme: your choice'), base.indexOf('// toast notifications'))
    + base.slice(base.indexOf('function setThemeIcon'), base.indexOf('function toggleSidebar'));
  const run = (sysLight, saved) => {
    const attrs = {}, store = saved ? { 'erasarr-theme': saved } : {}, mq = { matches: sysLight, l: null, addEventListener(_, f) { this.l = f; } };
    const doc = { documentElement: { setAttribute: (k, v) => attrs[k] = v, getAttribute: k => attrs[k] }, getElementById: () => ({}) };
    const ls = { getItem: k => store[k] ?? null, setItem: (k, v) => store[k] = v, removeItem: k => delete store[k] };
    const f = new Function('document', 'matchMedia', 'localStorage', 'window', code + ';return toggleTheme;');
    const toggle = f(doc, () => mq, ls, {});
    return { theme: () => attrs['data-theme'], toggle, store, flip: v => { mq.matches = v; mq.l({ matches: v }); } };
  };
  let t = run(true); assert.strictEqual(t.theme(), 'light', 'device light → light');
  t.flip(false); assert.strictEqual(t.theme(), 'dark', 'device switches to dark → follows');
  t = run(false); assert.strictEqual(t.theme(), 'dark', 'device dark → dark');
  t = run(true, 'dark'); assert.strictEqual(t.theme(), 'dark', 'own choice wins over device');
  t.flip(false); t.flip(true); assert.strictEqual(t.theme(), 'dark', 'own choice: device switch ignored');
  t.toggle(); assert.ok(t.theme() === 'light' && !('erasarr-theme' in t.store), 'toggle to the device theme → follow the device again');
  t.toggle(); assert.ok(t.theme() === 'dark' && t.store['erasarr-theme'] === 'dark', 'toggle away from it → remembered');
  console.log('ok   base.html: theme follows the device unless chosen');
}

(async () => { themeChecks(); await cryptoChecks(); await reviewChecks(); console.log('ui checks passed'); })()
  .catch(e => { console.log('FAIL', e.message); process.exit(1); });
