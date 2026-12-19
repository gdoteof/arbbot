const fs = require('node:fs');
const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');

const html = fs.readFileSync(new URL('../src/index.html', `file://${__dirname}/`), 'utf8');
const helpers = html.match(/function capitalAge[\s\S]*?(?=function venueSummary)/)?.[0];
assert.ok(helpers, 'capital freshness helpers are present');
const context = {S:{data:{books:null}}, Infinity};
vm.runInNewContext(helpers, context);

test('cached executable marks and snapshot metadata expire on the local clock', () => {
  const books = {at:100, max_age_s:180, producer_alive:true};
  const leg = {executable_mark_at:100};
  const holdings = [leg, {executable_mark_at:100}];
  assert.equal(context.capitalAge(books, 110), 10);
  assert.equal(context.capitalAge(books, 281), 181);
  assert.equal(context.capitalFresh(books, 280), true);
  assert.equal(context.executableLegFresh(leg, books, 280), true);
  assert.equal(holdings.filter(h => context.executableLegFresh(h, books, 280)).length, 2);
  assert.equal(context.capitalFresh(books, 281), false);
  assert.equal(context.executableLegFresh(leg, books, 281), false);
  assert.equal(holdings.filter(h => context.executableLegFresh(h, books, 281)).length, 0);
});

test('future source marks fail closed', () => {
  const books = {at:100, max_age_s:180, producer_alive:true};
  const leg = {executable_mark_at:111};
  assert.equal(context.executableLegFresh(leg, books, 110), false);
});

test('lot marks expire on the local clock, with the snapshot, and tolerate a slow browser clock', () => {
  const books = {at:100, max_age_s:180, producer_alive:true, position_map:{lot_marks:{at:100, max_age_s:900}}};
  assert.equal(context.lotMarksFresh(books, 110), true);
  assert.equal(context.lotMarksFresh(books, 96), false, 'the snapshot itself is from the future');
  books.at = 900;
  assert.equal(context.lotMarksFresh(books, 1000), true);
  assert.equal(context.lotMarksFresh(books, 1001), false, 'marks past their limit');
  books.position_map.lot_marks.at = 1004;
  assert.equal(context.lotMarksFresh(books, 1000), true, 'a few seconds ahead is clock skew');
  books.position_map.lot_marks.at = 1006;
  assert.equal(context.lotMarksFresh(books, 1000), false);
  books.position_map.lot_marks.at = null;
  assert.equal(context.lotMarksFresh(books, 1000), false, 'unreadable marks');
  books.position_map.lot_marks.at = 990;
  assert.equal(context.lotMarksFresh(books, 1000), true);
  books.position_map.lot_marks.feeds_down = 'the recorder reports kalshi-ws stale';
  assert.equal(context.lotMarksFresh(books, 1000), false, 'marks priced off a feed that is not live');
  books.position_map.lot_marks.feeds_down = null;
  assert.equal(context.lotMarksFresh({...books, producer_alive:false}, 1000), false);
});

test('capital view re-renders cached age and quote state without a fetch', () => {
  assert.match(html, /snapshot \$\{dur\(capitalAge\(b\)\)\} old/);
  assert.match(html, /const fresh=lotMarksFresh\(b\), marks=pm\.lot_marks/);
  assert.match(html, /const worth=\(r\)=>fresh\?r\.now_usd:null, left=\(r\)=>fresh\?r\.carry_left_usd:null;/);
  assert.match(html, /pctf\(fresh\?r\.apr_pct:null\)/);
  assert.doesNotMatch(html.replace(/fresh\?r\.(now_usd|carry_left_usd):null/g, ''), /\.(now_usd|carry_left_usd)/,
    'every read of a figure that comes off the books goes through the freshness gate');
  assert.match(html, /u\.mark!=null&&!executableLegFresh\(u\)/);
  assert.match(html, /setInterval\(\(\) => \{ if\(page\(\)==='\/'&&S\.data\.books\) render\(\); \}, 5000\)/);
});
