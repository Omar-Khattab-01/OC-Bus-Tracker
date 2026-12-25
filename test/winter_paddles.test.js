'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const http = require('node:http');
const season = require('../public/paddle-season');
const winter = require('../data/winter_paddles.index.json');
const app = require('../server');

test('the production /winter-paddles rewrite serves the dedicated preview and redirects after activation', async (t) => {
  const config = require('../vercel.json');
  assert.equal(config.rewrites.find((rule) => rule.source === '/winter-paddles')?.destination, '/api/winter-paddles');
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-11-03T17:00:00Z') });
  const server = http.createServer(require('../api/winter-paddles'));
  server.listen(0, '127.0.0.1');
  await new Promise((resolve) => server.once('listening', resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const origin = `http://127.0.0.1:${server.address().port}`;
  let response = await fetch(origin + '/api/winter-paddles');
  assert.equal(response.status, 200);
  assert.match(response.headers.get('cache-control'), /no-store/);
  const html = await response.text();
  assert.match(html, /isWinterPaddlesPage/);
  assert.match(html, /Starts December 20, 2026/);
  t.mock.timers.setTime(Date.parse('2026-12-20T05:00:00Z'));
  response = await fetch(origin + '/api/winter-paddles', { redirect: 'manual' });
  assert.equal(response.status, 302);
  assert.equal(response.headers.get('location'), '/');
});

test('winter activates at Ottawa midnight, and weekday service respects PDF effective dates', () => {
  assert.equal(season.isWinterActive(new Date('2026-12-20T04:59:59Z')), false);
  assert.equal(season.isWinterActive(new Date('2026-12-20T05:00:00Z')), true);
  assert.equal(season.winterServiceDay('weekday', new Date('2026-12-21T17:00:00Z')), 'reduced_week');
  assert.equal(season.winterServiceDay('weekday', new Date('2027-01-02T17:00:00Z')), 'reduced_week');
  assert.equal(season.winterServiceDay('weekday', new Date('2027-01-04T05:00:00Z')), 'weekday');
  assert.equal(season.winterServiceDay('saturday', new Date('2026-12-26T17:00:00Z')), 'saturday');
  for (const day of ['2026-12-25', '2027-01-01', '2027-03-26']) {
    assert.equal(season.winterServiceDay('weekday', new Date(`${day}T17:00:00Z`)), 'sunday', day);
  }
  assert.equal(season.winterServiceDay('weekday', new Date('2026-12-28T17:00:00Z')), 'special_service');
  for (const day of ['2027-03-15', '2027-03-19', '2027-03-29']) {
    assert.equal(season.winterServiceDay('weekday', new Date(`${day}T17:00:00Z`)), 'reduced_week', day);
  }
  for (const day of ['2027-03-12', '2027-03-22', '2027-03-30']) {
    assert.equal(season.winterServiceDay('weekday', new Date(`${day}T17:00:00Z`)), 'weekday', day);
  }
});

test('winter navigation hides at activation using the same Ottawa date policy', () => {
  const elements = [{ hidden: false }, { hidden: false }];
  let timer;
  class CutoverDate extends Date { constructor(...args) { super(...(args.length ? args : ['2026-12-20T05:00:00Z'])); } }
  const context = {
    Date: CutoverDate, Intl, window: {},
    document: { createElement: () => ({}), head: { appendChild() {} },
      querySelectorAll: () => elements, addEventListener() {} },
    setInterval: (callback) => { timer = callback; },
  };
  vm.runInNewContext(fs.readFileSync(path.join(__dirname, '../public/paddle-season.js'), 'utf8'), context);
  assert.ok(elements.every((element) => element.hidden));
  assert.equal(typeof timer, 'function');
});

test('holiday lookups and the winter default follow the published service calendar', async (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-12-25T17:00:00Z') });
  const server = app.listen(0, '127.0.0.1');
  await new Promise((resolve) => server.once('listening', resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const origin = `http://127.0.0.1:${server.address().port}`;
  const dates = {
    '2026-12-20': 'sunday', '2026-12-21': 'reduced_week', '2026-12-25': 'sunday',
    '2026-12-26': 'saturday', '2026-12-27': 'sunday', '2026-12-28': 'special_service',
    '2026-12-29': 'reduced_week', '2027-01-01': 'sunday', '2027-01-02': 'saturday',
    '2027-01-03': 'sunday', '2027-01-04': 'weekday', '2027-03-14': 'sunday',
    '2027-03-15': 'reduced_week', '2027-03-20': 'saturday', '2027-03-21': 'sunday',
    '2027-03-26': 'sunday', '2027-03-29': 'reduced_week', '2027-03-30': 'weekday',
  };
  for (const [date, expected] of Object.entries(dates)) {
    t.mock.timers.setTime(Date.parse(`${date}T17:00:00Z`));
    for (const endpoint of ['/api/paddle', '/api/winter-booking']) {
      for (const suffix of ['', '&day=today']) {
        const response = await fetch(`${origin}${endpoint}?block=5-01${suffix}`);
        const result = await response.json();
        const label = `${date} ${endpoint}${suffix}`;
        if (expected === 'special_service') {
          assert.equal(response.status, 404, label);
          assert.match(result.error, /special-service paddles have not been provided/i, label);
        } else {
          assert.equal(response.status, 200, label);
          const paddle = result.paddle || result;
          assert.equal(paddle.serviceDay, expected, label);
          assert.equal(paddle.variantId, 'winter', label);
          if (result.paddleOptions) assert.equal(result.paddleOptions[0].serviceDay, expected, label);
        }
      }
    }
  }
  t.mock.timers.setTime(Date.parse('2026-12-25T17:00:00Z'));
  const absent = await fetch(`${origin}/api/winter-booking?block=900-200`);
  assert.equal(absent.status, 404, 'a weekday-only block must not default to regular weekday on Christmas');
  const preview = await fetch(`${origin}/api/winter-booking?block=900-200&day=weekday`);
  assert.equal((await preview.json()).paddle.serviceDay, 'weekday', 'explicit schedule previews remain available');
});

test('holiday Today\'s Work actions use the paddle service day and retain the calendar weekday', () => {
  const html = fs.readFileSync(path.join(__dirname, '../public/index.html'), 'utf8');
  const declaration = (name) => {
    const start = html.indexOf(`    function ${name}(`);
    assert.ok(start >= 0, name);
    const next = html.slice(start + 1).search(/\n    (?:async )?function /);
    return html.slice(start, next < 0 ? undefined : start + 1 + next);
  };
  let now;
  class HolidayDate extends Date { constructor(...args) { super(...(args.length ? args : [now])); } }
  const context = vm.createContext({
    Date: HolidayDate, Intl, window: { OCPaddleSeason: season }, currentUser: null,
    normalizeBlockValue: String, formatServiceDayLabel: String,
    readTodayWork: () => null, buildPaddleSummaryCard: () => '', renderPaddleTrips: () => '',
    getOttawaDateString: (date) => new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Toronto' }).format(date),
  });
  for (const name of ['getCurrentServiceDayKey', 'getCurrentPaddleServiceDayKey', 'getActiveDayTodayWorkEntry', 'buildPaddleDetailHtml']) {
    vm.runInContext(declaration(name), context);
  }
  for (const [date, expected] of [['2026-12-25', 'sunday'], ['2026-12-29', 'reduced_week'], ['2027-03-29', 'reduced_week']]) {
    now = `${date}T17:00:00Z`;
    assert.equal(context.getCurrentServiceDayKey(), 'weekday');
    const entry = context.getActiveDayTodayWorkEntry({ block: '5-01', paddleOptions: [
      { serviceDay: 'weekday', variantId: 'winter' }, { serviceDay: expected, variantId: 'winter' },
    ] });
    assert.equal(entry.serviceDay, expected, date);
    assert.match(context.buildPaddleDetailHtml({ block: '5-01', serviceDay: expected }), /id="saveTodayWorkBtn"/, date);
    assert.doesNotMatch(context.buildPaddleDetailHtml({ block: '5-01', serviceDay: 'weekday' }), /id="saveTodayWorkBtn"/, date);
  }
  now = '2026-12-25T04:59:59Z';
  assert.equal(context.getCurrentPaddleServiceDayKey(), 'reduced_week');
  now = '2026-12-25T05:00:00Z';
  assert.equal(context.getCurrentPaddleServiceDayKey(), 'sunday');
});

test('all winter source PDFs were imported with usable trips and weekday AM/PM blocks', () => {
  assert.equal(Object.keys(winter.sources).length, 7);
  for (const source of Object.values(winter.sources)) assert.ok(source.parsed_runs > 0);
  const days = winter.variants.winter.service_days;
  let sourcePages = 0;
  let multiPagePaddles = 0;
  for (const [day, count] of Object.entries({ weekday: 876, saturday: 437, sunday: 385, reduced_week: 748 })) {
    assert.equal(Object.keys(days[day]).length, count, day);
    for (const run of Object.values(days[day])) {
      sourcePages += run.source_page_count;
      if (run.source_page_count > 1) multiPagePaddles += 1;
      assert.equal(run.source_page_end, run.page_number + run.source_page_count - 1);
      const sequenceNeedsReview = run.trips.some((trip, index) => trip.trip_number !== index + 1);
      assert.equal(Boolean(run.parse_warnings?.length), sequenceNeedsReview, `${day} ${run.paddle_id}`);
      assert.ok(run.trips.length > 0, run.paddle_id);
      for (const trip of run.trips) assert.ok(trip.start_time && trip.end_time, `${run.paddle_id} trip ${trip.trip_number}`);
    }
  }
  assert.equal(sourcePages, 3113);
  assert.equal(multiPagePaddles, 667);
  assert.equal(days.weekday['900200'].category, 'express_900');
  const numericStop = days.saturday['019005'].trips.find((trip) => trip.trip_number === 5);
  assert.equal(numericStop.headsign, '925 Belfast');
  assert.equal(numericStop.end_time, '1:19');
  assert.equal(days.weekday['031006'].trips[10].trip_number, 11);
  assert.equal(days.weekday['031006'].trips[10].headsign, '3940 Innes Rd');
  assert.equal(days.weekday['900705'].trips[10].trip_number, 11);
  assert.match(days.sunday['098001'].parse_warnings[0], /Trip numbering needs manual review/);
  assert.equal(days.sunday['098001'].page_number, 645);
  assert.equal(days.sunday['098001'].source_page_end, 646);
  assert.equal(days.sunday['098001'].source_page_count, 2);
});

test('winter lookup serves actual distinct schedules, validates input, and never marks future trips live', async (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-11-03T17:00:00Z') });
  const server = app.listen(0, '127.0.0.1');
  await new Promise((resolve) => server.once('listening', resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const origin = `http://127.0.0.1:${server.address().port}`;
  const request = async (url, init) => {
    const response = await fetch(origin + url, init);
    return { status: response.status, data: await response.json() };
  };
  const result = await request('/api/winter-booking?block=5-01');
  assert.equal(result.status, 200);
  assert.deepEqual(new Set(result.data.paddleOptions.map((option) => option.serviceDay)),
    new Set(['weekday', 'saturday', 'sunday', 'reduced_week']));
  assert.equal(result.data.paddle.paddleId, '005001');
  assert.equal(result.data.paddle.isLiveDay, false);
  assert.equal(result.data.paddle.activeTrip, null);
  const multiPage = await request('/api/winter-booking?block=6-1&day=weekday');
  assert.equal(multiPage.data.paddle.trips.at(-1).trip_number, 19);
  assert.equal(multiPage.data.paddle.trips.at(-1).end_time, '0:54');
  assert.equal(multiPage.data.paddle.sourceWarning, null);
  const roadway = await request('/api/winter-booking?block=10-2&day=weekday');
  assert.equal(roadway.data.paddle.trips[0].end_time, '4:44');
  const garage = await request('/api/winter-booking?block=74-9&day=weekday');
  assert.equal(garage.data.paddle.trips.at(-1).end_time, '17:35');
  assert.match(garage.data.paddle.trips.at(-1).next_directions, /INTO GARAGE/);
  const overnightGarage = await request('/api/winter-booking?block=98-1&day=saturday');
  assert.equal(overnightGarage.data.paddle.trips.at(-1).garageReturn.arrivalTime, '00:50');
  assert.equal(overnightGarage.data.paddle.trips.at(-1).garageReturn.durationMinutes, 15);
  const saturday = await request('/api/winter-booking?block=5-01&day=sat');
  assert.equal(saturday.data.paddle.effective, 'December 26, 2026');
  assert.notDeepEqual(result.data.paddle.trips, saturday.data.paddle.trips);
  const reduced = await request('/api/winter-booking?block=5-01&day=reduced_week');
  assert.equal(reduced.data.paddle.sourceId, 'winter_reduced_low');
  const amPm = await request('/api/winter-booking', { method: 'POST',
    headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ message: '900-200' }) });
  assert.equal(amPm.data.paddle.sourceId, 'winter_weekday_am_pm');
  assert.deepEqual(amPm.data.paddleOptions.map((option) => option.serviceDay), ['weekday']);
  assert.equal((await request('/api/winter-booking?block=999-999')).status, 404);
  assert.equal((await request('/api/winter-booking?block=5-01&day=invalid')).status, 400);
  assert.equal((await request('/api/winter-booking?block=bad')).status, 400);
  assert.equal((await request('/api/paddle?block=5-01&day=weekday')).data.variantId, 'fall');
  const sourceWarning = await request('/api/winter-booking?block=98-1&day=sunday');
  assert.match(sourceWarning.data.paddle.sourceWarning, /Trip numbering needs manual review/);
  assert.deepEqual(sourceWarning.data.paddle.trips, []);
  assert.equal(sourceWarning.data.paddle.sourcePdfUrl, undefined);
  assert.equal(result.data.paddle.sourcePdfUrl, undefined);
  for (const file of ['index.html', 'summer-booking.html']) {
    const html = fs.readFileSync(path.join(__dirname, '../public', file), 'utf8');
    assert.doesNotMatch(html, /Open Original PDF|sourcePdfUrl/);
  }
});

test('regular lookup and saved old variants switch to winter without falling back to retired paddles', async (t) => {
  const server = app.listen(0, '127.0.0.1');
  await new Promise((resolve) => server.once('listening', resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const origin = `http://127.0.0.1:${server.address().port}`;
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-12-20T17:00:00Z') });
  let response = await fetch(origin + '/api/paddle?block=5-01&day=sunday&variant=fall');
  assert.equal((await response.json()).variantId, 'winter');
  response = await fetch(origin + '/winter-paddles', { redirect: 'manual' });
  assert.equal(response.status, 302);
  assert.equal(response.headers.get('location'), '/');
  t.mock.timers.setTime(Date.parse('2026-12-21T17:00:00Z'));
  response = await fetch(origin + '/api/paddle?block=5-01&day=weekday&variant=fall');
  const reduced = await response.json();
  assert.equal(reduced.variantId, 'winter');
  assert.equal(reduced.serviceDay, 'reduced_week');
  for (const date of ['2026-12-25', '2027-01-01', '2027-03-26']) {
    t.mock.timers.setTime(Date.parse(`${date}T17:00:00Z`));
    response = await fetch(origin + '/api/paddle?block=5-01&day=weekday&variant=fall');
    assert.equal((await response.json()).serviceDay, 'sunday', date);
  }
  t.mock.timers.setTime(Date.parse('2026-12-28T17:00:00Z'));
  for (const suffix of ['', '&day=weekday']) {
    response = await fetch(origin + '/api/paddle?block=5-01' + suffix);
    assert.equal(response.status, 404);
    assert.match((await response.json()).error, /special service/i);
  }
  t.mock.timers.setTime(Date.parse('2027-03-29T17:00:00Z'));
  response = await fetch(origin + '/api/paddle?block=5-01&day=weekday');
  assert.equal((await response.json()).serviceDay, 'reduced_week');
  t.mock.timers.setTime(Date.parse('2027-01-04T17:00:00Z'));
  response = await fetch(origin + '/api/paddle?block=5-01&day=weekday&variant=fall');
  const regular = await response.json();
  assert.equal(regular.variantId, 'winter');
  assert.equal(regular.serviceDay, 'weekday');
  assert.equal(regular.effective, 'January 04, 2027');
  // This block exists in fall on Sunday but is absent from winter Sunday.
  const fall = require('../data/paddles.index.json').variants.fall.service_days.sunday;
  const absent = Object.keys(fall).find((id) => !winter.variants.winter.service_days.sunday[id]);
  assert.ok(absent);
  const block = `${Number(absent.slice(0, 3))}-${Number(absent.slice(3))}`;
  response = await fetch(origin + `/api/paddle?block=${block}&day=sunday&variant=fall`);
  assert.equal(response.status, 404);
});
