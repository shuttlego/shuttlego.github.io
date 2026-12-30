/* Get-off alarm (server switch getoff_alarm): the guidance in the trip's page, its windows and what the app answers.
 *
 * index.html draws one button on a card and one under the trip, and reads this file when it is needed: at the first
 * tap, or at once when the app says that a guidance is on. The app (GetOffGuide in both) follows the phone's position,
 * decides and rings by itself, with the page asleep or gone. The page only hands over the trip and shows what the app
 * tells it:
 *   page -> app  getoffCall(name, json)              start, stop, ack, board, set, settings, seen, ...
 *   app -> page  ShuttleGoNativeGetoff.onState(state)
 * There is no screen of its own: while a guidance is on, the trip's page of that route has a bar with what comes next in
 * place of the total under it, the stops say which are behind, and the map follows the phone; its card in the list has a
 * line with the same words. The page draws these parts anew whenever it likes and calls draw(): what is put into them
 * here is put in again then.
 * A trip is { v, id, name, date, dep, depText, to, reserve, rule, stops: [{ n, lat, lng, s, a, p }], view }. stops[0] is where
 * the user gets on, stops[to] where they get off; s: seconds from the departure to the time shown for the stop,
 * a: seconds from the stop before it for the alarm by the clock, short on purpose. view is for this page alone (which
 * route it is, the walk, the next departures): the app keeps it and gives it back after a restart.
 */
(function () {
  'use strict';
  var host = window.__sgGetoffHost;
  if (!host || !host.openTrip || window.__sgGetoff) return;   // a page of an older release has another way of showing it

  var INTRO_KEY = 'sg_getoff_intro', KEEP_KEY = 'sg_getoff_route';
  var RESERVE_SEC = 3600;          // a departure farther away than this is kept for later (index.html says so on the button)
  var REMIND_SEC = 600;
  var BOARD_SEC = 180;             // "이미 탔어요" from this long before the departure
  var DONE_SHOWN_SEC = 1800;       // how it ended is still worth a window this long after
  // When the app rings: this many seconds before the stop, or this many meters from it. Changed here, no new app is
  // needed (from 0.2.1 (9); GetOffEngine.Rule also takes go and early, see scripts/getoff/engine.py for all four).
  var RULE = { sec: 120, near: 500 };
  var DAYS = ['일', '월', '화', '수', '목', '금', '토'];

  var state = { on: false };       // the last the app said
  var pending = null;              // the trip the app was asked to start, until it answers
  var done = null;                 // how the last one ended, while its window is open
  var endedSeen = '';
  var askedAway = '';              // "타셨나요?" was put away for this trip
  var layer = null, alarmEl = null, floatEl = null, toastEl = null, toastTimer = 0, clock = 0, briefWas = '';
  // What is put into the page: the bar under the trip, the mark over its map, the line on the card.
  var barEl = null, chipEl = null, stripEl = null, busEl = null;
  var passedWas = null, phaseWas = '', touchedAt = 0;      // where the stops were scrolled for, what the map was moved for
  var settling = 0;                                        // until then a trip just opened still grows: its place is kept
  var cardSeen = false, cardWatched = null, cardWatcher = null;

  // ── Small helpers ────────────────────────────────────────────────────────────────────────────────
  function esc(text) { return host.esc(text); }
  function now() { return Math.floor(Date.now() / 1000); }
  function minutes(seconds) { return Math.max(1, Math.round(seconds / 60)); }
  function span(value) { return value < 60 ? value + '분' : Math.floor(value / 60) + '시간' + (value % 60 ? ' ' + value % 60 + '분' : ''); }
  function meters(value) { return value >= 950 ? (value / 1000).toFixed(1) + 'km' : Math.max(10, Math.round(value / 50) * 50) + 'm'; }
  function kst(epoch) { return new Date((epoch + 9 * 3600) * 1000); }
  function two(value) { return ('0' + value).slice(-2); }
  function hhmm(epoch) { var at = kst(epoch); return two(at.getUTCHours()) + ':' + two(at.getUTCMinutes()); }
  function spoken(epoch) {
    var at = kst(epoch), hour = at.getUTCHours();
    return (hour < 12 ? '오전 ' : '오후 ') + (hour % 12 || 12) + ':' + two(at.getUTCMinutes());
  }
  function day(epoch) { var at = kst(epoch); return (at.getUTCMonth() + 1) + '/' + at.getUTCDate() + '(' + DAYS[at.getUTCDay()] + ')'; }
  // 정자역이, 서현이: the particle after a name, by its last letter.
  function subject(name) {
    var letters = String(name).replace(/\([^)]*\)\s*$/, '').trim(), code = letters.charCodeAt(letters.length - 1);
    if (code >= 0xAC00 && code <= 0xD7A3) return name + ((code - 0xAC00) % 28 ? '이' : '가');
    return name + '이(가)';
  }
  function store(key, value) {
    try {
      if (value === undefined) return localStorage.getItem(key);
      if (value === null) localStorage.removeItem(key); else localStorage.setItem(key, value);
    } catch (e) {}
    return null;
  }
  function call(name, data) {
    try { host.bridge().getoffCall(name, JSON.stringify(data || {})); } catch (e) {}
  }
  function icon(name, size, width) {
    return '<svg width="' + (size || 22) + '" height="' + (size || 22) + '" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="' + (width || 2) +
      '" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + ICONS[name] + '</svg>';
  }
  var ICONS = {
    menu: '<path d="M4 6.5h16M4 12h16M4 17.5h16"/>',
    right: '<path d="M9 5l7 7-7 7"/>',
    x: '<path d="M6 6l12 12M18 6L6 18"/>',
    check: '<path d="M5 12.5l4.5 4.5L19 7.5"/>',
    bell: '<path d="M6 10a6 6 0 0 1 12 0c0 5 2 6.5 2 6.5H4S6 15 6 10z"/><path d="M10 20a2.2 2.2 0 0 0 4 0"/>',
    locate: '<circle cx="12" cy="12" r="7"/><path d="M12 2.5v4.5M12 17v4.5M2.5 12H7M17 12h4.5"/>',
    pin: '<path d="M12 21.5s7-7.3 7-12.5a7 7 0 0 0-14 0c0 5.2 7 12.5 7 12.5z"/><circle cx="12" cy="9" r="2.5"/>',
    pinoff: '<path d="M7.5 4A7 7 0 0 1 19 9c0 1.7-.7 3.6-1.7 5.4M14.5 18.6C13.2 20.3 12 21.5 12 21.5S5 14.2 5 9c0-.6.1-1.2.2-1.8M3.5 3.5l17 17"/>',
    sound: '<path d="M4 9.5v5h3.5L12 18.5v-13L7.5 9.5z"/><path d="M15.5 9a4.2 4.2 0 0 1 0 6M18 6.5a7.7 7.7 0 0 1 0 11"/>',
    vibrate: '<rect x="8" y="4" width="8" height="16" rx="1.8"/><path d="M4.5 8.5v7M19.5 8.5v7"/>',
    flag: '<path d="M6 21V4h11l-2 4 2 4H6"/>'
  };
  var BUS = '<svg viewBox="0 0 24 24" aria-hidden="true"><path fill="currentColor" fill-rule="evenodd" d="M6 3h12a2.5 2.5 0 0 1 2.5 2.5V17a2 2 0 0 1-1.5 1.9V21h-3v-2H8v2H5v-2.1A2 2 0 0 1 3.5 17V5.5A2.5 2.5 0 0 1 6 3zm.3 3v6h11.4V6zM7.5 14a1.3 1.3 0 1 0 0 2.6 1.3 1.3 0 0 0 0-2.6zm9 0a1.3 1.3 0 1 0 0 2.6 1.3 1.3 0 0 0 0-2.6z"/></svg>';

  // ── The trip handed to the app ───────────────────────────────────────────────────────────────────
  function minutesOf(text) {
    var match = /^(\d{1,2}):(\d{2})/.exec(String(text || ''));
    return match ? Number(match[1]) * 60 + Number(match[2]) : null;
  }
  // Forward on the clock; null when one is not known, or when it only looks like most of a day (an estimate that lies
  // a minute before the stop it follows).
  function ahead(from, to) {
    var a = minutesOf(from), b = minutesOf(to);
    if (a == null || b == null) return null;
    var diff = (b - a + 1440) % 1440;
    return diff > 720 ? null : diff;
  }
  function elapsed(row) { return row && row.estimated_elapsed_min != null && isFinite(row.estimated_elapsed_min) ? Number(row.estimated_elapsed_min) : null; }
  function stopsOf(rows) {
    var last = 0;
    return rows.map(function (row, i) {
      var first = rows[0], before = rows[i - 1], stop = { n: String(row.stop_name || ''), lat: Number(row.lat), lng: Number(row.lng), s: null, a: null };
      if (!i) { stop.s = stop.a = 0; return stop; }
      // The line from the stop before it: the app sees on it where the bus is, also when it comes by a stop early.
      var line = String(before.next_encoded_polyline || '').trim();
      if (line) stop.p = line;
      var shown = ahead(first.eta_time, row.eta_time);
      if (shown == null && elapsed(row) != null && elapsed(first) != null) shown = elapsed(row) - elapsed(first);
      if (shown != null) stop.s = last = Math.max(last, Math.round(shown * 60));
      // The shorter of the timetable's leg and three quarters of the estimated one: better too early than too late.
      var legs = [];
      if (elapsed(row) != null && elapsed(before) != null) legs.push(Math.max(0, elapsed(row) - elapsed(before)));
      var leg = ahead(before.eta_time, row.eta_time);
      if (leg != null) legs.push(leg * 0.75);
      if (legs.length) stop.a = Math.round(Math.min.apply(null, legs) * 60);
      return stop;
    });
  }
  // o: { rows, from, to, base: when the departure leaves the first stop of the line, time: that on the clock, ... }
  function tripOf(o) {
    var rows = o.rows.slice(o.from), first = rows[0];
    var offset = ahead(o.time, first.eta_time);
    if (offset == null) offset = elapsed(first) || 0;
    var dep = o.base + offset * 60;
    var trip = {
      v: 1, id: o.routeId + '|' + dep, name: String(o.name || ''), date: day(dep), dep: dep, depText: hhmm(dep), to: o.to - o.from,
      reserve: dep - now() > RESERVE_SEC, rule: RULE, stops: stopsOf(rows),
      view: {
        route_id: o.routeId, day_type: o.dayType, run_day: o.runDay, base: o.base, time: o.time, offset: offset,
        ids: rows.map(function (row) { return row.stop_uuid || row.stop_name; }),
        walk: o.walk ? Object.assign({}, o.walk, { to: o.to - o.from }) : null, place: o.place || null, next: o.next || []
      }
    };
    return trip.stops.every(function (stop) { return isFinite(stop.lat) && isFinite(stop.lng) && stop.lat && stop.lng; }) ? trip : null;
  }
  function tripFromCard(context) {
    var option = context.option, offer = context.offer;
    return host.detail(option).then(function (detail) {
      var rows = Array.isArray(detail && detail.route_stops) ? detail.route_stops : [];
      var ends = host.ends(rows, option, context.isDepart), from = rows.indexOf(ends.boardStop), to = rows.indexOf(ends.alightStop);
      if (from < 0 || to <= from) return null;
      return tripOf({
        rows: rows, from: from, to: to, base: offer.base, time: offer.clock, routeId: option.route_id, name: option.route_name,
        dayType: offer.dayType, runDay: offer.runDay, walk: context.isDepart ? null : host.walk(option), place: context.isDepart ? null : host.place(), next: offer.next
      });
    });
  }
  // The same ride on a later departure of the day.
  function tripOnNext(trip, next) {
    var v = trip.view;
    return host.detailOf(v.route_id, v.day_type, next.time, v.run_day).then(function (detail) {
      var rows = Array.isArray(detail && detail.route_stops) ? detail.route_stops : [], from = -1, to = -1;
      rows.forEach(function (row, i) {
        var id = row.stop_uuid || row.stop_name;
        if (from < 0 && id === v.ids[0]) from = i;
        else if (from >= 0 && to < 0 && id === v.ids[trip.to]) to = i;
      });
      if (from < 0 || to < 0) return null;
      return tripOf({
        rows: rows, from: from, to: to, base: next.base, time: next.time, routeId: v.route_id, name: trip.name, dayType: v.day_type,
        runDay: v.run_day, walk: v.walk, place: v.place, next: v.next.filter(function (item) { return item.base > next.base; })
      });
    });
  }

  // ── What the app says ────────────────────────────────────────────────────────────────────────────
  function receive(next) {
    var was = state;
    state = next && typeof next === 'object' ? next : { on: false };
    if (state.on && !(state.trip && Array.isArray(state.trip.stops))) state.on = false;
    if (pending && state.on && state.trip.id === pending.id) {
      pending = null;
      closeLayer();
      started();
    } else if (pending && state.startProblem) {
      askPermission(state.startProblem);
    }
    if (state.open) {
      call('opened');
      if (state.on) openTrip();
    }
    if (state.on) {
      done = null;
      if (state.ringing && !was.ringing) host.event('getoff_ring_' + (state.why === 'time' ? 'time' : 'gps'));
      if (state.phase === 'ask' && askedAway !== state.trip.id && !layer) askBoarded();
      else if (state.phase !== 'ask' && layer && layer.kind === 'ask') closeLayer();
    } else {
      if (layer && /^(menu|stops|ask)$/.test(layer.kind)) closeLayer(true);   // ended from the notification
      if (state.ended) ended(state.ended);
    }
    compareBus();
    render();
  }
  function started() {
    var trip = state.trip, stop = trip.stops[trip.to].n;
    keep(true);
    if (state.reserved) {
      host.event('getoff_reserve');
      toast('안내를 예약했어요. ' + day(trip.dep) + ' ' + spoken(trip.dep - REMIND_SEC) + '에 알림을 보내 드려요.');
      return;
    }
    host.event('getoff_start');
    openTrip().then(function () { toast('안내를 시작했어요. ' + subject(stop) + ' 약 ' + minutes(RULE.sec) + '분 거리로 가까워지면 알람이 울려요.'); });
  }
  function ended(end) {
    var key = end.id + '|' + end.at;
    if (endedSeen === key) return;
    endedSeen = key;
    host.event('getoff_end_' + String(end.why || 'other').replace(/[^a-z]/g, '_'));
    if (end.lead != null) host.event('getoff_lead_' + (end.lead < 30 ? 'under30s' : end.lead < 60 ? 'under1m' : end.lead < 600 ? 'ok' : 'over10m'));
    if (layer) closeLayer();
    if (now() - Number(end.at) > DONE_SHOWN_SEC) { call('seen'); return; }
    done = end;
    // Said under the trip where that is open, else in a window.
    var spot = where();
    if (!(spot && spot.trip)) openLayer('sheet', doneHtml(end), 'done', doneClosed);
  }
  function doneClosed() {
    if (!done) return;
    done = null;
    call('seen');
    render();
  }

  // ── Starting, ending ─────────────────────────────────────────────────────────────────────────────
  function press(action, context) {
    if (!host.inApp()) {
      if (host.isApp()) askUpdate(); else askApp(context);
      return Promise.resolve();
    }
    if (action === 'open') return openTrip();
    if (action === 'stop') { confirmStop(); return Promise.resolve(); }
    return tripFromCard(context).then(function (trip) {
      if (!trip) { toast('이 노선은 아직 안내할 수 없어요.'); return; }
      var end = trip.stops[trip.to].s;
      if (end != null && trip.dep + end + DONE_SHOWN_SEC < now()) { toast('이미 도착했을 셔틀이에요. 다른 시간을 골라 주세요.'); return; }
      if (state.on && state.trip.id !== trip.id) confirmSwap(trip); else introduce(trip);
    }, function () { toast('노선 정보를 불러오지 못했어요. 잠시 후 다시 눌러 주세요.'); });
  }
  function introduce(trip) {
    if (store(INTRO_KEY)) { start(trip); return; }
    function row(name, title, text) {
      return '<div class="go-intro-row"><span class="go-tile">' + icon(name) + '</span><div><b>' + title + '</b><p>' + text + '</p></div></div>';
    }
    openLayer('sheet', '<h1>내릴 때를 알려 드려요</h1><p class="go-text">시작하려면 위치와 알림을 허용해 주세요.</p>' +
      row('pin', '위치', '안내하는 동안 화면이 꺼져 있어도 위치를 확인해요. 이 위치는 폰 안에서만 써요.') +
      row('bell', '알림', '내릴 정류장이 약 ' + minutes(RULE.sec) + '분 거리로 가까워지면 소리와 진동으로 알려요. 버스가 늦어도 실제 위치를 보고 울려요.') +
      row('check', '자동으로 끝나요', '내리면 위치 확인도 바로 멈춰요.') +
      '<div class="go-stack">' + button('계속', 'fill', 'go') + button('다음에', 'text', 'close') + '</div>', 'intro');
    onLayer('go', function () { store(INTRO_KEY, '1'); closeLayer(); start(trip); });
  }
  function start(trip) {
    pending = trip;
    call('start', trip);
  }
  function confirmStop() {
    if (!state.on) return;
    if (state.reserved) { call('stop'); host.event('getoff_cancel'); toast('예약을 취소했어요.'); return; }
    dialog('안내를 끝낼까요?', esc(state.trip.stops[state.trip.to].n) + '에 가까워져도 알람이 울리지 않아요.', button('안내 종료', 'soft', 'go') + button('계속 안내', 'fill', 'close'));
    onLayer('go', function () { closeLayer(); call('stop'); host.event('getoff_stop'); });
  }
  function confirmSwap(trip) {
    var stop = state.trip.stops[state.trip.to].n, kept = state.reserved;
    dialog(kept ? '예약을 바꿀까요?' : '지금 안내를 끝내고 바꿀까요?',
      kept ? state.trip.date + ' ' + state.trip.depText + ' 셔틀의 안내가 예약되어 있어요.' : esc(stop) + ' 하차 안내가 켜져 있어요.',
      button('그대로 두기', 'soft', 'close') + button('바꾸기', 'fill', 'go'));
    onLayer('go', function () { closeLayer(); introduce(trip); });
  }
  function askBoarded() {
    var trip = state.trip, next = (trip.view && trip.view.next || []).filter(function (item) { return item.base + trip.view.offset * 60 > now(); })[0];
    openLayer('sheet', '<h1>' + trip.depText + ' 셔틀에 타셨나요?</h1><p class="go-text">출발하고 15분이 지났는데 아직 움직이지 않는 것 같아요.</p><div class="go-stack">' +
      button('탔어요', 'fill', 'board') + (next ? button(hhmm(next.base + trip.view.offset * 60) + ' 셔틀로 바꾸기', 'line', 'next') : '') + button('안내 종료', 'text', 'stop') + '</div>', 'ask', function () { askedAway = trip.id; });
    onLayer('board', function () { closeLayer(); boarded('tap'); });
    onLayer('stop', function () { closeLayer(); call('stop'); host.event('getoff_stop'); });
    onLayer('next', function (el) {
      el.disabled = true;
      tripOnNext(trip, next).then(function (other) {
        closeLayer();
        if (other) start(other); else toast('다음 셔틀을 불러오지 못했어요.');
      }, function () { el.disabled = false; toast('다음 셔틀을 불러오지 못했어요. 잠시 후 다시 눌러 주세요.'); });
    });
  }
  // On the bus: said by hand, or seen (compareBus). The app takes it as final.
  function boarded(how) {
    call('board');
    host.event('getoff_board_' + how);
  }
  // The app tells it from the phone alone, and late when the bus crawls. While the trip is open the page has the bus's
  // place as well: the two going the same way side by side, farther than anybody walks, is the ride. Places apart, old ones
  // or none say nothing. Tried on a day's bus runs, and on people who only stand or walk there: design, chapter 18.
  var SIDE = { early: 600, exact: 50, near: 60, drift: 45, ahead: 40, walk: 1.8, far: 250, gap: 20, keep: 180 };
  var side = { id: '', phone: [], buses: {} };
  function compareBus() {
    var trip = state.on && !state.reserved && !riding() ? state.trip : null, at = Number(state.fixAt);
    if (!trip || !host.buses || now() < trip.dep - SIDE.early) return;   // (a page of an older release has none)
    if (side.id !== trip.id) side = { id: trip.id, phone: [], buses: {} };
    function add(list, one) {
      if (list.length && one.at <= list[list.length - 1].at) return;
      list.push(one);
      while (list[0].at < one.at - SIDE.keep) list.shift();
    }
    if (place() && !(Number(state.acc) > SIDE.exact)) add(side.phone, { at: at, lat: Number(state.lat), lng: Number(state.lng) });
    host.buses(trip).forEach(function (bus) {
      if (!bus.id || !isFinite(bus.at)) return;
      var seen = side.buses[bus.id] = side.buses[bus.id] || [];
      add(seen, { at: bus.at, lat: bus.lat, lng: bus.lon });
      if (!side.said && sideBySide(seen, trip.stops[0])) { side.said = true; boarded('seen'); }
    });
  }
  // Where the phone was at that time, between two of its places; null when they are too far apart to say.
  function phoneAt(at) {
    for (var i = side.phone.length - 1; i > 0; i -= 1) {
      var a = side.phone[i - 1], b = side.phone[i];
      if (at > b.at) return null;
      if (at < a.at) continue;
      if (b.at - a.at > SIDE.gap) return null;
      var part = (at - a.at) / (b.at - a.at);
      return { lat: a.lat + part * (b.lat - a.lat), lng: a.lng + part * (b.lng - a.lng) };
    }
    return null;
  }
  // From the latest place back, as long as the two stay together.
  function sideBySide(seen, stop) {
    var last = null, offs = [];
    for (var i = seen.length - 1; i >= 0; i -= 1) {
      var bus = seen[i], phone = phoneAt(bus.at);
      if (!phone) { if (last) return false; continue; }
      // Which way of the bus it is, as a place beside the stop: that stays as it is for one who sits in it.
      var off = { lat: stop.lat + phone.lat - bus.lat, lng: stop.lng + phone.lng - bus.lng };
      if (steps(phone, bus) > SIDE.near || offs.some(function (other) { return steps(other, off) > SIDE.drift; })) return false;
      offs.push(off);
      if (!last) { last = { bus: bus, phone: phone }; continue; }
      var went = Math.min(steps(bus, last.bus), steps(phone, last.phone));
      if (offs.length > 2 && went >= Math.min(SIDE.far, SIDE.ahead + SIDE.walk * (last.bus.at - bus.at)) && steps(last.bus, stop) - steps(bus, stop) >= went / 2) return true;
    }
    return false;
  }
  function steps(a, b) { return apart(a, b) * 111000; }
  // What is missing before the app can start (the start is kept until it is allowed), or in the middle of a ride.
  var PROBLEMS = {
    location: ['pinoff', '위치를 허용해 주세요', '내릴 정류장에 가까워졌는지 알려면 위치가 필요해요. 설정에서 위치를 ‘앱 사용 중에만 허용’으로 바꿔 주세요.'],
    precise: ['pinoff', '정확한 위치를 켜 주세요', '대략적인 위치로는 내릴 정류장에 가까워졌는지 알 수 없어요. 설정에서 ‘정확한 위치’를 켜 주세요.'],
    service: ['pinoff', '폰의 위치를 켜 주세요', '폰의 위치 기능이 꺼져 있어요. 켜면 안내를 시작할 수 있어요.'],
    notify: ['bell', '알림을 허용해 주세요', '화면이 꺼져 있을 때 내릴 때를 알리려면 알림이 필요해요. 설정에서 셔틀Go 알림을 켜 주세요.']
  };
  function askPermission(what) {
    var text = PROBLEMS[what];
    if (!text) { pending = null; toast('이 노선은 아직 안내할 수 없어요.'); return; }
    openLayer('dialog', '<span class="go-tile">' + icon(text[0], 25) + '</span><h1>' + text[1] + '</h1><p class="go-text">' + text[2] + '</p><div class="go-pair">' +
      button('닫기', 'soft', 'close') + button('설정 열기', 'fill', 'go') + '</div>', 'permission', function () { pending = null; call('cancelStart'); });
    onLayer('go', function () { closeLayer(true); call('settings', { what: what }); });
    host.event('getoff_problem_' + what);
  }
  function askApp(context) {
    // The route goes along as a shared link; without one the app opens on its first screen. Made while the window is read:
    // Safari may not open an app after a wait that follows the tap.
    var link = host.shareToken(context.option, context.card).then(null, function () { return ''; });
    openLayer('dialog', '<img class="go-app-icon" src="/images/app_main_icon.png" width="52" height="52" alt=""><h1>하차 알림은 앱에서 쓸 수 있어요</h1>' +
      '<p class="go-text">화면을 꺼도 내릴 때를 알려 드리려면 셔틀Go 앱이 필요해요. 지금 보던 노선이 앱에서 바로 열려요.</p><div class="go-stack">' +
      button('앱으로 열기', 'fill', 'go') + '<p class="go-hint">앱이 없으면 설치 화면으로 이동해요.</p>' + button('닫기', 'text', 'close') + '</div>', 'app');
    onLayer('go', function (el) {
      el.disabled = true;
      host.event('getoff_open_app');
      link.then(function (token) { closeLayer(); host.openApp(token); });
    });
  }
  function askUpdate() {
    openLayer('dialog', '<img class="go-app-icon" src="/images/app_main_icon.png" width="52" height="52" alt=""><h1>앱을 업데이트하면 쓸 수 있어요</h1>' +
      '<p class="go-text">하차 알림은 새 버전부터 돼요. 업데이트한 뒤 다시 눌러 주세요.</p><div class="go-stack">' +
      button('업데이트', 'fill', 'go') + button('닫기', 'text', 'close') + '</div>', 'update');
    onLayer('go', function () { closeLayer(); host.openStore(); });
  }

  // ── Windows over the page: one at a time ─────────────────────────────────────────────────────────
  function button(label, look, action) { return '<button type="button" class="go-btn is-' + look + '" data-go="' + action + '">' + label + '</button>'; }
  function openLayer(shape, html, kind, onClose) {
    if (layer) layer.el.remove();
    hideToast();
    var el = document.createElement('div');
    el.className = 'go-layer is-' + shape;
    el.innerHTML = '<div class="go-window" role="dialog" aria-modal="true" tabindex="-1">' + (shape === 'sheet' && kind !== 'menu' ? '<i class="go-handle"></i>' : '') + html + '</div>';
    document.body.appendChild(el);
    layer = { el: el, kind: kind || '', onClose: onClose, acts: {} };
    el.addEventListener('click', function (event) {
      var target = event.target.closest('[data-go]'), action = target && target.getAttribute('data-go');
      event.stopPropagation();
      if (event.target === el || action === 'close') closeLayer();
      else if (action && layer && layer.el === el && layer.acts[action]) layer.acts[action](target);
    });
    var head = el.querySelector('h1');
    if (head) el.firstChild.setAttribute('aria-label', head.textContent);
    el.firstChild.focus({ preventScroll: true });
    host.syncBack();
  }
  function dialog(title, text, buttons) { openLayer('dialog', '<h1>' + title + '</h1><p class="go-text">' + text + '</p><div class="go-pair">' + buttons + '</div>', 'dialog'); }
  function onLayer(action, act) { if (layer) layer.acts[action] = act; }
  // quiet: it closes to go on, not because it was put away.
  function closeLayer(quiet) {
    var was = layer;
    if (!was) return;
    layer = null;
    was.el.remove();
    if (!quiet && was.onClose) was.onClose();
    host.syncBack();
  }
  function toast(text) {
    if (!toastEl) {
      toastEl = document.createElement('div');
      toastEl.className = 'go-toast';
      toastEl.setAttribute('role', 'status');
      document.body.appendChild(toastEl);
    }
    toastEl.textContent = text;
    toastEl.style.bottom = (layer && layer.el.classList.contains('is-sheet') ? layer.el.firstChild.offsetHeight + 10 : host.toastBottom()) + 'px';
    toastEl.classList.add('is-shown');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(hideToast, 3500);
  }

  function hideToast() { if (toastEl) toastEl.classList.remove('is-shown'); }

  // ── The menu of the bar: the stop, the alarm, the end ────────────────────────────────────────────
  function openMenu() {
    if (!state.on) return;
    var trip = state.trip, set = state.settings || {};
    function row(name, title, text, right, open) {
      return '<div class="go-set' + (open ? ' is-open' : '') + '">' + icon(name, 21, 1.9) + '<div class="go-set-text"><b>' + title + '</b>' + (text ? '<span>' + text + '</span>' : '') + '</div>' + right + '</div>';
    }
    function toggle(name, label) { return '<input type="checkbox" class="go-switch" data-set="' + name + '" aria-label="' + label + '"' + (set[name] ? ' checked' : '') + '>'; }
    openLayer('sheet', '<div class="go-row"><div class="go-words"></div><button type="button" class="go-more" data-go="close" aria-label="안내 메뉴 닫기">' + icon('x', 26, 2.1) + '</button></div>' +
      (state.reserved ? '' : '<div class="go-track" aria-hidden="true"></div>') + '<div class="go-sets">' +
      row('flag', '내릴 정류장', esc(trip.stops[trip.to].n), button('바꾸기', 'small', 'to')) +
      row('vibrate', '진동', '', toggle('vibrate', '진동')) +
      row('sound', '알람 소리', state.silent === false ? '무음 모드에서는 소리가 안 날 수 있어요' : '무음 모드에서도 울려요', toggle('sound', '알람 소리'), true) +
      '<label class="go-volume' + (set.sound ? '' : ' is-off') + '"><span>작게</span><input type="range" min="1" max="10" step="1" data-set="volume" value="' + (Number(set.volume) || 7) + '" aria-label="알람 소리 크기"' + (set.sound ? '' : ' disabled') + '><span>크게</span></label>' +
      (!state.reserved && PROBLEMS[state.problem] ? problemHtml() : '') +
      button(state.reserved ? '예약 취소' : '안내 종료', 'end', 'stop') + '</div>', 'menu');
    layer.el.firstChild.setAttribute('aria-label', '하차 안내 메뉴');
    renderMenu();
    onLayer('to', pickStop);
    onLayer('stop', function () { closeLayer(true); confirmStop(); });
    onLayer('problem', openProblem);
    layer.el.addEventListener('change', function (event) {
      var name = event.target.getAttribute('data-set'), set = state.settings = state.settings || {};
      if (!name) return;
      set[name] = name === 'volume' ? Number(event.target.value) : event.target.checked;
      // One of the two always stays: an alarm without either would pass unnoticed.
      if (!set.sound && !set.vibrate) {
        set[name === 'sound' ? 'vibrate' : 'sound'] = true;
        toast('소리와 진동 중 하나는 켜 두어야 해요.');
      }
      call('set', { sound: !!set.sound, volume: Number(set.volume) || 7, vibrate: !!set.vibrate });
      if (name === 'volume') return;
      ['sound', 'vibrate'].forEach(function (key) { layer.el.querySelector('[data-set="' + key + '"]').checked = !!set[key]; });
      var volume = layer.el.querySelector('.go-volume');
      volume.classList.toggle('is-off', !set.sound);
      volume.querySelector('input').disabled = !set.sound;
    });
  }
  // Its first lines go on with the ride; the switches under them stay as they are.
  function renderMenu() {
    if (!layer || layer.kind !== 'menu' || !state.on) return;
    var trip = state.trip, track = layer.el.querySelector('.go-track');
    put(layer.el.querySelector('.go-words'), wordsHtml(words(trip, timesOf(trip))));
    if (track) put(track, trackHtml(trip));
  }
  function problemHtml() { return '<button type="button" class="go-problem" data-go="problem">' + PROBLEMS[state.problem][1] + '<span>설정 열기</span></button>'; }
  function openProblem() { call('settings', { what: state.problem }); }
  function pickStop() {
    var trip = state.trip, times = timesOf(trip);
    openLayer('sheet', '<div class="go-title"><h1>내릴 정류장</h1><button type="button" class="go-x" data-go="close" aria-label="닫기">' + icon('x') + '</button></div><div class="go-picks">' +
      trip.stops.map(function (stop, i) {
        if (!i || i <= state.passed) return '';
        return '<button type="button" class="go-pick' + (i === trip.to ? ' is-on' : '') + '" data-go="pick" data-stop="' + i + '" aria-pressed="' + (i === trip.to) + '"><span>' + esc(stop.n) + '</span><em>' + (times[i] ? hhmm(times[i]) : '') + '</em></button>';
      }).join('') + '</div>', 'stops');
    onLayer('pick', function (el) {
      var to = Number(el.getAttribute('data-stop'));
      closeLayer();
      if (!state.on || to === state.trip.to) return;
      call('set', { to: to });
      toast(subject(state.trip.stops[to].n) + ' 가까워지면 알람이 울려요.');
    });
    var on = layer.el.querySelector('.is-on');
    if (on) on.scrollIntoView({ block: 'center' });
  }

  // ── What is said about the ride ──────────────────────────────────────────────────────────────────
  // When the bus is at each stop: the times shown before the ride, moved by how late it is now.
  function timesOf(trip) {
    var k = trip.to, end = trip.stops[k].s, late = 0;
    if (state.on && !state.reserved && end != null && state.eta != null) late = Number(state.now || now()) + Number(state.eta) - (trip.dep + end);
    return trip.stops.map(function (stop, i) {
      if (stop.s == null) return null;
      if (i === state.passed && state.passedAt) return state.passedAt;
      if (i <= (state.passed == null ? -1 : state.passed)) return trip.dep + stop.s;
      // What is still ahead is not in the past, however early the bus is.
      return Math.max(state.on && !state.reserved ? Number(state.now || 0) : 0, trip.dep + stop.s + late);
    });
  }
  function riding() { return state.phase !== 'wait' && state.phase !== 'ask'; }
  function etaNow() { return state.eta == null ? null : Math.max(0, Number(state.eta) - Math.max(0, now() - Number(state.now || now()))); }
  // The last stop behind the bus, -1 before the ride.
  function passedStop(trip) {
    if (done) return done.why === 'arrived' || done.why === 'passed' ? trip.to : -1;
    if (state.reserved || !riding()) return -1;
    // Near the stop by its place: a stop missed on the way must not leave the bus further back in the list. An app that
    // follows the line knows better: two minutes before the stop there can be another one still to come.
    var near = state.phase === 'now' || (state.phase === 'soon' && state.progress == null);
    return Math.max(0, Number(state.passed) || 0, near && state.why === 'gps' ? trip.to - 1 : 0);
  }
  // Two lines: what comes next, and when and where. brief: the second one on a card.
  function words(trip, times) {
    var name = trip.stops[trip.to].n, eta = etaNow(), near = state.phase === 'next' || state.phase === 'soon' || state.phase === 'now', out = { icon: '', big: '', sub: '', brief: '', full: false };
    if (state.reserved) {
      out.big = '안내를 예약했어요';
      out.sub = day(trip.dep) + ' ' + spoken(trip.dep - REMIND_SEC) + '에 알림을 보내 드려요';
    } else if (state.lost) {
      out.icon = 'pinoff';
      out.big = state.timeAlarm ? spoken(state.timeAlarm) + '에 알람이 울려요' : '내릴 곳을 확인해 주세요';
      out.sub = state.timeAlarm ? '위치를 못 찾아 시간표로 안내 중이에요' : '위치를 찾으면 이어서 알려 드려요';
      out.brief = '위치 찾는 중';
    } else if (near) {
      out.full = true;
      out.big = state.phase === 'next' ? '다음 정류장에서 내려요' : state.phase === 'soon' ? '곧 내려요' : '이번 정류장에서 내려요';
      out.brief = state.phase === 'next' ? (eta != null ? '약 ' + span(minutes(eta)) : '') : state.away != null ? meters(state.away) + ' 앞' : '';
      out.sub = name + (out.brief ? ' · ' + out.brief : '');
    } else if (state.phase === 'ride') {
      out.big = state.left + '개 정류장 남음';
      out.brief = eta != null ? '하차까지 ' + span(minutes(eta)) : name;
      out.sub = out.brief + (eta != null && times[trip.to] ? ' · ' + spoken(times[trip.to]) + '쯤' : '');
    } else {
      var wait = Math.ceil((trip.dep - now()) / 60);
      out.big = wait > 0 ? span(wait) + ' 뒤 출발' : trip.depText + ' 셔틀을 기다리고 있어요';
      out.brief = wait > 0 ? trip.depText : '';
      if (wait > 0) out.big += ' · ' + trip.depText;
      out.sub = trip.stops[0].n + '에서 타세요';
    }
    if (!out.icon && riding() && !state.reserved && state.fixAt && now() - state.fixAt <= 60) out.icon = 'locate';
    return out;
  }
  function wordsHtml(said) {
    return '<b>' + esc(said.big) + '</b><span' + (said.icon === 'pinoff' ? ' class="is-lost"' : '') + '>' + (said.icon === 'locate' ? '<i role="img" aria-label="실제 위치로 확인 중">' + icon('locate', 13, 2.4) + '</i>' : said.icon ? icon(said.icon, 14, 2.4) : '') + '<em>' + esc(said.sub) + '</em></span>';
  }
  // How far of the way the bus has come, 0 to 1; share: where on it each stop is.
  function share(trip, i) { var end = trip.stops[trip.to].s; return end ? Math.min(1, trip.stops[i].s / end) : i / trip.to; }
  // It never goes back: the app says it (in thousandths). For one that does not, where it is between two stops by its place.
  var went = { of: '', at: 0 };
  function progress(trip) {
    if (!riding()) return 0;
    if (state.progress != null) return Math.max(0, Math.min(0.93, Number(state.progress) / 1000));
    var i = Math.min(trip.to - 1, Math.max(0, Number(state.passed) || 0)), at = share(trip, i), here = place(), of = trip.id + '|' + trip.to;
    if (here) {
      var behind = apart(here, trip.stops[i]), left = apart(here, trip.stops[i + 1]);
      at += Math.min(0.9, behind / (behind + left || 1)) * Math.max(0, share(trip, i + 1) - at);
    }
    if (went.of !== of) went = { of: of, at: 0 };
    went.at = Math.max(went.at, Math.min(0.93, at));
    return went.at;
  }
  function apart(a, b) { return Math.hypot((a.lng - b.lng) * Math.cos(a.lat * Math.PI / 180), a.lat - b.lat); }
  function trackHtml(trip) {
    var at = progress(trip), left = (at * 100).toFixed(1) + '%';
    return '<i style="width:calc(' + left + ' + 28px)"></i>' + trip.stops.slice(1, trip.to).map(function (stop, i) {
      var x = share(trip, i + 1);
      return x > at + 0.03 ? '<u style="left:' + (x * 100).toFixed(1) + '%"></u>' : '';
    }).join('') + '<b>' + icon('bell', 12, 2.6) + '</b><span style="left:' + left + '">' + BUS + '</span>';
  }
  function doneWords(end) {
    var name = String(end.stop || '');
    return {
      big: end.why === 'arrived' ? name + '에 도착했어요' : end.why === 'passed' ? '내릴 정류장을 지났어요' : '안내를 끝냈어요',
      sub: end.why === 'not-boarded' ? '셔틀에 타지 않은 것 같아 위치 확인을 멈췄어요.' : end.why === 'passed' ? name + '에서 멀어지고 있어 안내를 끝냈어요.' : '안내와 위치 확인을 끝냈어요.'
    };
  }
  function doneMark(end, size) { return '<span class="go-done-mark' + (end.why === 'arrived' ? '' : ' is-other') + '">' + icon(end.why === 'arrived' ? 'check' : 'flag', size, 2.7) + '</span>'; }
  function doneHtml(end) {
    var trip = end.trip || {}, v = trip.view || {}, walk = v.walk, place = v.place, said = doneWords(end);
    return '<div class="go-done">' + doneMark(end, 26) + '<div><h1>' + esc(said.big) + '</h1><p>' + esc(said.sub) + '</p></div></div>' +
      (end.why === 'arrived' && walk && place && walk.to === trip.to ? '<div class="go-done-walk"><img src="/images/walk_icon.png" width="26" height="26" alt=""><div><b>' + (walk.min ? '걸어서 ' + walk.min + '분 · ' : '걸어서 ') + host.distance(walk.m) + '</b><span>' + esc(place.name) +
        (walk.min ? ' · ' + spoken(Number(end.at) + walk.min * 60) + ' 도착' : '') + '</span></div></div>' : '') + '<div class="go-stack">' + button('확인', 'fill', 'close') + '</div>';
  }
  function put(el, html) {
    if (el.__html === html) return false;
    el.__html = html;
    el.innerHTML = html;
    return true;
  }

  // ── In the page ──────────────────────────────────────────────────────────────────────────────────
  var LEVELS = { ride: 7, next: 5 };      // how close the map is over the phone
  // What is on, or how the last one ended until that was seen: { id, route, base, board, reserved, done }, or null.
  function current() {
    var trip = state.on ? state.trip : done && done.trip, v = trip && trip.view;
    if (!v) return null;
    return { id: String(trip.id), route: String(v.route_id), base: v.base, board: trip.stops[0].n, reserved: state.on && !!state.reserved, done: !state.on,
      date: day(trip.dep), depText: trip.depText, remind: day(trip.dep) + ' ' + spoken(trip.dep - REMIND_SEC) };
  }
  // The guided route on the page: { card, option, trip: its trip is on the map }, or null.
  function where() { return state.on || done ? host.shown() : null; }
  function place() { return state.fixAt && state.lat ? { lat: Number(state.lat), lng: Number(state.lng) } : null; }
  function render() {
    // The buttons and marks the page has of its own, before what goes into them.
    var brief = state.on ? state.trip.id + (state.reserved ? '|r' : '') : done ? done.id + '|d' : '';
    if (brief !== briefWas) {
      briefWas = brief;
      passedWas = null;
      phaseWas = '';
      host.changed();
    }
    if (!state.on && kept()) store(KEEP_KEY, null);
    renderAlarm();
    renderMenu();
    renderPage(where());
    // Minutes go by without a word from the app.
    var wanted = state.on || !!done;
    if (wanted && !clock) clock = setInterval(function () { if (document.visibilityState === 'visible') { compareBus(); renderMenu(); renderPage(where()); } }, 5000);
    if (!wanted && clock) { clearInterval(clock); clock = 0; }
  }
  function renderPage(spot) {
    var onTrip = !!spot && spot.trip;
    if (!onTrip) host.me(null, false);
    // Its trip was left before "확인".
    if (done && !onTrip && !layer) { doneClosed(); return; }
    watchCard(spot && !onTrip ? spot.card : null);
    renderFloat(spot);
    renderChip(onTrip && state.on && !state.reserved);
    renderBar(onTrip && (state.on ? !state.reserved : !!done));
    renderStrip(spot && !onTrip && state.on && !state.reserved ? spot.card : null);
    if (!spot || state.reserved) { moveBus(null); return; }
    keep(false);
    var trip = state.on ? state.trip : done.trip;
    if (!trip || !Array.isArray(trip.stops)) return;
    moveBus(spot.card, trip);
    if (onTrip) renderTrip(spot, trip);
  }
  // On the card's bar the bus stands as far along the ride as it is.
  function moveBus(card, trip) {
    var bus = card && card.querySelector('.route-step-bar .route-step-part.is-bus .route-step-icon.bus'), at = card && state.on ? progress(trip) : 0;
    if (busEl && busEl !== bus) busEl.style.left = '';
    busEl = bus || null;
    if (bus) bus.style.left = at ? 'calc(' + (at * 100).toFixed(1) + '% - ' + (at * 20).toFixed(1) + 'px)' : '';
  }
  function renderChip(wanted) {
    if (!wanted) { if (chipEl) chipEl.remove(); chipEl = null; return; }
    if (chipEl) return;
    chipEl = document.createElement('div');
    chipEl.className = 'go-chip';
    chipEl.innerHTML = icon('bell', 17, 2.2) + '안내 중';
    document.body.appendChild(chipEl);
  }
  // Under the trip, in place of its total: the way so far, two lines, the menu. The button is never drawn anew: what
  // the app says must not take the finger's tap.
  function renderBar(wanted) {
    var foot = host.footer, kind = !wanted ? '' : done ? 'done' : 'ride';
    if (barEl && (!kind || barEl.__kind !== kind)) { barEl.remove(); barEl = null; }
    foot.classList.toggle('is-guiding', !!kind);
    if (!kind) { foot.classList.remove('is-full'); return; }
    if (!barEl) {
      barEl = document.createElement('div');
      barEl.className = 'go-bar is-' + kind;
      barEl.__kind = kind;
      barEl.innerHTML = kind === 'done'
        ? '<div class="go-row">' + doneMark(done, 20) + '<div class="go-words"></div><button type="button" class="go-ok" data-go="ok">확인</button></div>'
        : '<div class="go-track" aria-hidden="true"></div><div class="go-row"><div class="go-words" role="status"></div><button type="button" class="go-more" data-go="menu" aria-label="안내 메뉴 열기">' + icon('menu', 26, 2.1) + '</button></div><button type="button" class="go-boarded" data-go="boarded" hidden>이미 탔어요</button>';
      barEl.addEventListener('click', function (event) {
        var target = event.target.closest('[data-go]'), what = target && target.getAttribute('data-go');
        event.stopPropagation();
        if (what === 'menu') openMenu();
        else if (what === 'boarded') boarded('tap');
        else if (what === 'problem') openProblem();
        else if (what === 'ok') doneClosed();
      });
    }
    if (barEl.parentNode !== foot) foot.appendChild(barEl);
    var tall = foot.offsetHeight, lines = barEl.querySelector('.go-words'), problem = barEl.querySelector('.go-problem');
    if (kind === 'done') {
      barEl.classList.toggle('is-other', done.why !== 'arrived');
      var said = doneWords(done);
      put(lines, wordsHtml({ big: said.big, sub: said.sub.replace(/\.$/, '') }));
      foot.classList.remove('is-full');
    } else {
      var trip = state.trip;
      said = words(trip, timesOf(trip));
      foot.classList.toggle('is-full', said.full);
      put(barEl.firstChild, trackHtml(trip));
      put(lines, wordsHtml(said));
      // For one who sits in it while the bar still waits: from the time it may have come.
      barEl.querySelector('.go-boarded').hidden = riding() || now() < trip.dep - BOARD_SEC;
      if (!!problem !== !!PROBLEMS[state.problem] || (problem && problem.__what !== state.problem)) {
        if (problem) problem.remove();
        if (PROBLEMS[state.problem]) { barEl.insertAdjacentHTML('beforeend', problemHtml()); barEl.lastChild.__what = state.problem; }
      }
    }
    if (foot.offsetHeight !== tall || !barEl.__placed) { barEl.__placed = true; host.sized(); }
  }
  // On the card in the list, under its times: the same words in one line, and the way to the trip.
  function renderStrip(card) {
    if (stripEl && (!card || !card.contains(stripEl))) { stripEl.remove(); stripEl = null; }
    if (!card) return;
    if (!stripEl) {
      stripEl = document.createElement('button');
      stripEl.type = 'button';
      stripEl.className = 'go-strip';
      stripEl.addEventListener('click', function (event) { event.preventDefault(); event.stopPropagation(); openTrip(); });
      var head = card.querySelector('.route-time-summary-head');
      if (head) head.insertAdjacentElement('afterend', stripEl); else card.appendChild(stripEl);
    }
    var said = words(state.trip, timesOf(state.trip)), big = said.big.replace(/ · \d{2}:\d{2}$/, '');
    put(stripEl, icon(said.icon || 'bell', 17, 2.2) + '<span><b>' + esc(big) + '</b>' + (said.brief ? ' · ' + esc(said.brief) : '') + '</span>' + icon('right', 16, 2.2));
    stripEl.setAttribute('aria-label', big + (said.brief ? ', ' + said.brief : '') + ', 안내 보기');
  }
  // Whether the card is in sight, so that the mark over the other screens is not there twice.
  function watchCard(card) {
    if (cardWatched === card) return;
    if (cardWatched && cardWatcher) cardWatcher.unobserve(cardWatched);
    cardWatched = card;
    cardSeen = !!card;
    if (!card || typeof window.IntersectionObserver !== 'function') return;
    if (!cardWatcher) cardWatcher = new window.IntersectionObserver(function (entries) {
      var last = entries.filter(function (entry) { return entry.target === cardWatched; }).pop(), seen = !!last && last.isIntersecting && last.intersectionRect.height > 90;
      if (!last || seen === cardSeen) return;
      cardSeen = seen;
      renderFloat(where());
    }, { threshold: [0, 0.1, 0.2, 0.3, 0.5] });
    cardWatcher.observe(card);
  }

  // ── The stops and the map of the trip ────────────────────────────────────────────────────────────
  function renderTrip(spot, trip) {
    if (!spot.card.querySelector('.route-step-trip')) return;
    var passed = passedStop(trip), began = passed >= 0 && host.openStops(spot.card), me = state.on ? place() : null;
    if (began) { passedWas = null; phaseWas = ''; touchedAt = 0; settling = Date.now() + 6000; }
    var line = drawStops(spot, trip, passed);
    if (!host.list.__goTouch) {
      host.list.__goTouch = true;
      ['touchmove', 'wheel'].forEach(function (type) { host.list.addEventListener(type, function () { touchedAt = Date.now(); }, { passive: true }); });
    }
    if (line && (passed !== passedWas || Date.now() < settling) && Date.now() - touchedAt > 8000) {
      passedWas = passed;
      host.scrollTo(line, 56);   // the stop just passed over it
    }
    if (!me) return;
    host.me(me, !!state.lost);
    // The map goes to the phone as the ride begins, and closer with each step; then it follows, unless moved by hand.
    var phase = riding() ? state.phase : '';
    if (phase !== phaseWas) { phaseWas = phase; if (phase) { host.follow(me, LEVELS[phase] || 3, true, began ? 350 : 0); return; } }
    host.follow(me, 0, false, 0);
  }
  // The page's own rows of the trip: those behind the bus in grey, where it is now between them, the bell at the stop to
  // get off at, and their times as the ride goes. Answers the row to keep in sight.
  function drawStops(spot, trip, passed) {
    var block = spot.card.querySelector('.route-step-trip'), k = trip.to, times = timesOf(trip), ids = trip.view && trip.view.ids || [];
    if (!block) return null;
    var from = block.querySelector('.is-ride-from'), to = block.querySelector('.is-ride-to'), list = block.querySelector('.route-trip-stops:not([data-ride])'), table = list && list.firstChild;
    var here = passed >= 0 && passed < k, near = state.on && riding() && state.phase !== 'ride' && !state.lost, live = state.on && passed >= 0;
    var key = [trip.id, k, passed, near, !!state.lost, !!done, live ? times.map(function (at) { return at ? hhmm(at) : ''; }).join() : ''].join('|');
    if (block.__go === key && (!table || table.__go === key)) return block.__goLine || null;
    block.__go = key;
    if (table) table.__go = key;
    block.classList.add('go-on');
    block.querySelectorAll('.go-here, .go-further, .go-mark, .go-say').forEach(function (el) { el.remove(); });
    ['go-off', 'go-last', 'go-through'].forEach(function (name) { block.querySelectorAll('.' + name).forEach(function (el) { el.classList.remove(name); }); });
    // Each row with the stop of the trip it is: the page may show this route to another stop than the one to get off at.
    var rows = [], last = 0;
    function find(id) { for (var i = last + 1; i < ids.length; i += 1) if (ids[i] === id) return i; return -1; }
    if (from) rows.push({ el: from, i: 0, point: true });
    if (list) list.querySelectorAll('.route-stop-item').forEach(function (el) {
      var eta = el.querySelector('.route-stop-eta'), i = eta ? find(eta.getAttribute('data-stop-uuid') || eta.getAttribute('data-stop-name')) : -1;
      if (i > 0) { last = i; rows.push({ el: el, i: i }); }
    });
    var end = find(host.alight(spot.option));
    if (end < 0) end = last ? last + 1 : k;
    if (to) rows.push({ el: to, i: end, point: true });
    // Another stop than the page's own trip goes to. Not the walk from there; the stops go on to it, or end with it.
    var own = to && k !== end ? to.closest('.route-trip-spot') || to : null;
    for (var next = own && own.nextElementSibling; next; next = next.nextElementSibling) next.classList.add('go-off');
    if (own && k < end) {
      own.classList.add('go-off');
      rows.forEach(function (row) { if (row.i > k) row.el.classList.add('go-off'); else if (row.i === k) row.el.classList.add('go-last'); });
    } else if (own) {
      var more = document.createElement('div');
      to.classList.add('go-through');
      more.className = 'go-further';
      more.innerHTML = trip.stops.slice(end + 1, k + 1).map(function (stop, i) {
        return '<div class="route-stop-item"><div class="route-stop-line"><span class="route-stop-label">' + esc(stop.n) + '</span><span class="route-stop-eta">' + (times[end + 1 + i] ? hhmm(times[end + 1 + i]) : '') + '</span></div></div>';
      }).join('');
      own.insertAdjacentElement('afterend', more);
      Array.prototype.forEach.call(more.children, function (el, i) { rows.push({ el: el, i: end + 1 + i }); });
    }
    var line = null, bell = null;
    rows.forEach(function (row) {
      var mine = row.i === k, time = row.el.querySelector('.route-trip-point-time, .route-stop-eta');
      row.el.classList.toggle('go-past', row.i <= passed);
      row.el.classList.toggle('go-bell', mine && !done);
      if (time && live && row.i >= passed && times[row.i]) time.textContent = hhmm(times[row.i]);
      if (mine) {
        bell = row.el;
        if (!done) {
          (row.point ? row.el.querySelector('.route-trip-rail') : row.el).insertAdjacentHTML('beforeend', '<i class="go-mark" role="img" aria-label="내릴 정류장">' + icon('bell', 14, 2.4) + '</i>');
          if (near) row.el.querySelector('.route-trip-point-main, .route-stop-label').insertAdjacentHTML('beforeend', '<p class="go-say">' + (state.phase === 'next' ? '여기서 내려요 · 가까워지면 알람' : '여기서 내려요') + '</p>');
        }
      }
      if (here && row.i === passed) line = row;
    });
    if (line) {
      var mark = document.createElement('div');
      mark.className = 'go-here';
      mark.innerHTML = '<i>' + BUS + '</i><span>' + (state.lost ? '이쯤 지나고 있을 거예요' : '지금 여기를 지나고 있어요') + '</span>';
      var first = line.point && line.i === 0 && list && list.querySelector('.route-stop-item');
      if (first) first.insertAdjacentElement('beforebegin', mark);
      else if (line.point && line.i === 0 && to) (to.closest('.route-trip-spot') || to).insertAdjacentElement('beforebegin', mark);
      else if (line.point) (block.querySelector('.go-further') || to.closest('.route-trip-spot') || to).insertAdjacentElement(block.querySelector('.go-further') ? 'afterbegin' : 'afterend', mark);
      else line.el.insertAdjacentElement('afterend', mark);
      line = mark;
    }
    // The line of the ride itself, down to its stops, and past them once it is over.
    block.querySelectorAll('.route-trip-leg.is-bus').forEach(function (leg) {
      leg.classList.toggle('go-past', passed >= (leg.classList.contains('is-rest') || !list ? end : 0));
      leg.classList.toggle('go-ridden', passed >= 0);
    });
    var walk = trip.view && trip.view.walk, arrive = block.querySelector('.route-trip-point.is-arrive .route-trip-point-time');
    if (live && walk && walk.to === k && walk.min && times[k] && arrive && to && !to.contains(arrive)) arrive.textContent = hhmm(times[k] + walk.min * 60);
    return block.__goLine = line || (passed >= k ? bell : null);
  }

  // ── The way back to the trip ─────────────────────────────────────────────────────────────────────
  // The route as the page had it, kept while the guidance is on: an app that was closed opens on the same trip.
  function kept() { try { return JSON.parse(store(KEEP_KEY) || 'null'); } catch (e) { return null; } }
  var keptId = '';
  function keep(anew) {
    if (!state.on || (!anew && keptId === state.trip.id)) return;
    var was = kept(), spot = where();
    if (!anew && was && was.id === state.trip.id) { keptId = was.id; return; }
    var route = spot && host.keep(spot.option, spot.card);
    if (!route) return;
    keptId = state.trip.id;
    store(KEEP_KEY, JSON.stringify({ id: keptId, route: route }));
  }
  // The trip on the page, wherever the page is now. Where that cannot be, the menu says how the ride goes.
  function openTrip() {
    if (!state.on) return Promise.resolve();
    var trip = state.trip, was = kept(), line = String(trip.id).split('|')[0];
    if (layer) closeLayer(true);
    return host.openTrip(trip, was && String(was.id).split('|')[0] === line ? was.route : null).then(null, function () { return false; }).then(function (opened) {
      if (!state.on || state.trip.id !== trip.id) return;
      if (opened) { host.event('getoff_screen'); render(); }
      else if (!layer && !alarmEl) openMenu();
    });
  }

  // ── The alarm over everything, and the small mark on other screens ───────────────────────────────
  function renderAlarm() {
    if (!state.on || !state.ringing) {
      if (alarmEl) { alarmEl.remove(); alarmEl = null; host.syncBack(); }
      return;
    }
    var fresh = !alarmEl, trip = state.trip, k = trip.to, name = trip.stops[k].n, eta = etaNow(), byTime = state.why === 'time';
    if (fresh) {
      alarmEl = document.createElement('div');
      alarmEl.className = 'go-alarm';
      alarmEl.setAttribute('role', 'alertdialog');
      alarmEl.setAttribute('aria-label', '하차 알람');
      alarmEl.addEventListener('click', function (event) {
        event.stopPropagation();
        if (!event.target.closest('[data-go]')) return;
        state.ringing = false;
        call('ack');
        if (!state.reserved) openTrip();
        render();
      });
      document.body.appendChild(alarmEl);
    }
    var set = state.settings || {sound: true, vibrate: true};
    var text = byTime ? '위치를 확인하지 못해<br>시간표로 계산해 미리 알려 드려요'
      : [eta != null ? '약 ' + span(minutes(eta)) + ' 남음' : '', state.away != null ? meters(state.away) + ' 앞' : ''].filter(Boolean).join(' · ');
    put(alarmEl, '<span class="go-alarm-bell">' + icon('bell', 40, 2.2) + '</span><div class="go-alarm-small">곧 내려요</div><h1 class="' + (name.length > 14 ? 'is-longer' : name.length > 6 ? 'is-long' : '') + '">' + esc(name) + '</h1><div class="go-alarm-text">' + text + '</div>' +
      (byTime || state.passed < k - 1 ? '' : '<div class="go-alarm-way"><div><i></i>' + esc(trip.stops[k - 1].n) + ' 지남</div><u></u><div class="is-next"><i></i>' + esc(name) + '</div></div>') +
      '<span class="go-alarm-space"></span><button type="button" class="go-alarm-off" data-go="ack">알람 끄기</button><p>끌 때까지 ' + (!set.sound ? '진동이' : set.vibrate ? '소리와 진동이' : '소리가') + ' 이어져요</p>');
    if (fresh) { if (layer) closeLayer(true); host.syncBack(); }
  }
  // Not where the guidance is on the screen already: under its trip, or on its card in the list.
  function renderFloat(spot) {
    var wanted = state.on && !state.ringing && !(spot && (spot.trip || cardSeen));
    if (!wanted) { if (floatEl) { floatEl.remove(); floatEl = null; } return; }
    var trip = state.trip, eta = etaNow(), name = esc(trip.stops[trip.to].n), top = '', low = name;
    if (state.reserved) { top = '하차 안내 예약됨'; low = day(trip.dep) + ' ' + trip.depText + ' 출발'; }
    else if (!riding()) { top = trip.depText + ' 셔틀 기다리는 중'; }
    else {
      top = state.lost ? '위치 확인 중' : state.phase === 'next' ? '다음 정류장에서 내려요' : state.phase === 'soon' ? '곧 내려요' : state.phase === 'now' ? '이번 정류장에서 내려요' : state.left + '개 정류장 남음';
      if (eta != null) low += ' · ' + span(minutes(eta));
    }
    if (!floatEl) {
      floatEl = document.createElement('button');
      floatEl.type = 'button';
      floatEl.className = 'go-float';
      floatEl.addEventListener('click', openTrip);
      document.body.appendChild(floatEl);
    }
    put(floatEl, '<i>' + (state.reserved ? icon('bell', 20) : BUS) + '</i><span><b>' + top + '</b><em>' + low + '</em></span>');
  }

  // ── Back ─────────────────────────────────────────────────────────────────────────────────────────
  function closeTop() {
    if (alarmEl) return true;      // it is turned off by its button only
    if (layer) { closeLayer(); return true; }
    return false;
  }
  var previous = window.ShuttleGoAppBackHandler, legacy = window.shuttleGoBack;
  function handleBack() {
    if (closeTop()) return true;
    if (previous && typeof previous.handleBack === 'function') return previous.handleBack.apply(previous, arguments) === true;
    return typeof legacy === 'function' && legacy.apply(window, arguments) === true;
  }
  window.ShuttleGoAppBackHandler = Object.assign({}, previous || {}, { handleBack: handleBack });
  window.shuttleGoBack = handleBack;

  // ── Looks ────────────────────────────────────────────────────────────────────────────────────────
  var style = document.createElement('style');
  style.textContent = [
    // Under the trip.
    '.route-trip-footer.is-guiding:not([hidden]){display:block;padding:0 0 var(--sheet-bottom,0px);border-top:0;box-shadow:0 -3px 12px rgba(15,23,42,.1)}.route-trip-footer.is-guiding.is-full{background:#1428a0}.route-trip-footer.is-guiding>:not(.go-bar){display:none}',
    '.go-bar,.go-strip,.go-chip{font-family:inherit;letter-spacing:-0.03em;word-break:keep-all;color:#111827;line-height:1.35;box-sizing:border-box;-webkit-tap-highlight-color:transparent}.go-bar *,.go-strip *{box-sizing:border-box}.go-bar svg,.go-strip svg,.go-chip svg{display:block;flex:0 0 auto}.go-bar button,.go-row button{font:inherit;letter-spacing:inherit;color:inherit;cursor:pointer;-webkit-tap-highlight-color:transparent}',
    '.go-track{position:relative;height:4px;margin:0 28px}.go-track::before{content:"";position:absolute;left:-28px;right:-28px;top:0;height:4px;background:#d9dee6}.go-track>i{position:absolute;left:-28px;top:0;height:4px;background:#1428a0}.go-track>u{position:absolute;top:0;width:4px;height:4px;margin-left:-2px;border-radius:50%;background:#8b95a3}',
    '.go-track>b{position:absolute;right:-11px;top:-9px;display:flex;align-items:center;justify-content:center;width:22px;height:22px;border:2px solid #fff;border-radius:50%;background:#dc2626;color:#fff}.go-track>span{position:absolute;top:-11px;display:flex;align-items:center;justify-content:center;width:26px;height:26px;margin-left:-13px;border:2.5px solid #1428a0;border-radius:50%;background:#fff;color:#1428a0;transition:left .6s ease}.go-track>span svg{width:14px;height:14px}',
    '.is-full .go-track::before{background:rgba(255,255,255,.35)}.is-full .go-track>i,.is-full .go-track>u{background:#fff}.is-full .go-track>b{border-color:#1428a0}.is-full .go-track>span{border-color:#fff;box-shadow:0 0 0 1.5px #1428a0}',
    '.go-row{display:flex;align-items:center;gap:10px;padding:17px 18px 14px}.go-words{flex:1;min-width:0}.go-words b{display:block;overflow:hidden;color:#1428a0;font-size:17px;font-weight:800;line-height:22px;text-overflow:ellipsis;white-space:nowrap}.go-words span{display:flex;align-items:center;gap:4px;margin-top:1px;color:#4b5563;font-size:13px;font-weight:500;line-height:18px}.go-words i{flex:0 0 auto;color:#1428a0}.go-words em{min-width:0;overflow:hidden;font-style:normal;text-overflow:ellipsis;white-space:nowrap}.go-words .is-lost{color:#9a3412}',
    '.go-more{display:flex;align-items:center;justify-content:center;flex:0 0 auto;width:44px;height:44px;margin:-2px -10px -2px 0;padding:0;border:0;background:none}.is-full .go-bar .go-words :is(b,span,i),.is-full .go-bar .go-more{color:#fff}',
    '.go-bar .go-boarded{display:block;width:calc(100% - 36px);height:44px;margin:0 18px 14px;padding:0;border:0;border-radius:12px;background:#eef1fb;color:#1428a0;font-size:15px;font-weight:700}.go-bar .go-boarded[hidden]{display:none}',
    '.go-problem{display:flex;align-items:center;justify-content:space-between;gap:10px;width:calc(100% - 36px);min-height:44px;margin:0 18px 14px;padding:8px 14px;border:0;border-radius:12px;background:#fff1dc;text-align:left}:is(.go-bar,.go-layer) .go-problem{color:#8a4600;font-size:14px;font-weight:600}.go-problem span{flex:0 0 auto;text-decoration:underline}.go-sets .go-problem{width:100%;margin:10px 0 0}',
    '.go-bar.is-done{border-top:4px solid #15803d}.go-bar.is-done.is-other{border-top-color:#6b7280}.is-done .go-row{gap:11px;padding:15px 18px}.is-done .go-words b{color:#111827}.is-done .go-words em{white-space:normal}.go-bar .go-done-mark{width:34px;height:34px}.go-bar .go-ok{flex:0 0 auto;height:44px;margin:-5px 0;padding:0;border:0;background:none;color:#fff;font-size:13.5px;font-weight:700}.go-ok::before{content:none}.go-bar .go-ok{border:5px solid transparent;border-radius:22px;background:#1428a0 padding-box;padding:0 18px}',
    '.go-chip{position:fixed;left:50%;top:calc(15px + var(--edge-top,0px));z-index:18;display:none;align-items:center;gap:6px;height:38px;padding:0 16px 0 13px;border-radius:19px;background:#1428a0;color:#fff;font-size:14px;font-weight:700;white-space:nowrap;box-shadow:0 2px 10px rgba(15,23,42,.22);transform:translateX(-50%);pointer-events:none}body.route-steps-map:not(.route-line-view) .go-chip{display:flex}',
    // On the card in the list.
    '.go-strip{display:flex;align-items:center;gap:8px;width:100%;min-height:48px;margin:12px 0 0;padding:6px 10px 6px 12px;border:0;border-radius:12px;background:#eff1fd;color:#1428a0;font-size:15px;text-align:left;cursor:pointer}.go-strip *,.go-float *{pointer-events:none}.go-strip>span{flex:1;min-width:0;color:#374151;font-size:13.5px;font-weight:500}.go-strip b{color:#1428a0;font-size:15px;font-weight:800}',
    '.route-step-part.is-bus .route-step-icon.bus{transition:left .6s ease}',
    // The departures in one line.
    '.step-run-one{display:flex;align-items:center;gap:4px;min-height:30px;margin-top:6px;color:#374151;font-size:13.5px;font-weight:600;font-variant-numeric:tabular-nums}.step-run-one>span{flex:1;min-width:0;white-space:nowrap}.step-run-one b{color:#1428a0;font-weight:800}.step-run-other{display:flex;align-items:center;gap:8px;flex:0 0 auto;height:44px;margin:-7px 0;padding:0 2px 0 6px;border:0;background:none;color:#4b5563;font:inherit;font-size:12.5px;cursor:pointer;-webkit-tap-highlight-color:transparent}',
    '.route-trip-run-box.has-one{display:flex;flex-wrap:wrap;align-items:center;gap:0 8px;padding:8px 8px 8px 8px}.route-trip-run-box.has-one>[data-step-vehicle]{flex:1 1 150px;min-width:0}.route-trip-run-box.has-one .step-run-one{margin-top:0}',
    // The stops of the trip. The middle of the rail is 25px left of their text.
    '.go-on .route-trip-stops .route-stop-table{display:block}.go-on .route-trip-stops :is(.route-stop-columns,.route-stop-crowding,.route-stop-crowding-placeholder),.go-on .go-off{display:none!important}.go-on .route-trip-stops{margin-top:0;padding:0}.go-on :is(.route-trip-stops,.go-further) .route-stop-item{position:relative;display:block}.go-on :is(.route-trip-stops,.go-further) .route-stop-line{display:flex;align-items:center;justify-content:space-between;gap:10px;min-height:44px;padding:4px 0;box-sizing:border-box;border-bottom:1px solid #f0f2f5}',
    '.go-on .route-stop-item .route-stop-label{color:#111827;font-size:15px;font-weight:600;line-height:1.35}.go-on .route-stop-item .route-stop-eta{color:#374151;font-size:14px;font-weight:500;text-decoration:none;pointer-events:none}',
    '.go-on .route-stop-item::before{content:"";position:absolute;z-index:1;left:-31.5px;top:50%;box-sizing:border-box;width:13px;height:13px;margin-top:-6.5px;border:3px solid #1428a0;border-radius:50%;background:#fff}.go-on .route-stop-item.go-past::before{border-color:#aab1bc}.go-on .route-stop-item.go-bell::before{display:none}',
    '.go-on .go-past.go-past :is(.route-stop-label,.route-stop-eta,.route-trip-point-name,.route-trip-point-role,.route-trip-point-time){color:#6b7280}.go-on .go-past.go-past :is(.route-stop-label,.route-trip-point-name,.route-trip-point-role){font-weight:500}.go-on .go-bell.go-bell :is(.route-stop-label,.route-trip-point-name){font-weight:800}',
    // What is behind, over the ride's navy line.
    '.go-on .route-stop-item.go-past::after,.go-here::before,.go-on .go-ridden .route-trip-stops-btn::before{content:"";position:absolute;left:-29px;top:0;bottom:0;width:8px;background:#c5cbd4}.go-on .go-ridden .route-trip-stops-btn{position:relative}.go-on .go-ridden .route-trip-stops-btn::before{top:-17px;bottom:-1px}.go-here::before{bottom:50%}',
    '.go-on .route-trip-leg.go-past .route-trip-line,.go-on .route-trip-point.go-past:not(.is-arrive).on-ride .route-trip-rail::before,.go-on .route-trip-point.go-past.is-arrive.on-ride .route-trip-rail::before{background:#c5cbd4}',
    '.go-on .route-stop-item.go-last::after{content:"";position:absolute;left:-29px;top:50%;bottom:-18px;width:8px;background:#fff}.go-through .route-trip-point-role,.go-through .route-trip-rail>*{display:none}.go-through .route-trip-rail::after{content:"";align-self:center;box-sizing:border-box;width:13px;height:13px;border:3px solid #1428a0;border-radius:50%;background:#fff}.go-through.go-past .route-trip-rail::after{border-color:#aab1bc}',
    '.go-here{position:relative;display:flex;align-items:center;min-height:46px}.go-here>i{position:absolute;z-index:1;left:-38px;display:flex;align-items:center;justify-content:center;box-sizing:border-box;width:26px;height:26px;border:2.5px solid #1428a0;border-radius:50%;background:#fff;color:#1428a0}.go-here svg{width:14px;height:14px}.go-here>span{flex:1;padding:8px 12px;border-radius:10px;background:#eff1fd;color:#1428a0;font-size:14px;font-weight:700;line-height:1.35}',
    '.go-mark{position:relative;z-index:2;display:flex;align-items:center;justify-content:center;align-self:center;flex:0 0 auto;width:24px;height:24px;border-radius:50%;background:#dc2626;color:#fff}.go-bell .route-trip-rail>:not(.go-mark){display:none}.route-stop-item>.go-mark{position:absolute;left:-37px;top:50%;margin-top:-12px}.go-say{margin:1px 0 0;color:#dc2626;font-size:13px;font-weight:700}',
    '.route-trip-rail-list>.go-here,.go-further{margin-left:38px}.go-further::before,.route-trip-rail-list>.go-here::after{content:"";position:absolute;left:-29px;top:-10px;bottom:22px;width:8px;background:#1428a0}.go-further{position:relative;padding-top:4px}.route-trip-rail-list>.go-here::after{top:50%;bottom:-6px}',
    // The phone's place, as it is followed: a dot in a wide ring, grey while it is not known.
    '.current-location-marker.go-live .current-location-icon{inset:12.5px;width:auto;height:auto;border:3px solid #fff;border-radius:50%;background:#1a73e8;box-shadow:0 1px 5px rgba(0,0,0,.4)}.current-location-marker.go-live::before{content:"";position:absolute;inset:-4px;border-radius:50%;background:#1a73e8;opacity:.2}.current-location-marker.go-lost .current-location-icon,.current-location-marker.go-lost::before{background:#6b7280}',
    // The menu.
    '.go-sets{margin-top:14px}.go-layer .go-row{padding:18px 0 20px}.go-layer .go-btn.is-end{width:100%;height:44px;margin-top:12px;border:1px solid #d5d9df;background:#fff;color:#374151;font-size:15px}.go-sets>.go-set:first-child{border-top:0}',
    // Its windows, the alarm, the mark over the other screens.
    '.go-layer,.go-alarm,.go-float,.go-toast{font-family:inherit;letter-spacing:-0.03em;word-break:keep-all;overflow-wrap:anywhere;color:#111827;font-size:15px;line-height:1.35;box-sizing:border-box;-webkit-tap-highlight-color:transparent}',
    '.go-layer *,.go-alarm *,.go-float *{box-sizing:border-box}',
    '.go-layer button,.go-alarm button,.go-float{font:inherit;letter-spacing:inherit;color:inherit;cursor:pointer;-webkit-tap-highlight-color:transparent}',
    '.go-layer svg,.go-alarm svg,.go-float svg{display:block;flex:0 0 auto}',
    '.go-layer h1,.go-alarm h1,.go-layer p,.go-alarm p{margin:0}',
    '.go-handle{display:block;width:40px;height:4px;margin:10px auto;border-radius:2px;background:#cfd3d9}',
    '.go-layer{position:fixed;inset:0;z-index:5200;display:flex;background:rgba(0,0,0,.45);animation:go-in .18s ease}.go-layer.is-sheet{align-items:flex-end}.go-layer.is-dialog{align-items:center;justify-content:center;padding:24px}',
    '@keyframes go-in{from{opacity:0}}@keyframes go-up{from{transform:translateY(40px)}}@media (prefers-reduced-motion:reduce){.go-layer,.is-sheet>.go-window{animation:none}}',
    '.go-window{width:100%;max-height:100%;overflow-y:auto;overscroll-behavior:contain;background:#fff;outline:none}.is-sheet>.go-window{max-height:calc(100% - 40px - var(--edge-top,0px));padding:0 20px calc(16px + var(--sheet-bottom,0px));border-radius:20px 20px 0 0;animation:go-up .2s ease}.is-dialog>.go-window{max-width:380px;padding:24px 20px 16px;border-radius:20px;box-shadow:0 12px 40px rgba(0,0,0,.3)}',
    '.go-window h1{font-size:19px;font-weight:800;line-height:1.35}.is-sheet>.go-window>h1{padding-top:8px;font-size:22px}.go-text{color:#4b5563;line-height:1.5}.go-layer .go-text{margin:7px 0 22px}.go-tile+h1,.go-app-icon+h1{margin-top:16px}.go-app-icon{display:block;border-radius:12px}',
    '.go-tile{display:flex;align-items:center;justify-content:center;flex:0 0 auto;width:42px;height:42px;border-radius:12px;background:#eff1fd;color:#1428a0}',
    '.go-intro-row{display:flex;gap:14px;margin-bottom:18px}.go-intro-row b{font-weight:700}.go-intro-row p{margin-top:2px;color:#4b5563;font-size:14px;line-height:1.45}',
    '.go-stack{display:flex;flex-direction:column;gap:6px;margin-top:22px}.go-text+.go-stack{margin-top:0}.go-pair{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}',
    '.go-hint{margin:2px 0;text-align:center;color:#6b7280;font-size:13px}',
    '.go-btn{height:50px;padding:0 16px;border:0;border-radius:12px;white-space:nowrap}.go-layer .go-btn{font-size:15.5px;font-weight:700}.go-btn:disabled{opacity:.55}.go-layer .go-btn.is-fill{background:#1428a0;color:#fff}.go-layer .go-btn.is-line{border:1.5px solid #1428a0;background:#fff;color:#1428a0}.go-btn.is-soft{background:#f2f4f7}.go-layer .go-btn.is-text{height:44px;background:none;color:#4b5563}',
    '.go-layer .go-btn.is-small{flex:0 0 auto;height:44px;padding:0 14px;border:1px solid #c9ced6;border-radius:10px;background:#fff;font-size:14px;font-weight:600}',
    '.go-title{display:flex;align-items:center;justify-content:space-between}.go-x{display:flex;align-items:center;justify-content:center;width:44px;height:44px;margin-right:-10px;padding:0;border:0;background:none}.go-layer .go-x{color:#4b5563}',
    '.go-set{display:flex;align-items:center;gap:12px;min-height:66px;padding:8px 0;border-bottom:1px solid #eef0f3}.go-set:last-child{border-bottom:0}.go-set.is-open{border-bottom:0}.go-set>svg{color:#4b5563}.go-set-text{flex:1;min-width:0}.go-set-text b{display:block;font-size:15.5px;font-weight:600}.go-set-text span{display:block;margin-top:1px;color:#6b7280;font-size:13px}',
    '.go-switch{-webkit-appearance:none;appearance:none;position:relative;flex:0 0 auto;width:50px;height:30px;margin:7px 0;border-radius:15px;background:#c3c8d0;cursor:pointer;transition:background .15s ease}.go-switch::after{content:"";position:absolute;left:3px;top:3px;width:24px;height:24px;border-radius:50%;background:#fff;transition:left .15s ease}.go-switch:checked{background:#1428a0}.go-switch:checked::after{left:23px}',
    '.go-volume{display:flex;align-items:center;gap:12px;height:50px;margin-top:-6px;padding-left:34px;border-bottom:1px solid #eef0f3;color:#4b5563;font-size:13.5px;white-space:nowrap}.go-volume input{flex:1;min-width:0;height:44px;margin:0;accent-color:#1428a0}.go-volume.is-off{opacity:.45}',
    '.go-picks{margin-top:4px}.go-pick{display:flex;align-items:center;justify-content:space-between;gap:10px;width:100%;min-height:50px;padding:8px 12px;border:0;border-bottom:1px solid #f0f2f5;background:#fff;text-align:left}.go-pick em{flex:0 0 auto;color:#4b5563;font-style:normal;font-variant-numeric:tabular-nums}.go-pick.is-on{border-radius:10px;background:#eff1fd}.go-layer .go-pick.is-on{color:#1428a0;font-weight:800}',
    '.go-done{display:flex;gap:14px;align-items:center;padding:12px 2px 0}.go-done h1{font-size:21px}.go-done p{margin-top:2px;color:#4b5563;font-size:14.5px}.go-done-mark{display:flex;align-items:center;justify-content:center;flex:0 0 auto;width:46px;height:46px;border-radius:50%;background:#15803d;color:#fff}.go-done-mark.is-other{background:#6b7280}',
    '.go-done-walk{display:flex;gap:12px;align-items:center;margin-top:24px;padding:16px;border-radius:14px;background:#f2f4f7}.go-done-walk b{display:block;font-size:16px;font-weight:700}.go-done-walk span{display:block;margin-top:1px;color:#4b5563;font-size:14px}',
    '.go-alarm{position:fixed;inset:0;z-index:5400;display:flex;flex-direction:column;overflow-y:auto;padding:max(6vh,24px) 24px calc(28px + var(--sheet-bottom,0px));border-top:var(--edge-top,0px) solid #fff;background:#1428a0;color:#fff}',
    '.go-alarm-bell{display:flex;align-items:center;justify-content:center;flex:0 0 auto;width:76px;height:76px;border-radius:50%;background:#fff;color:#1428a0;animation:go-ring 1.2s ease-in-out infinite}@keyframes go-ring{0%,60%,100%{transform:rotate(0)}10%,30%,50%{transform:rotate(-9deg)}20%,40%{transform:rotate(9deg)}}@media (prefers-reduced-motion:reduce){.go-alarm-bell{animation:none}}',
    '.go-alarm-small{margin-top:30px;color:#dfe4ff;font-size:21px;font-weight:600}.go-alarm h1{margin-top:4px;font-size:56px;font-weight:900;line-height:1.15;letter-spacing:-0.05em}.go-alarm h1.is-long{font-size:40px}.go-alarm h1.is-longer{font-size:31px}.go-alarm-text{margin-top:12px;font-size:21px;font-weight:600;line-height:1.4}',
    '.go-alarm-way{margin-top:40px;font-size:16.5px}.go-alarm-way>div{display:flex;align-items:center;gap:14px;color:#c3ccfb}.go-alarm-way i{flex:0 0 auto;width:14px;height:14px;border:3px solid #c3ccfb;border-radius:50%}.go-alarm-way u{display:block;width:4px;height:30px;margin-left:5px;background:#c3ccfb}.go-alarm-way>.is-next{color:#fff;font-weight:800}.go-alarm-way>.is-next i{border:0;background:#fff}',
    '.go-alarm-space{flex:1 0 24px}.go-alarm-off{flex:0 0 auto;height:68px;border:0;border-radius:12px;background:#fff}.go-alarm .go-alarm-off{color:#1428a0;font-size:20px;font-weight:700}.go-alarm>p{margin-top:14px;text-align:center;color:#dfe4ff;font-size:14.5px}',
    '.go-float{position:fixed;left:12px;bottom:calc(var(--safe-bottom,0px) + 146px);z-index:15;display:flex;align-items:center;gap:10px;max-width:calc(100% - 90px);height:56px;padding:0 18px 0 7px;border:2px solid #1428a0;border-radius:28px;background:#fff;text-align:left;box-shadow:0 2px 10px rgba(15,23,42,.22)}',
    '.go-float>i{display:flex;align-items:center;justify-content:center;flex:0 0 auto;width:38px;height:38px;border-radius:50%;background:#1428a0;color:#fff}.go-float>i svg{width:20px;height:20px}.go-float>span{min-width:0;line-height:1.25}.go-float b{display:block;color:#1428a0;font-size:15px;font-weight:800;white-space:nowrap}.go-float em{display:block;overflow:hidden;color:#4b5563;font-size:12.5px;font-style:normal;text-overflow:ellipsis;white-space:nowrap}',
    'body.route-steps-list .go-float{bottom:calc(var(--sheet-bottom,0px) + 14px + var(--ad-reserved-height,0px));z-index:24}body.route-steps-map .go-float{display:none}',
    'body.place-results-open .go-float{bottom:calc(var(--sheet-bottom,0px) + 14px + var(--ad-reserved-height,0px));z-index:24}body.place-results-open:has(>.main-content #placeSheetMapBtn:not([hidden])) .go-float{bottom:calc(var(--sheet-bottom,0px) + 70px + var(--ad-reserved-height,0px))}',
    // The list can be scrolled on until its last button is clear of it.
    'body.route-steps-list:has(>.go-float) .results-list-wrap::after{content:"";display:block;height:70px}',
    '.go-toast{position:fixed;left:16px;right:16px;z-index:5300;padding:13px 16px;border-radius:12px;background:#1f2937;color:#fff;font-size:14.5px;line-height:1.45;opacity:0;visibility:hidden;transition:opacity .2s ease,visibility 0s linear .2s}.go-toast.is-shown{opacity:1;visibility:visible;transition:opacity .2s ease}',
  ].join('\n');
  document.head.appendChild(style);

  window.__sgGetoff = {
    press: press,
    // The page has drawn this card (or, without one, the bar under the trip) anew.
    draw: function (card) {
      var on = current();
      if (on && (!card || card.getAttribute('data-route-id') === on.route)) renderPage(where());
    },
    // The button for the phone's place on the map: from there on the map follows again. false: the page does it itself.
    locate: function () {
      var spot = where();
      if (!spot || !spot.trip || !state.on || !place()) return false;
      host.follow(place(), LEVELS[state.phase] || 3, true, 0);
      return true;
    },
    current: current,
    depth: function () { return (alarmEl ? 1 : 0) + (layer ? 1 : 0); }
  };
  window.ShuttleGoNativeGetoff = { onState: receive };
  if (host.first) receive(host.first);
  else if (host.inApp()) call('state');
})();
