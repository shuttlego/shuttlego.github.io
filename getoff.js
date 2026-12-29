/* Get-off alarm (server switch getoff_alarm): the guidance's screen, its windows and what the app answers.
 *
 * index.html draws one button on a card and one under the trip, and reads this file when it is needed: at the first
 * tap, or at once when the app says that a guidance is on. The app (GetOffGuide in both) follows the phone's position,
 * decides and rings by itself, with the page asleep or gone. The page only hands over the trip and shows what the app
 * tells it:
 *   page -> app  getoffCall(name, json)              start, stop, ack, board, set, preview, settings, seen, ...
 *   app -> page  ShuttleGoNativeGetoff.onState(state)
 * A trip is { v, id, name, date, dep, depText, to, reserve, rule, stops: [{ n, lat, lng, s, a }], view }. stops[0] is where
 * the user gets on, stops[to] where they get off; s: seconds from the departure to the time shown for the stop,
 * a: seconds from the stop before it for the alarm by the clock, short on purpose. view is for this page alone (the
 * line on the map, the walk, the next departures): the app keeps it and gives it back after a restart.
 */
(function () {
  'use strict';
  var host = window.__sgGetoffHost;
  if (!host || window.__sgGetoff) return;

  var INTRO_KEY = 'sg_getoff_intro';
  var RESERVE_SEC = 3600;          // a departure farther away than this is kept for later (index.html says so on the button)
  var REMIND_SEC = 600;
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
  var screen = null, sheetMode = 'half', drag = null, listTouchedAt = 0, herePassed = null;
  var layer = null, alarmEl = null, floatEl = null, toastEl = null, toastTimer = 0, clock = 0, briefWas = '';
  var view = null;                 // the map of the screen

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
      localStorage.setItem(key, value);
    } catch (e) {}
    return null;
  }
  // A long name breaks before its bracket: 화성캠퍼스H1 / (타워.20번플랫폼).
  function big(name) { return esc(name).replace(/\(/g, '<wbr>('); }
  function call(name, data) {
    try { host.bridge().getoffCall(name, JSON.stringify(data || {})); } catch (e) {}
  }
  function icon(name, size, width) {
    return '<svg width="' + (size || 22) + '" height="' + (size || 22) + '" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="' + (width || 2) +
      '" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + ICONS[name] + '</svg>';
  }
  var ICONS = {
    back: '<path d="M15 5l-7 7 7 7"/>',
    x: '<path d="M6 6l12 12M18 6L6 18"/>',
    check: '<path d="M5 12.5l4.5 4.5L19 7.5"/>',
    bell: '<path d="M6 10a6 6 0 0 1 12 0c0 5 2 6.5 2 6.5H4S6 15 6 10z"/><path d="M10 20a2.2 2.2 0 0 0 4 0"/>',
    sliders: '<path d="M4 7h9M19 7h1M4 17h1M11 17h9"/><circle cx="16" cy="7" r="2.6"/><circle cx="8" cy="17" r="2.6"/>',
    locate: '<circle cx="12" cy="12" r="7"/><path d="M12 2.5v4.5M12 17v4.5M2.5 12H7M17 12h4.5"/>',
    pin: '<path d="M12 21.5s7-7.3 7-12.5a7 7 0 0 0-14 0c0 5.2 7 12.5 7 12.5z"/><circle cx="12" cy="9" r="2.5"/>',
    pinoff: '<path d="M7.5 4A7 7 0 0 1 19 9c0 1.7-.7 3.6-1.7 5.4M14.5 18.6C13.2 20.3 12 21.5 12 21.5S5 14.2 5 9c0-.6.1-1.2.2-1.8M3.5 3.5l17 17"/>',
    sound: '<path d="M4 9.5v5h3.5L12 18.5v-13L7.5 9.5z"/><path d="M15.5 9a4.2 4.2 0 0 1 0 6M18 6.5a7.7 7.7 0 0 1 0 11"/>',
    vibrate: '<rect x="8" y="4" width="8" height="16" rx="1.8"/><path d="M4.5 8.5v7M19.5 8.5v7"/>',
    clock: '<circle cx="12" cy="12" r="8.5"/><path d="M12 7v5.3l3.3 2"/>',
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
        line: rows.map(function (row) { return String(row.next_encoded_polyline || ''); }),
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
      if (state.on) openScreen();
    }
    if (state.on) {
      done = null;
      if (state.ringing && !was.ringing) host.event('getoff_ring_' + (state.why === 'time' ? 'time' : 'gps'));
      if (state.phase === 'ask' && askedAway !== state.trip.id && !layer) askBoarded();
      else if (state.phase !== 'ask' && layer && layer.kind === 'ask') closeLayer();
    } else if (state.ended) {
      ended(state.ended);
    } else if (screen && !done) {
      closeScreen();
    }
    render();
  }
  function started() {
    var trip = state.trip, stop = trip.stops[trip.to].n;
    if (state.reserved) {
      host.event('getoff_reserve');
      toast('안내를 예약했어요. ' + day(trip.dep) + ' ' + spoken(trip.dep - REMIND_SEC) + '에 알림을 보내 드려요.');
      return;
    }
    host.event('getoff_start');
    openScreen();
    toast('안내를 시작했어요. ' + subject(stop) + ' 약 ' + minutes(RULE.sec) + '분 거리로 가까워지면 알람이 울려요.');
  }
  function ended(end) {
    var key = end.id + '|' + end.at;
    if (endedSeen === key) return;
    endedSeen = key;
    host.event('getoff_end_' + String(end.why || 'other').replace(/[^a-z]/g, '_'));
    if (end.lead != null) host.event('getoff_lead_' + (end.lead < 30 ? 'under30s' : end.lead < 60 ? 'under1m' : end.lead < 600 ? 'ok' : 'over10m'));
    if (layer) closeLayer();
    if (now() - Number(end.at) > DONE_SHOWN_SEC) { call('seen'); closeScreen(); return; }
    done = end;
    if (!screen) openLayer('sheet', doneHtml(end), 'done', doneClosed);
  }
  function doneClosed() {
    done = null;
    call('seen');
    closeScreen();
  }

  // ── Starting, ending ─────────────────────────────────────────────────────────────────────────────
  function press(action, context) {
    if (!host.inApp()) {
      if (host.isApp()) askUpdate(); else askApp(context);
      return Promise.resolve();
    }
    if (action === 'open') { openScreen(); return Promise.resolve(); }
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
    onLayer('board', function () { closeLayer(); call('board'); });
    onLayer('stop', function () { closeLayer(); call('stop'); host.event('getoff_stop'); });
    onLayer('next', function (el) {
      el.disabled = true;
      tripOnNext(trip, next).then(function (other) {
        closeLayer();
        if (other) start(other); else toast('다음 셔틀을 불러오지 못했어요.');
      }, function () { el.disabled = false; toast('다음 셔틀을 불러오지 못했어요. 잠시 후 다시 눌러 주세요.'); });
    });
  }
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
    el.innerHTML = '<div class="go-window" role="dialog" aria-modal="true" tabindex="-1">' + (shape === 'sheet' ? '<i class="go-handle"></i>' : '') + html + '</div>';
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
    toastEl.style.bottom = (layer && layer.el.classList.contains('is-sheet') ? layer.el.firstChild.offsetHeight + 10 : screen ? sheetHeight() + 10 : 72 + host.edgeBottom()) + 'px';
    toastEl.classList.add('is-shown');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(hideToast, 3500);
  }

  function hideToast() { if (toastEl) toastEl.classList.remove('is-shown'); }

  // ── Settings ─────────────────────────────────────────────────────────────────────────────────────
  function settingsHtml() {
    var trip = state.trip, set = state.settings || {};
    function row(name, title, text, right, open) {
      return '<div class="go-set' + (open ? ' is-open' : '') + '">' + icon(name) + '<div class="go-set-text"><b>' + title + '</b>' + (text ? '<span>' + text + '</span>' : '') + '</div>' + right + '</div>';
    }
    function toggle(name, label) { return '<input type="checkbox" class="go-switch" data-set="' + name + '" aria-label="' + label + '"' + (set[name] ? ' checked' : '') + '>'; }
    return '<div class="go-title"><h1>안내 설정</h1><button type="button" class="go-x" data-go="close" aria-label="닫기">' + icon('x') + '</button></div>' +
      row('flag', '내릴 정류장', esc(trip.stops[trip.to].n), button('바꾸기', 'small', 'to')) +
      row('sound', '알람 소리', state.silent === false ? '무음 모드에서는 소리가 안 날 수 있어요' : '무음 모드에서도 울려요', toggle('sound', '알람 소리'), true) +
      '<label class="go-volume' + (set.sound ? '' : ' is-off') + '"><span>작게</span><input type="range" min="1" max="10" step="1" data-set="volume" value="' + (Number(set.volume) || 7) + '" aria-label="알람 소리 크기"' + (set.sound ? '' : ' disabled') + '><span>크게</span></label>' +
      row('vibrate', '진동', '', toggle('vibrate', '진동')) +
      row('bell', '알람 미리 듣기', '지금 정한 크기로 들려줘요', button('들어보기', 'small', 'preview')) +
      (state.exact === false ? row('clock', '제시간에 울리기', '‘알람 및 리마인더’를 켜면 위치를 못 찾을 때도 제시간에 울려요', button('켜기', 'small', 'exact')) : '');
  }
  function openSettings() {
    if (!state.on) return;
    openLayer('sheet', settingsHtml(), 'settings');
    onLayer('to', pickStop);
    onLayer('preview', function () { call('preview', { volume: Number((state.settings || {}).volume) || 7 }); });
    onLayer('exact', function () { closeLayer(); call('settings', { what: 'exact' }); });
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

  // ── The screen ───────────────────────────────────────────────────────────────────────────────────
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
  function headHtml(trip, times) {
    var stop = trip.stops[trip.to], eta = etaNow(), name = esc(stop.n), small = '', title = '', sub = '', full = false;
    var fresh = state.fixAt && now() - state.fixAt <= 60, gps = fresh ? '<span class="go-gps">' + icon('locate', 13, 2.4) + '실제 위치로 확인 중</span>' : '';
    var away = state.away != null ? meters(state.away) + ' 앞' : '';
    if (state.reserved) {
      small = day(trip.dep) + ' ' + trip.depText + ' 출발';
      title = '안내를 예약했어요';
      sub = spoken(trip.dep - REMIND_SEC) + '에 알림을 보내 드려요. 알림을 누르면 안내가 시작돼요.';
    } else if (state.lost) {
      small = '<span class="go-lost">' + icon('pinoff', 17) + '지금 위치를 확인하지 못하고 있어요</span>';
      if (state.timeAlarm) {
        var last = state.passed > 0 && state.passedAt;
        title = spoken(state.timeAlarm) + '에 알람이 울려요';
        sub = (last ? '마지막으로 지난 ' + esc(trip.stops[state.passed].n) + '(' + hhmm(state.passedAt) + ') 시각으로 계산했어요.' : '출발 시각으로 계산했어요.') + ' 위치를 다시 찾으면 바로 고쳐요.';
      } else {
        title = '내릴 곳을 확인해 주세요';
        sub = '위치를 다시 찾으면 이어서 알려 드려요.';
      }
    } else if (state.phase === 'next' || state.phase === 'soon' || state.phase === 'now') {
      full = true;
      small = name + (state.phase === 'next' ? (eta != null ? ' · 약 ' + span(minutes(eta)) : '') : away ? ' · ' + away : '') + gps;
      title = state.phase === 'next' ? '다음 정류장에서 내려요' : state.phase === 'soon' ? '곧 내려요' : '이번 정류장에서 내려요';
    } else if (state.phase === 'ride') {
      var at = Math.max(0, state.passed) + 1;
      small = (eta != null ? '하차까지 ' + span(minutes(eta)) : trip.name) + gps;
      title = state.left + '개 정류장 남았어요';
      sub = '다음 정류장 <b>' + esc(trip.stops[at].n) + '</b>' + (times[at] ? ' ' + hhmm(times[at]) : '');
    } else {
      var wait = Math.ceil((trip.dep - now()) / 60);
      small = (wait > 0 ? trip.depText + ' 출발까지 ' + span(wait) : trip.depText + ' 셔틀을 기다리고 있어요') + gps;
      title = big(trip.stops[0].n) + '에서 타세요';
    }
    return '<div class="go-status' + (full ? ' is-full' : '') + '"><div class="go-status-text"><div class="go-small">' + small + '</div><div class="go-big' + (state.phase === 'wait' && !state.reserved && !state.lost && trip.stops[0].n.length > 10 ? ' is-long' : '') + '">' + title + '</div>' + (sub ? '<div class="go-sub">' + sub + '</div>' : '') + '</div>' +
      '<button type="button" class="go-settings" data-do="settings">' + icon('sliders', 20) + '설정</button></div>' +
      (!state.reserved && PROBLEMS[state.problem] ? '<button type="button" class="go-problem" data-do="problem">' + PROBLEMS[state.problem][1] + '<span>설정 열기</span></button>' : '') +
      (state.reserved ? '' : barHtml(trip));
  }
  function barHtml(trip) {
    var k = trip.to, end = trip.stops[k].s, eta = etaNow();
    function share(i) { return end ? Math.min(1, trip.stops[i].s / end) : i / k; }
    var at = 0;
    if (riding()) at = end && eta != null ? Math.max(share(Math.max(0, state.passed)), 1 - eta / end) : share(Math.max(0, state.passed));
    at = Math.max(0, Math.min(0.93, at));
    return '<div class="go-bar" aria-hidden="true"><i style="width:' + (at * 100).toFixed(1) + '%"></i>' + trip.stops.slice(1, k).map(function (stop, i) {
      var x = share(i + 1);
      return '<u class="' + (x <= at ? 'is-past' : '') + '" style="left:' + (x * 100).toFixed(1) + '%"></u>';
    }).join('') + '<b>' + icon('bell', 12, 2.6) + '</b><span style="left:' + (at * 100).toFixed(1) + '%">' + BUS + '</span></div>';
  }
  function listHtml(trip, times) {
    var k = trip.to, passed = riding() ? Math.max(0, state.passed) : -1, html = '';
    // Near the stop by its place: a stop missed on the way must not leave the bus further back in the list.
    if ((state.phase === 'soon' || state.phase === 'now') && state.why === 'gps') passed = Math.max(passed, k - 1);
    trip.stops.slice(0, k + 1).forEach(function (stop, i) {
      var past = i <= passed, last = i === k;
      html += '<li class="go-stop' + (past ? ' is-past' : '') + (last ? ' is-last' : '') + (i === passed ? ' is-from' : '') + (i ? '' : ' is-first') + '"><span class="go-rail"><i>' + (last ? icon('bell', 14, 2.5) : '') + '</i></span>' +
        '<div class="go-stop-main"><div><b>' + esc(stop.n) + '</b>' + (i ? '' : ' <em>승차</em>') + (last ? '<p>' + (state.phase === 'now' || state.phase === 'soon' ? '여기서 내려요' : '여기서 내려요 · 가까워지면 알람') + '</p>' : '') + '</div>' +
        '<time>' + (times[i] ? hhmm(times[i]) : '') + '</time></div></li>';
      if (i === passed && !last) html += '<li class="go-here"><span class="go-rail"><i>' + BUS + '</i></span><div>' + (state.lost ? '이쯤 지나고 있을 거예요' : '지금 여기를 지나고 있어요') + '</div></li>';
    });
    var walk = trip.view && trip.view.walk, place = trip.view && trip.view.place;
    if (walk && place && k === walk.to) {
      html += '<li class="go-after"><img src="/images/walk_icon.png" width="22" height="22" alt=""><div>도보 ' + host.distance(walk.m) + (walk.min ? ' · <b>' + walk.min + '분</b>' : '') + '</div></li>' +
        '<li class="go-after"><img src="/images/arrive_icon.png" width="26" height="26" alt="도착"><div><b>' + esc(place.name) + '</b></div><time>' + (times[k] && walk.min ? hhmm(times[k] + walk.min * 60) : '') + '</time></li>';
    }
    return html;
  }
  function footHtml(trip, times) {
    var k = trip.to, name = esc(trip.stops[k].n);
    if (state.reserved) return '<div><b>예약됨</b><span>' + day(trip.dep) + ' ' + trip.depText + ' 출발</span></div>' + '<button type="button" class="go-end" data-do="stop"><span>예약 취소</span></button>';
    return '<div>' + (times[k] ? '<b>' + spoken(times[k]) + '쯤 하차</b><span>' + name + '</span>' : '<b>' + name + '</b><span>' + esc(trip.name) + '</span>') + '</div>' +
      '<button type="button" class="go-end" data-do="stop"><span>안내 종료</span></button>';
  }
  function doneHtml(end) {
    var trip = end.trip || {}, v = trip.view || {}, walk = v.walk, place = v.place, name = esc(end.stop || '');
    var title = end.why === 'arrived' ? name + '에 도착했어요' : end.why === 'passed' ? '내릴 정류장을 지났어요' : '안내를 끝냈어요';
    var text = end.why === 'not-boarded' ? '셔틀에 타지 않은 것 같아 위치 확인을 멈췄어요.' : end.why === 'passed' ? name + '에서 멀어지고 있어 안내를 끝냈어요.' : '안내와 위치 확인을 끝냈어요.';
    return '<div class="go-done"><span class="go-done-mark' + (end.why === 'arrived' ? '' : ' is-other') + '">' + icon(end.why === 'arrived' ? 'check' : 'flag', 26, 2.6) + '</span><div><h1>' + title + '</h1><p>' + text + '</p></div></div>' +
      (end.why === 'arrived' && walk && place && walk.to === trip.to ? '<div class="go-done-walk"><img src="/images/walk_icon.png" width="26" height="26" alt=""><div><b>' + (walk.min ? '걸어서 ' + walk.min + '분 · ' : '걸어서 ') + host.distance(walk.m) + '</b><span>' + esc(place.name) +
        (walk.min ? ' · ' + spoken(Number(end.at) + walk.min * 60) + ' 도착' : '') + '</span></div></div>' : '') + '<div class="go-stack">' + button('확인', 'fill', 'close') + '</div>';
  }
  function put(el, html) {
    if (el.__html === html) return false;
    el.__html = html;
    el.innerHTML = html;
    return true;
  }
  function render() {
    renderFloat();
    renderAlarm();
    renderScreen();
    var brief = state.on ? state.trip.id + (state.reserved ? '|r' : '') : '';
    if (brief !== briefWas) { briefWas = brief; host.changed(); }
    // Minutes go by without a word from the app.
    var wanted = state.on || !!done;
    if (wanted && !clock) clock = setInterval(function () { if (document.visibilityState === 'visible') { renderFloat(); renderScreen(); } }, 5000);
    if (!wanted && clock) { clearInterval(clock); clock = 0; }
  }
  function renderScreen() {
    if (!screen) return;
    screen.el.classList.toggle('is-done', !!done);
    screen.chip.hidden = !!done;
    if (done) {
      put(screen.head, doneHtml(done));
      put(screen.list, '');
      put(screen.foot, '');
      screen.foot.hidden = true;
      sizeSheet();
      return;
    }
    if (!state.on) return;
    var trip = state.trip, times = timesOf(trip);
    screen.foot.hidden = false;
    put(screen.chip, icon('bell', 17, 2.2) + (state.reserved ? '안내 예약됨' : '안내 중'));
    var tall = put(screen.head, headHtml(trip, times));
    var drawn = put(screen.list, listHtml(trip, times));
    put(screen.foot, footHtml(trip, times));
    if (tall) sizeSheet();
    var at = riding() ? state.passed : -1;
    if (drawn && at !== herePassed && Date.now() - listTouchedAt > 8000) {
      // The stop just passed stands at the top, the bus under it.
      var from = screen.list.querySelector('.is-from');
      screen.list.scrollTop = from && at > 0 ? from.offsetTop : 0;
      herePassed = at;
    }
    drawMap();
  }
  function openScreen() {
    if (!state.on && !done) return;
    if (screen) { render(); return; }
    var el = document.createElement('section');
    el.className = 'go-screen';
    el.id = 'getoffScreen';
    el.setAttribute('role', 'dialog');
    el.setAttribute('aria-modal', 'true');
    el.setAttribute('aria-label', '하차 안내');
    el.innerHTML = '<div class="go-map"></div><button type="button" class="go-round go-back" data-do="back" aria-label="뒤로 가기">' + icon('back') + '</button><div class="go-chip"></div>' +
      '<button type="button" class="go-round go-locate" data-do="locate" aria-label="내 위치 따라가기">' + icon('locate') + '</button>' +
      '<div class="go-sheet"><div class="go-grab"><i class="go-handle"></i><div class="go-head"></div></div><ul class="go-list"></ul></div><div class="go-foot"></div>';
    document.body.appendChild(el);
    function part(name) { return el.querySelector('.' + name); }
    screen = { el: el, map: part('go-map'), chip: part('go-chip'), sheet: part('go-sheet'), grab: part('go-grab'), head: part('go-head'), list: part('go-list'), foot: part('go-foot'), locate: part('go-locate') };
    herePassed = null;
    sheetMode = 'half';
    el.addEventListener('click', function (event) {
      var target = event.target.closest('[data-do], [data-go]'), what = target && (target.getAttribute('data-do') || target.getAttribute('data-go'));
      event.stopPropagation();
      if (what === 'back') closeTop();
      else if (what === 'settings') openSettings();
      else if (what === 'stop') confirmStop();
      else if (what === 'close') doneClosed();
      else if (what === 'locate') { view && (view.follow = true); moveMap(true); }
      else if (what === 'problem') call('settings', { what: state.problem });
      else if (event.target.closest('.go-grab') && !(drag && drag.moved)) setSheet(sheetMode === 'full' ? 'half' : sheetMode === 'half' ? 'full' : 'half');
    });
    screen.list.addEventListener('touchmove', function () { listTouchedAt = Date.now(); }, { passive: true });
    screen.list.addEventListener('wheel', function () { listTouchedAt = Date.now(); }, { passive: true });
    bindDrag(screen.grab);
    render();
    host.syncBack();
    host.event('getoff_screen');
  }
  function closeScreen() {
    if (!screen) return;
    dropMap();
    hideToast();
    screen.el.remove();
    screen = null;
    renderFloat();
    host.syncBack();
  }

  // ── The sheet's three heights ────────────────────────────────────────────────────────────────────
  function heights() {
    var room = window.innerHeight, foot = screen.foot.hidden ? host.edgeBottom() : screen.foot.offsetHeight;
    var full = room - 64 - host.edgeTop(), peek = foot + screen.grab.offsetHeight;
    var half = Math.max(peek, Math.round(room / 2));
    if (done) half = full = peek + 12;
    return { peek: Math.min(peek, full), half: Math.min(half, full), full: full };
  }
  function sheetHeight() { return heights()[sheetMode]; }
  function sizeSheet(px) {
    if (!screen) return;
    var foot = screen.foot.hidden ? 0 : screen.foot.offsetHeight, height = px == null ? sheetHeight() : px;
    screen.sheet.style.height = height + 'px';
    screen.sheet.style.paddingBottom = foot + 'px';
    screen.locate.style.bottom = Math.min(height, heights().half) + 12 + 'px';
  }
  function setSheet(mode) {
    sheetMode = mode;
    sizeSheet();
    moveMap(false);
  }
  function bindDrag(el) {
    function begin(y) { drag = { y: y, from: sheetHeight(), at: Date.now(), moved: false }; }
    function move(y) {
      if (!drag || drag.over || done) return false;
      var by = drag.y - y;
      if (!drag.moved && Math.abs(by) < 6) return false;
      if (!drag.moved) { drag.moved = true; screen.sheet.classList.add('is-dragging'); }
      drag.by = by;
      var all = heights();
      sizeSheet(Math.max(all.peek, Math.min(all.full, drag.from + by)));
      return true;
    }
    function end() {
      if (!drag || drag.over) return;
      drag.over = true;
      if (!drag.moved || !screen) return;
      screen.sheet.classList.remove('is-dragging');
      var all = heights(), at = drag.from + drag.by, flick = Math.abs(drag.by) / Math.max(1, Date.now() - drag.at) > 0.5, order = ['peek', 'half', 'full'], best = 'half';
      if (flick) best = drag.by > 0 ? (order.filter(function (name) { return all[name] > drag.from + 4; })[0] || 'full') : (order.filter(function (name) { return all[name] < drag.from - 4; }).pop() || 'peek');
      else order.forEach(function (name) { if (Math.abs(all[name] - at) < Math.abs(all[best] - at)) best = name; });
      setSheet(best);
    }
    el.addEventListener('touchstart', function (event) { if (event.touches.length === 1) begin(event.touches[0].clientY); }, { passive: true });
    el.addEventListener('touchmove', function (event) { if (move(event.touches[0].clientY)) event.preventDefault(); }, { passive: false });
    el.addEventListener('touchend', end);
    el.addEventListener('touchcancel', end);
    el.addEventListener('mousedown', function (event) {
      begin(event.clientY);
      function onMove(next) { move(next.clientY); }
      function onUp() { window.removeEventListener('mousemove', onMove); window.removeEventListener('mouseup', onUp); end(); }
      window.addEventListener('mousemove', onMove);
      window.addEventListener('mouseup', onUp);
    });
  }
  window.addEventListener('resize', function () {
    if (!screen) return;
    sizeSheet();
    if (view) { view.map.relayout(); moveMap(true); }
  });

  // ── The screen's own map: the ride, the stops, the phone ─────────────────────────────────────────
  function at(lat, lng) { return new kakao.maps.LatLng(lat, lng); }
  function overlay(position, node, z, y) {
    var made = new kakao.maps.CustomOverlay({ position: position, content: node, xAnchor: 0.5, yAnchor: y == null ? 0.5 : y, zIndex: z });
    made.setMap(view.map);
    return made;
  }
  function node(className, html) {
    var el = document.createElement('div');
    el.className = className;
    if (html) el.innerHTML = html;
    return el;
  }
  function drawMap() {
    if (!view) {
      // On a cold start from a notification the map script may still be on its way.
      if (!(window.kakao && kakao.maps && kakao.maps.Map)) return;
      var stop = state.trip.stops[0];
      view = { map: new kakao.maps.Map(screen.map, { center: at(stop.lat, stop.lng), level: 4 }), key: '', drawn: [], follow: true, phase: '' };
      host.mouse(screen.map);
      kakao.maps.event.addListener(view.map, 'dragstart', function () { if (view) { view.follow = false; screen.locate.classList.add('is-free'); } });
      kakao.maps.event.addListener(view.map, 'zoom_start', function () { if (view && view.arrows) view.arrows.setMap(null); });
      kakao.maps.event.addListener(view.map, 'idle', function () { if (view) { screen.map.classList.toggle('is-far', view.map.getLevel() > 5); drawArrows(); } });
    }
    var trip = state.trip, key = trip.id + '|' + trip.to;
    if (view.key !== key) { view.key = key; drawRide(trip); view.phase = ''; }
    drawMe();
    var phase = state.phase + (state.fixAt ? '' : '-');
    if (view.phase !== phase) { view.phase = phase; view.follow = true; moveMap(true); } else if (view.follow) moveMap(false);
  }
  function drawRide(trip) {
    view.drawn.forEach(function (item) { item.setMap(null); });
    view.drawn = [];
    var v = trip.view || {}, path = [];
    trip.stops.slice(0, trip.to).forEach(function (stop, i) {
      var line = host.decode((v.line || [])[i]);
      (line.length > 1 ? line : [stop, trip.stops[i + 1]]).forEach(function (point) { path.push(point); });
    });
    view.path = path;
    var points = path.map(function (point) { return at(point.lat, point.lng); });
    [[12, '#0f1d78', .95], [8, '#1428a0', .92]].forEach(function (style) {
      var line = new kakao.maps.Polyline({ path: points, strokeWeight: style[0], strokeColor: style[1], strokeOpacity: style[2] });
      line.setMap(view.map);
      view.drawn.push(line);
    });
    var walk = v.walk, place = v.place;
    if (walk && place && trip.to === walk.to) {
      var way = (walk.path || []).map(function (point) { return at(point[0], point[1]); });
      if (way.length < 2) way = [at(trip.stops[trip.to].lat, trip.stops[trip.to].lng), at(place.lat, place.lng)];
      var dots = new kakao.maps.Polyline({ path: way, strokeWeight: 5, strokeColor: '#4b5563', strokeOpacity: .9, strokeStyle: 'shortdot' });
      dots.setMap(view.map);
      view.drawn.push(dots, overlay(at(place.lat, place.lng), node('go-pin', '<img src="/images/arrive_icon.png" width="38" height="38" alt="도착">'), 5, 1));
    }
    trip.stops.slice(0, trip.to + 1).forEach(function (stop, i) {
      var first = !i, last = i === trip.to, html = first ? '<img src="/images/start_icon.png" width="38" height="38" alt="출발">' : last ? '<i>' + icon('bell', 16, 2.4) + '</i>' : '<i></i>';
      view.drawn.push(overlay(at(stop.lat, stop.lng), node('go-mark' + (first ? ' is-first' : last ? ' is-last' : ''), html + '<span>' + esc(stop.n) + '</span>'), last ? 7 : first ? 6 : 4));
    });
  }
  function drawMe() {
    if (!state.fixAt || !state.lat) { if (view.me) view.me.setMap(null); view.me = null; return; }
    var position = at(state.lat, state.lng);
    if (!view.me) view.me = overlay(position, view.meEl = node('go-me', '<i></i>'), 9);
    else view.me.setPosition(position);
    view.meEl.classList.toggle('is-lost', !!state.lost);
  }
  // White arrows along the line, in one drawing over what is in sight; made again when the map has come to rest.
  function drawArrows() {
    if (view.arrows) view.arrows.setMap(null);
    view.arrows = null;
    var box = screen.map, width = box.clientWidth, height = box.clientHeight, projection = view.map.getProjection(), marks = '', left = 20, prev = null, count = 0;
    (view.path || []).forEach(function (point) {
      var spot = projection.containerPointFromCoords(at(point.lat, point.lng));
      if (prev && Math.max(prev.x, spot.x) > -20 && Math.min(prev.x, spot.x) < width + 20 && Math.max(prev.y, spot.y) > -20 && Math.min(prev.y, spot.y) < height + 20) {
        var dx = spot.x - prev.x, dy = spot.y - prev.y, length = Math.sqrt(dx * dx + dy * dy), turn = Math.atan2(dy, dx) * 180 / Math.PI;
        for (; left <= length && count < 90; left += 40) {
          var x = prev.x + dx * left / length, y = prev.y + dy * left / length;
          if (x > -10 && y > -10 && x < width + 10 && y < height + 10) { marks += '<path transform="translate(' + x.toFixed(1) + ' ' + y.toFixed(1) + ') rotate(' + turn.toFixed(0) + ')" d="M-2.5 -3.4L3.6 0L-2.5 3.4Z"/>'; count += 1; }
        }
        left = Math.max(0, left - length);
      }
      prev = spot;
    });
    if (!marks) return;
    var el = node('go-arrows', '<svg width="' + width + '" height="' + height + '" fill="#fff" aria-hidden="true">' + marks + '</svg>');
    view.arrows = overlay(projection.coordsFromContainerPoint(new kakao.maps.Point(width / 2, height / 2)), el, 3);
  }
  // The phone (before the ride, the stop too) in the middle of what the sheet leaves of the map.
  function moveMap(whole) {
    if (!view || !state.on) return;
    if (!view.follow) return;
    screen.locate.classList.remove('is-free');
    var trip = state.trip, me = state.fixAt && state.lat ? { lat: state.lat, lng: state.lng } : null, target = me, map = view.map;
    if (!riding()) {
      var stop = trip.stops[0];
      if (whole && me) {
        var bounds = new kakao.maps.LatLngBounds();
        bounds.extend(at(me.lat, me.lng));
        bounds.extend(at(stop.lat, stop.lng));
        map.setBounds(bounds, 110 + host.edgeTop(), 60, Math.min(sheetHeight(), heights().half) + 50, 60);
        if (map.getLevel() < 3) map.setLevel(3);
      } else if (whole) map.setLevel(3);
      if (me && !whole) return;
      target = me && map.getLevel() > 3 ? null : stop;
    } else if (whole) map.setLevel(state.phase === 'ride' ? 7 : state.phase === 'next' ? 5 : 3);
    if (!target) return;
    var projection = map.getProjection(), room = window.innerHeight, low = Math.min(sheetHeight(), heights().half);
    var spot = projection.containerPointFromCoords(at(target.lat, target.lng)), middle = (60 + host.edgeTop() + room - low) / 2;
    if (!whole && Math.abs(spot.x - screen.map.clientWidth / 2) < 24 && Math.abs(spot.y - middle) < 24) return;
    var centre = projection.coordsFromContainerPoint(new kakao.maps.Point(spot.x, spot.y + room / 2 - middle));
    if (whole) map.setCenter(centre); else map.panTo(centre);
  }
  function dropMap() {
    if (!view) return;
    view.drawn.forEach(function (item) { item.setMap(null); });
    if (view.me) view.me.setMap(null);
    if (view.arrows) view.arrows.setMap(null);
    view = null;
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
        if (!state.reserved) openScreen();
        render();
      });
      document.body.appendChild(alarmEl);
    }
    var text = byTime ? '위치를 확인하지 못해<br>시간표로 계산해 미리 알려 드려요'
      : [eta != null ? '약 ' + span(minutes(eta)) + ' 남음' : '', state.away != null ? meters(state.away) + ' 앞' : ''].filter(Boolean).join(' · ');
    put(alarmEl, '<span class="go-alarm-bell">' + icon('bell', 40, 2.2) + '</span><div class="go-alarm-small">곧 내려요</div><h1 class="' + (name.length > 14 ? 'is-longer' : name.length > 6 ? 'is-long' : '') + '">' + esc(name) + '</h1><div class="go-alarm-text">' + text + '</div>' +
      (byTime || state.passed < k - 1 ? '' : '<div class="go-alarm-way"><div><i></i>' + esc(trip.stops[k - 1].n) + ' 지남</div><u></u><div class="is-next"><i></i>' + esc(name) + '</div></div>') +
      '<span class="go-alarm-space"></span><button type="button" class="go-alarm-off" data-go="ack">알람 끄기</button><p>끌 때까지 소리와 진동이 이어져요</p>');
    if (fresh) { if (layer) closeLayer(true); host.syncBack(); }
  }
  function renderFloat() {
    var wanted = state.on && !screen && !state.ringing;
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
      floatEl.addEventListener('click', openScreen);
      document.body.appendChild(floatEl);
    }
    put(floatEl, '<i>' + (state.reserved ? icon('bell', 20) : BUS) + '</i><span><b>' + top + '</b><em>' + low + '</em></span>');
  }

  // ── Back ─────────────────────────────────────────────────────────────────────────────────────────
  function closeTop() {
    if (alarmEl) return true;      // it is turned off by its button only
    if (layer) { closeLayer(); return true; }
    if (screen) { if (done) doneClosed(); else closeScreen(); return true; }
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
    '.go-screen,.go-layer,.go-alarm,.go-float,.go-toast{font-family:inherit;letter-spacing:-0.03em;word-break:keep-all;overflow-wrap:anywhere;color:#111827;font-size:15px;line-height:1.35;box-sizing:border-box;-webkit-tap-highlight-color:transparent}',
    '.go-screen *,.go-layer *,.go-alarm *,.go-float *{box-sizing:border-box}',
    '.go-screen button,.go-layer button,.go-alarm button,.go-float{font:inherit;letter-spacing:inherit;color:inherit;cursor:pointer;-webkit-tap-highlight-color:transparent}',
    '.go-screen svg,.go-layer svg,.go-alarm svg,.go-float svg{display:block;flex:0 0 auto}',
    '.go-screen h1,.go-layer h1,.go-alarm h1,.go-screen p,.go-layer p,.go-alarm p{margin:0}',
    '.go-screen{position:fixed;inset:0;z-index:5000;overflow:hidden;background:#fff}',
    '.go-map{position:absolute;inset:0}',
    '.go-round{position:absolute;display:flex;align-items:center;justify-content:center;width:44px;height:44px;padding:0;border:0;border-radius:50%;background:#fff;box-shadow:0 2px 10px rgba(15,23,42,.22);z-index:2}',
    '.go-back{left:12px;top:calc(12px + var(--edge-top,0px))}',
    '.go-locate{right:12px;transition:bottom .25s ease;color:#1428a0}.go-locate.is-free{color:#111827}.is-done .go-locate{display:none}',
    '.go-chip:not([hidden]){position:absolute;left:50%;top:calc(15px + var(--edge-top,0px));transform:translateX(-50%);display:flex;align-items:center;gap:6px;height:38px;padding:0 16px 0 13px;border-radius:19px;background:#1428a0;color:#fff;font-size:14px;font-weight:700;white-space:nowrap;box-shadow:0 2px 10px rgba(15,23,42,.22);z-index:2}',
    '.go-sheet{position:absolute;left:0;right:0;bottom:0;display:flex;flex-direction:column;overflow:hidden;border-radius:20px 20px 0 0;background:#fff;box-shadow:0 -2px 14px rgba(15,23,42,.14);transition:height .25s ease;z-index:3}.go-sheet.is-dragging{transition:none}',
    '.go-grab{flex:0 0 auto;touch-action:none;cursor:grab}',
    '.go-handle{display:block;width:40px;height:4px;margin:10px auto;border-radius:2px;background:#cfd3d9}',
    '.go-status{display:flex;gap:12px;align-items:flex-start;padding:4px 18px 14px}.go-status-text{flex:1;min-width:0}',
    '.go-small{display:flex;flex-wrap:wrap;align-items:center;gap:3px 7px;min-height:22px;color:#4b5563;font-size:14px;font-weight:600}',
    '.go-big{margin-top:2px;overflow-wrap:break-word;font-size:25px;font-weight:900;line-height:1.25}.go-big.is-long{font-size:20px}.go-sub{margin-top:4px;color:#4b5563;font-size:14.5px;line-height:1.45}.go-sub b{color:#111827;font-weight:700}',
    '.go-gps{display:inline-flex;align-items:center;gap:4px;height:22px;padding:0 8px 0 6px;border-radius:11px;background:#eff1fd;color:#1428a0;font-size:12px;white-space:nowrap}',
    '.go-lost{display:inline-flex;align-items:center;gap:5px;color:#9a3412}',
    '.go-settings{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:1px;flex:0 0 auto;width:52px;height:48px;padding:0;border:0;border-radius:12px;background:#f2f4f7}.go-screen .go-settings{font-size:11px;font-weight:600}',
    '.go-status.is-full{margin:4px 12px 8px;padding:14px 14px 16px;border-radius:16px;background:#1428a0;color:#fff}.is-full .go-small{color:#dfe4ff}.is-full .go-gps,.is-full .go-settings{background:#2f43b5;color:#fff}',
    '.go-problem{display:flex;align-items:center;justify-content:space-between;gap:10px;width:calc(100% - 36px);min-height:44px;margin:0 18px 14px;padding:8px 14px;border:0;border-radius:12px;background:#fff1dc;text-align:left}.go-screen .go-problem{color:#8a4600;font-size:14px;font-weight:600}.go-problem span{flex:0 0 auto;text-decoration:underline}',
    '.go-bar{position:relative;height:8px;margin:8px 28px 18px;border-radius:4px;background:#e1e6ed}.is-full~.go-bar{margin-top:20px}.go-bar>i{position:absolute;left:-4px;top:0;height:8px;padding-left:4px;box-sizing:content-box;border-radius:4px;background:#1428a0}',
    '.go-bar u{position:absolute;top:1px;width:6px;height:6px;margin-left:-3px;border-radius:50%;background:#9aa3af}.go-bar u.is-past{background:#8ea0ee}',
    '.go-bar>b{position:absolute;right:-10px;top:-6px;display:flex;align-items:center;justify-content:center;width:20px;height:20px;border-radius:50%;background:#dc2626;color:#fff}',
    '.go-bar>span{position:absolute;top:-8px;display:flex;align-items:center;justify-content:center;width:24px;height:24px;margin-left:-12px;border:2.5px solid #1428a0;border-radius:50%;background:#fff;color:#1428a0}.go-bar>span svg{width:13px;height:13px}',
    '.go-list{position:relative;flex:1 1 auto;min-height:0;margin:0;padding:2px 18px 18px;overflow-y:auto;overscroll-behavior:contain;-webkit-overflow-scrolling:touch;list-style:none;border-top:8px solid #f2f4f7}.is-done .go-list{display:none}',
    '.go-stop,.go-here,.go-after{display:flex;gap:12px;align-items:stretch}',
    '.go-rail{position:relative;display:flex;align-items:center;justify-content:center;flex:0 0 26px}.go-rail::before,.go-rail::after{content:"";position:absolute;left:10px;width:6px;height:50%;background:#1428a0}.go-rail::before{top:0}.go-rail::after{top:50%}',
    '.go-rail>i{position:relative;z-index:1;display:flex;align-items:center;justify-content:center;width:13px;height:13px;border:3px solid #1428a0;border-radius:50%;background:#fff}',
    '.is-past .go-rail::before,.is-past .go-rail::after,.go-here .go-rail::before{background:#c5cbd4}.is-past .go-rail>i{border-color:#aab1bc}.is-first .go-rail::before,.is-last .go-rail::after{display:none}',
    '.is-last .go-rail>i{width:24px;height:24px;border:0;background:#dc2626;color:#fff}.go-here .go-rail>i{width:26px;height:26px;border-width:2.5px;color:#1428a0}.go-here .go-rail svg{width:14px;height:14px}',
    '.go-stop-main{display:flex;flex:1;min-width:0;align-items:center;justify-content:space-between;gap:10px;min-height:45px;padding:6px 0;border-bottom:1px solid #f0f2f5}.go-stop-main>div{min-width:0}.is-last .go-stop-main{min-height:58px;border-bottom:0}',
    '.go-stop-main b{font-size:15px;font-weight:600}.is-past .go-stop-main b{color:#6b7280;font-weight:500}.is-last .go-stop-main b{font-size:16px;font-weight:800}.go-stop-main em{color:#6b7280;font-size:14px;font-style:normal}.go-stop-main p{margin-top:3px;color:#b91c1c;font-size:13.5px;font-weight:600}',
    '.go-list time{flex:0 0 auto;color:#4b5563;font-size:14.5px;font-variant-numeric:tabular-nums}.is-past time{color:#6b7280}',
    '.go-here>div{flex:1;margin:4px 0;padding:8px 12px;border-radius:10px;background:#eff1fd;color:#1428a0;font-size:14px;font-weight:700}',
    '.go-after{align-items:center;min-height:42px}.go-after img{flex:0 0 26px;width:26px;height:26px;object-fit:contain}.go-after>div{flex:1;min-width:0;color:#4b5563;font-size:14.5px}.go-after b{color:#111827;font-weight:700}',
    '.go-foot:not([hidden]){position:absolute;left:0;right:0;bottom:0;display:flex;align-items:center;justify-content:space-between;gap:12px;min-height:calc(51px + var(--sheet-bottom,0px));padding:0 14px var(--sheet-bottom,0px) 20px;background:#fff;border-top:1px solid #eef0f3;box-shadow:0 -2px 10px rgba(15,23,42,.06);z-index:4}',
    '.go-foot>div{min-width:0;color:#1428a0;font-size:13.5px;font-weight:600;line-height:1.3}.go-foot b{display:block;font-size:15px;font-weight:800}.go-foot>div>span{display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}',
    '.go-end{display:flex;align-items:center;flex:0 0 auto;height:50px;padding:0;border:0;background:none}.go-end span{display:flex;align-items:center;height:34px;padding:0 15px;border:1px solid #d5d9df;border-radius:999px;background:#fff;color:#374151;font-size:14px;font-weight:700;white-space:nowrap}',
    '.go-layer{position:fixed;inset:0;z-index:5200;display:flex;background:rgba(0,0,0,.45);animation:go-in .18s ease}.go-layer.is-sheet{align-items:flex-end}.go-layer.is-dialog{align-items:center;justify-content:center;padding:24px}',
    '@keyframes go-in{from{opacity:0}}@keyframes go-up{from{transform:translateY(40px)}}@media (prefers-reduced-motion:reduce){.go-layer,.is-sheet>.go-window{animation:none}}',
    '.go-window{width:100%;max-height:100%;overflow-y:auto;overscroll-behavior:contain;background:#fff;outline:none}.is-sheet>.go-window{max-height:calc(100% - 40px - var(--edge-top,0px));padding:0 20px calc(16px + var(--sheet-bottom,0px));border-radius:20px 20px 0 0;animation:go-up .2s ease}.is-dialog>.go-window{max-width:380px;padding:24px 20px 16px;border-radius:20px;box-shadow:0 12px 40px rgba(0,0,0,.3)}',
    '.go-window h1{font-size:19px;font-weight:800;line-height:1.35}.is-sheet>.go-window>h1{padding-top:8px;font-size:22px}.go-text{color:#4b5563;line-height:1.5}.go-layer .go-text{margin:7px 0 22px}.go-tile+h1,.go-app-icon+h1{margin-top:16px}.go-app-icon{display:block;border-radius:12px}',
    '.go-tile{display:flex;align-items:center;justify-content:center;flex:0 0 auto;width:42px;height:42px;border-radius:12px;background:#eff1fd;color:#1428a0}',
    '.go-intro-row{display:flex;gap:14px;margin-bottom:18px}.go-intro-row b{font-weight:700}.go-intro-row p{margin-top:2px;color:#4b5563;font-size:14px;line-height:1.45}',
    '.go-stack{display:flex;flex-direction:column;gap:6px;margin-top:22px}.go-text+.go-stack{margin-top:0}.go-pair{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}',
    '.go-hint{margin:2px 0;text-align:center;color:#6b7280;font-size:13px}',
    '.go-btn{height:50px;padding:0 16px;border:0;border-radius:12px;white-space:nowrap}.go-screen .go-btn,.go-layer .go-btn{font-size:15.5px;font-weight:700}.go-btn:disabled{opacity:.55}.go-screen .go-btn.is-fill,.go-layer .go-btn.is-fill{background:#1428a0;color:#fff}.go-layer .go-btn.is-line{border:1.5px solid #1428a0;background:#fff;color:#1428a0}.go-btn.is-soft{background:#f2f4f7}.go-layer .go-btn.is-text{height:44px;background:none;color:#4b5563}',
    '.go-layer .go-btn.is-small{flex:0 0 auto;height:44px;padding:0 14px;border:1px solid #c9ced6;border-radius:10px;background:#fff;font-size:14px;font-weight:600}',
    '.go-title{display:flex;align-items:center;justify-content:space-between}.go-x{display:flex;align-items:center;justify-content:center;width:44px;height:44px;margin-right:-10px;padding:0;border:0;background:none}.go-layer .go-x{color:#4b5563}',
    '.go-set{display:flex;align-items:center;gap:12px;min-height:66px;padding:8px 0;border-bottom:1px solid #eef0f3}.go-set:last-child{border-bottom:0}.go-set.is-open{border-bottom:0}.go-set>svg{color:#4b5563}.go-set-text{flex:1;min-width:0}.go-set-text b{display:block;font-size:15.5px;font-weight:600}.go-set-text span{display:block;margin-top:1px;color:#6b7280;font-size:13px}',
    '.go-switch{-webkit-appearance:none;appearance:none;position:relative;flex:0 0 auto;width:50px;height:30px;margin:7px 0;border-radius:15px;background:#c3c8d0;cursor:pointer;transition:background .15s ease}.go-switch::after{content:"";position:absolute;left:3px;top:3px;width:24px;height:24px;border-radius:50%;background:#fff;transition:left .15s ease}.go-switch:checked{background:#1428a0}.go-switch:checked::after{left:23px}',
    '.go-volume{display:flex;align-items:center;gap:12px;height:50px;margin-top:-6px;padding-left:34px;border-bottom:1px solid #eef0f3;color:#4b5563;font-size:13.5px;white-space:nowrap}.go-volume input{flex:1;min-width:0;height:44px;margin:0;accent-color:#1428a0}.go-volume.is-off{opacity:.45}',
    '.go-picks{margin-top:4px}.go-pick{display:flex;align-items:center;justify-content:space-between;gap:10px;width:100%;min-height:50px;padding:8px 12px;border:0;border-bottom:1px solid #f0f2f5;background:#fff;text-align:left}.go-pick em{flex:0 0 auto;color:#4b5563;font-style:normal;font-variant-numeric:tabular-nums}.go-pick.is-on{border-radius:10px;background:#eff1fd}.go-layer .go-pick.is-on{color:#1428a0;font-weight:800}',
    '.go-done{display:flex;gap:14px;align-items:center;padding:12px 2px 0}.go-done h1{font-size:21px}.go-done p{margin-top:2px;color:#4b5563;font-size:14.5px}.go-done-mark{display:flex;align-items:center;justify-content:center;flex:0 0 auto;width:46px;height:46px;border-radius:50%;background:#15803d;color:#fff}.go-done-mark.is-other{background:#6b7280}',
    '.go-screen .go-done,.go-screen .go-done-walk,.go-screen .go-head>.go-stack{margin-left:20px;margin-right:20px}.go-screen .go-done h1{font-weight:800}.go-screen .go-head>.go-stack{padding-bottom:16px}',
    '.go-done-walk{display:flex;gap:12px;align-items:center;margin-top:24px;padding:16px;border-radius:14px;background:#f2f4f7}.go-done-walk b{display:block;font-size:16px;font-weight:700}.go-done-walk span{display:block;margin-top:1px;color:#4b5563;font-size:14px}',
    '.go-alarm{position:fixed;inset:0;z-index:5400;display:flex;flex-direction:column;overflow-y:auto;padding:max(6vh,24px) 24px calc(28px + var(--sheet-bottom,0px));border-top:var(--edge-top,0px) solid #fff;background:#1428a0;color:#fff}',
    '.go-alarm-bell{display:flex;align-items:center;justify-content:center;flex:0 0 auto;width:76px;height:76px;border-radius:50%;background:#fff;color:#1428a0;animation:go-ring 1.2s ease-in-out infinite}@keyframes go-ring{0%,60%,100%{transform:rotate(0)}10%,30%,50%{transform:rotate(-9deg)}20%,40%{transform:rotate(9deg)}}@media (prefers-reduced-motion:reduce){.go-alarm-bell{animation:none}}',
    '.go-alarm-small{margin-top:30px;color:#dfe4ff;font-size:21px;font-weight:600}.go-alarm h1{margin-top:4px;font-size:56px;font-weight:900;line-height:1.15;letter-spacing:-0.05em}.go-alarm h1.is-long{font-size:40px}.go-alarm h1.is-longer{font-size:31px}.go-alarm-text{margin-top:12px;font-size:21px;font-weight:600;line-height:1.4}',
    '.go-alarm-way{margin-top:40px;font-size:16.5px}.go-alarm-way>div{display:flex;align-items:center;gap:14px;color:#c3ccfb}.go-alarm-way i{flex:0 0 auto;width:14px;height:14px;border:3px solid #c3ccfb;border-radius:50%}.go-alarm-way u{display:block;width:4px;height:30px;margin-left:5px;background:#c3ccfb}.go-alarm-way>.is-next{color:#fff;font-weight:800}.go-alarm-way>.is-next i{border:0;background:#fff}',
    '.go-alarm-space{flex:1 0 24px}.go-alarm-off{flex:0 0 auto;height:68px;border:0;border-radius:12px;background:#fff}.go-alarm .go-alarm-off{color:#1428a0;font-size:20px;font-weight:700}.go-alarm>p{margin-top:14px;text-align:center;color:#dfe4ff;font-size:14.5px}',
    '.go-float{position:fixed;left:12px;bottom:calc(var(--safe-bottom,0px) + 146px);z-index:15;display:flex;align-items:center;gap:10px;max-width:calc(100% - 90px);height:56px;padding:0 18px 0 7px;border:2px solid #1428a0;border-radius:28px;background:#fff;text-align:left;box-shadow:0 2px 10px rgba(15,23,42,.22)}',
    '.go-float>i{display:flex;align-items:center;justify-content:center;flex:0 0 auto;width:38px;height:38px;border-radius:50%;background:#1428a0;color:#fff}.go-float>i svg{width:20px;height:20px}.go-float>span{min-width:0;line-height:1.25}.go-float b{display:block;color:#1428a0;font-size:15px;font-weight:800;white-space:nowrap}.go-float em{display:block;overflow:hidden;color:#4b5563;font-size:12.5px;font-style:normal;text-overflow:ellipsis;white-space:nowrap}',
    'body.route-steps-list .go-float{bottom:calc(var(--sheet-bottom,0px) + 14px + var(--ad-reserved-height,0px));z-index:24}body.route-steps-map .go-float{display:none}',
    // The list can be scrolled on until its last button is clear of it.
    'body.route-steps-list:has(>.go-float) .results-list-wrap::after{content:"";display:block;height:70px}',
    '.go-toast{position:fixed;left:16px;right:16px;z-index:5300;padding:13px 16px;border-radius:12px;background:#1f2937;color:#fff;font-size:14.5px;line-height:1.45;opacity:0;visibility:hidden;transition:opacity .2s ease,visibility 0s linear .2s}.go-toast.is-shown{opacity:1;visibility:visible;transition:opacity .2s ease}',
    '.go-mark{position:relative;pointer-events:none}.go-mark i{display:flex;align-items:center;justify-content:center;width:12px;height:12px;border:3px solid #1428a0;border-radius:50%;background:#fff}.go-mark.is-last i{width:28px;height:28px;border:2.5px solid #fff;background:#dc2626;color:#fff;box-shadow:0 1px 5px rgba(0,0,0,.35)}.go-mark.is-first{height:0;width:38px}.go-mark.is-first img{position:absolute;left:0;bottom:0}',
    '.go-mark span{position:absolute;left:50%;top:calc(100% + 3px);transform:translateX(-50%);color:#1428a0;font-size:13px;font-weight:800;letter-spacing:-0.03em;white-space:nowrap;text-shadow:0 0 2px #fff,0 0 2px #fff,0 0 3px #fff,0 0 4px #fff}.is-far .go-mark:not(.is-first,.is-last) span{display:none}',
    '.go-pin,.go-arrows{pointer-events:none}.go-pin img{display:block}.go-arrows svg{display:block}',
    '.go-me{position:relative;width:20px;height:20px;pointer-events:none}.go-me::before{content:"";position:absolute;inset:-16px;border-radius:50%;background:#1a73e8;opacity:.2}.go-me i{position:absolute;inset:0;border:3px solid #fff;border-radius:50%;background:#1a73e8;box-shadow:0 1px 5px rgba(0,0,0,.4)}.go-me.is-lost::before,.go-me.is-lost i{background:#6b7280}'
  ].join('\n');
  document.head.appendChild(style);

  window.__sgGetoff = {
    press: press,
    // What is on, for the buttons of the page: { id, reserved } or null.
    current: function () { return state.on ? { id: state.trip.id, reserved: !!state.reserved, date: day(state.trip.dep), depText: state.trip.depText, remind: day(state.trip.dep) + ' ' + spoken(state.trip.dep - REMIND_SEC) } : null; },
    depth: function () { return (alarmEl ? 1 : 0) + (layer ? 1 : 0) + (screen ? 1 : 0); }
  };
  window.ShuttleGoNativeGetoff = { onState: receive };
  if (host.first) receive(host.first);
  else if (host.inApp()) call('state');
})();
