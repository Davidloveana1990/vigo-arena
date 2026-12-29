import { DurableObject } from 'cloudflare:workers';

var CORS_H = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, PUT, DELETE, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type'
};

function jsonRes(obj, status) {
  return new Response(JSON.stringify(obj), {
    status: status || 200,
    headers: Object.assign({ 'Content-Type': 'application/json' }, CORS_H)
  });
}

function cleanId(s) {
  return String(s || '').trim().toUpperCase().replace(/[^A-Z0-9_-]/g, '').slice(0, 32);
}

export default {
  async fetch(request, env) {
    if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS_H });
    var url = new URL(request.url);
    var path = url.pathname.replace(/\/+$/, '') || '/';

    if (path === '/' && request.method === 'GET') {
      return jsonRes({ ok: true, service: 'vigo-arena-do', serverNow: Date.now() });
    }

    var lobbyStub = env.LOBBY_DO.get(env.LOBBY_DO.idFromName('GLOBAL_LOBBY'));

    if (path === '/api/rooms' || path === '/ws/lobby') {
      return lobbyStub.fetch(request);
    }

    if (path === '/api/room/create' && request.method === 'POST') {
      var body = await request.json().catch(function() { return null; });
      if (!body || !Array.isArray(body.questions) || !body.questions.length) {
        return jsonRes({ ok: false, error: 'Questions wajib diisi' }, 400);
      }
      var roomId = cleanId(body.roomId) || ('BT-' + String(1000 + Math.floor(Math.random() * 9000)));
      body.roomId = roomId;
      var roomStub = env.ROOM_DO.get(env.ROOM_DO.idFromName(roomId));
      var initResp = await roomStub.fetch('https://do.internal/init', {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body)
      });
      var initData = await initResp.json();
      if (initData && initData.ok && initData.summary) {
        await lobbyStub.fetch('https://do.internal/reg-room', {
          method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(initData.summary)
        });
      }
      return jsonRes(initData, initResp.status);
    }

    var mWs = path.match(/^\/ws\/room\/([A-Za-z0-9_-]+)$/);
    if (mWs) {
      var rIdWs = cleanId(mWs[1]);
      return env.ROOM_DO.get(env.ROOM_DO.idFromName(rIdWs)).fetch(request);
    }

    var mApi = path.match(/^\/api\/room\/([A-Za-z0-9_-]+)$/);
    if (mApi) {
      var rIdApi = cleanId(mApi[1]);
      var rStub = env.ROOM_DO.get(env.ROOM_DO.idFromName(rIdApi));
      if (request.method === 'DELETE') {
        await rStub.fetch('https://do.internal/close', { method: 'DELETE' });
        await lobbyStub.fetch('https://do.internal/unreg-room?roomId=' + encodeURIComponent(rIdApi), { method: 'DELETE' });
        return jsonRes({ ok: true, deleted: rIdApi });
      }
      return rStub.fetch(request);
    }

    return jsonRes({ ok: false, error: 'Not Found' }, 404);
  }
};

/* =========================================================================
   1. LOBBY MATCHER & LIVE ROOM REGISTRY (RADAR 0ms LIVE ARENA TV + MATCHING)
   ========================================================================= */
export class LobbyMatcherDO extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.rooms = null;
    this.queues = {};
  }

  async ensureRooms() {
    if (!this.rooms) this.rooms = (await this.ctx.storage.get('rooms')) || {};
    var now = Date.now(), changed = false;
    Object.keys(this.rooms).forEach(function(k) {
      var rm = this.rooms[k];
      if (!rm || (rm.status !== 'playing' && now - (rm.ts || 0) > 4 * 3600000)) {
        delete this.rooms[k]; changed = true;
      }
    }, this);
    if (changed) await this.ctx.storage.put('rooms', this.rooms);
    return this.rooms;
  }

  broadcastLobby(payload) {
    var txt = JSON.stringify(payload);
    this.ctx.getWebSockets().forEach(function(ws) {
      try { ws.send(txt); } catch (e) {}
    });
  }

  async fetch(request) {
    var url = new URL(request.url);
    var p = url.pathname;
    await this.ensureRooms();

    if (request.headers.get('Upgrade') === 'websocket') {
      var pair = new WebSocketPair();
      var client = pair[0], server = pair[1];
      this.ctx.acceptWebSocket(server);
      server.serializeAttachment({ role: url.searchParams.get('role') || 'viewer', vid: url.searchParams.get('vid') || '' });
      try { server.send(JSON.stringify({ type: 'ROOMS_UPDATE', rooms: this.rooms, serverNow: Date.now() })); } catch (e) {}
      return new Response(null, { status: 101, webSocket: client });
    }

    if (p === '/reg-room' && request.method === 'POST') {
      var sm = await request.json().catch(function() { return null; });
      if (sm && sm.roomId) {
        this.rooms[sm.roomId] = Object.assign({}, sm, { ts: Date.now() });
        await this.ctx.storage.put('rooms', this.rooms);
        this.broadcastLobby({ type: 'ROOMS_UPDATE', rooms: this.rooms, serverNow: Date.now() });
      }
      return jsonRes({ ok: true });
    }

    if (p === '/unreg-room') {
      var delId = cleanId(url.searchParams.get('roomId'));
      if (delId && this.rooms[delId]) {
        delete this.rooms[delId];
        await this.ctx.storage.put('rooms', this.rooms);
        this.broadcastLobby({ type: 'ROOMS_UPDATE', rooms: this.rooms, serverNow: Date.now() });
      }
      return jsonRes({ ok: true });
    }

    return jsonRes({ ok: true, rooms: this.rooms, serverNow: Date.now() });
  }

  async webSocketMessage(ws, message) {
    var msg = null;
    try { msg = JSON.parse(String(message)); } catch (e) { return; }
    if (!msg || !msg.type) return;

    if (msg.type === 'PING') {
      try { ws.send(JSON.stringify({ type: 'PONG', serverNow: Date.now() })); } catch (e) {}
      return;
    }

    if (msg.type === 'FIND_DUEL' && msg.vid) {
      var divKey = String(msg.divKey || 'div_1_5');
      var q = this.queues[divKey] || [];
      var now = Date.now();
      q = q.filter(function(item) { return item.vid !== msg.vid && (now - item.ts < 25000); });
      if (q.length > 0) {
        var opp = q.shift();
        this.queues[divKey] = q;
        var mid = 'DM-' + String(10000 + Math.floor(Math.random() * 89999));
        var payload = {
          roomId: mid, roomType: 'dom', hostId: opp.vid, hostName: opp.name,
          timePerQ: msg.timePerQ || 20, sourceLabel: '🥊 Duel 1v1 (' + divKey + ')',
          questions: msg.questions || opp.questions || [],
          p1: opp.hero || { vigoId: opp.vid, name: opp.name },
          p2: msg.hero || { vigoId: msg.vid, name: msg.name }
        };
        var rStub = this.env.ROOM_DO.get(this.env.ROOM_DO.idFromName(mid));
        await rStub.fetch('https://do.internal/init', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) });
        var foundP1 = JSON.stringify({ type: 'MATCH_FOUND', roomId: mid, slot: 'p1', enemy: payload.p2, questions: payload.questions, timePerQ: payload.timePerQ, serverNow: Date.now() });
        var foundP2 = JSON.stringify({ type: 'MATCH_FOUND', roomId: mid, slot: 'p2', enemy: payload.p1, questions: payload.questions, timePerQ: payload.timePerQ, serverNow: Date.now() });
        try { opp.ws.send(foundP1); } catch (e) {}
        try { ws.send(foundP2); } catch (e) {}
      } else {
        q.push({ vid: msg.vid, name: msg.name || 'Pemain', hero: msg.hero || null, questions: msg.questions || [], ws: ws, ts: now });
        this.queues[divKey] = q;
        try { ws.send(JSON.stringify({ type: 'QUEUED', divKey: divKey })); } catch (e) {}
      }
    }

    if (msg.type === 'CANCEL_DUEL' && msg.vid) {
      Object.keys(this.queues).forEach(function(dk) {
        this.queues[dk] = (this.queues[dk] || []).filter(function(it) { return it.vid !== msg.vid; });
      }, this);
    }
  }

  webSocketClose(ws) {
    Object.keys(this.queues).forEach(function(dk) {
      this.queues[dk] = (this.queues[dk] || []).filter(function(it) { return it.ws !== ws; });
    }, this);
  }
}

/* =========================================================================
   2. MATCH ROOM DURABLE OBJECT (1 ROOM = 1 SERVER WASIT AUTHORITATIVE)
   ========================================================================= */
function normSrv(s) {
  return String(s || '').toLowerCase().replace(/[^a-z0-9\s]/g, ' ').replace(/\s+/g, ' ').trim();
}
function matchIsianSrv(ans, keyText) {
  var a = normSrv(ans); if (!a || !keyText) return false;
  var parts = String(keyText).split(/,|\batau\b|\//i);
  for (var i = 0; i < parts.length; i++) {
    var v = normSrv(parts[i]);
    if (v && (a === v || a.indexOf(v) >= 0 || (v.length >= 4 && v.indexOf(a) >= 0))) return true;
  }
  return false;
}

export class MatchRoomDO extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.state = null;
  }

  async loadState() {
    if (!this.state) this.state = (await this.ctx.storage.get('state')) || null;
    return this.state;
  }

  async saveAndBroadcast(notifyLobby) {
    if (!this.state) return;
    this.state.updatedAt = Date.now();
    await this.ctx.storage.put('state', this.state);
    var txt = JSON.stringify({ type: 'STATE', state: this.state, serverNow: Date.now() });
    this.ctx.getWebSockets().forEach(function(ws) {
      try { ws.send(txt); } catch (e) {}
    });
    if (notifyLobby) this.syncSummaryToLobby();
  }

  buildSummary() {
    var d = this.state; if (!d) return null;
    var regus = Object.values(d.regus || {}).filter(Boolean);
    return {
      roomId: d.roomId, roomType: d.roomType || 'regu', status: d.status || 'waiting',
      hostName: d.hostName || '-', sourceLabel: d.sourceLabel || ('Room ' + d.roomId),
      qIndex: Number(d.qIndex) || 0, totalQ: (d.questions || []).length,
      timePerQ: Number(d.timePerQ) || 20, reguCount: regus.length,
      p1_name: (d.p1 && d.p1.name) || d.p1_name || '', p2_name: (d.p2 && d.p2.name) || d.p2_name || '',
      p1_score: Number(d.p1_score || 0), p2_score: Number(d.p2_score || 0),
      summary: regus.slice(0, 4).map(function(rg) { return rg.name + ' (' + (Number(rg.score) || 0) + ')'; }).join(' • '),
      ts: Date.now()
    };
  }

  syncSummaryToLobby() {
    var sm = this.buildSummary(); if (!sm) return;
    try {
      var lobby = this.env.LOBBY_DO.get(this.env.LOBBY_DO.idFromName('GLOBAL_LOBBY'));
      lobby.fetch('https://do.internal/reg-room', {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(sm)
      }).catch(function() {});
    } catch (e) {}
  }

  async fetch(request) {
    var url = new URL(request.url);
    var p = url.pathname;
    await this.loadState();

    if (p === '/init' && request.method === 'POST') {
      var body = await request.json();
      var rType = body.roomType || 'regu';
      this.state = {
        roomId: body.roomId, roomType: rType,
        hostId: body.hostId || '', hostName: body.hostName || 'Host',
        status: rType === 'dom' ? 'playing' : 'waiting',
        roundSession: 1, qIndex: 0, qStartTs: rType === 'dom' ? Date.now() : 0,
        timePerQ: Math.max(5, Number(body.timePerQ) || 20),
        sourceLabel: body.sourceLabel || ('Room ' + body.roomId),
        questions: Array.isArray(body.questions) ? body.questions : [],
        regus: body.regus || {}, locks: {},
        p1: body.p1 || null, p2: body.p2 || null, p1_score: 0, p2_score: 0, rounds: {},
        alarmAction: '', createdAt: Date.now()
      };
      await this.ctx.storage.deleteAlarm();
      await this.saveAndBroadcast(false);
      return jsonRes({ ok: true, roomId: this.state.roomId, state: this.state, summary: this.buildSummary() });
    }

    if (p === '/close' && request.method === 'DELETE') {
      await this.ctx.storage.deleteAlarm();
      await this.ctx.storage.deleteAll();
      this.state = null;
      this.ctx.getWebSockets().forEach(function(ws) { try { ws.close(1000, 'Room closed'); } catch (e) {} });
      return jsonRes({ ok: true });
    }

    if (request.headers.get('Upgrade') === 'websocket') {
      var pair = new WebSocketPair();
      var client = pair[0], server = pair[1];
      this.ctx.acceptWebSocket(server);
      server.serializeAttachment({
        role: url.searchParams.get('role') || 'player',
        vid: url.searchParams.get('vid') || '',
        reguId: url.searchParams.get('reguId') || ''
      });
      if (this.state) {
        try { server.send(JSON.stringify({ type: 'STATE', state: this.state, serverNow: Date.now() })); } catch (e) {}
      } else {
        try { server.send(JSON.stringify({ type: 'ROOM_NOT_FOUND', roomId: url.pathname.split('/').pop() })); } catch (e) {}
      }
      return new Response(null, { status: 101, webSocket: client });
    }

    if (!this.state) return jsonRes({ ok: false, error: 'Room tidak ditemukan' }, 404);
    return jsonRes({ ok: true, state: this.state, serverNow: Date.now() });
  }

  async alarm() {
    var st = await this.loadState();
    if (!st || st.status !== 'playing') return;
    var qIdx = Number(st.qIndex) || 0;

    if (st.alarmAction === 'timeout') {
      if (!st.locks[qIdx]) {
        st.locks[qIdx] = { type: 'timeout', ts: Date.now() };
        st.alarmAction = 'next_q';
        await this.ctx.storage.setAlarm(Date.now() + 2400);
        await this.saveAndBroadcast(false);
      }
      return;
    }

    if (st.alarmAction === 'next_q') {
      if (qIdx + 1 >= (st.questions || []).length) {
        st.status = 'finished';
        st.alarmAction = '';
        await this.saveAndBroadcast(true);
      } else {
        st.qIndex = qIdx + 1;
        st.qStartTs = Date.now();
        st.alarmAction = 'timeout';
        await this.ctx.storage.setAlarm(Date.now() + (st.timePerQ * 1000));
        await this.saveAndBroadcast(true);
      }
    }
  }

  async webSocketMessage(ws, message) {
    var msg = null;
    try { msg = JSON.parse(String(message)); } catch (e) { return; }
    if (!msg || !msg.type) return;
    if (msg.type === 'PING') {
      try { ws.send(JSON.stringify({ type: 'PONG', serverNow: Date.now() })); } catch (e) {}
      return;
    }

    var st = await this.loadState();
    if (!st) return;

    if (msg.type === 'JOIN_REGU' && msg.regu && msg.regu.reguId) {
      var rg = msg.regu;
      if (!st.regus[rg.reguId]) {
        st.regus[rg.reguId] = {
          reguId: rg.reguId, name: rg.name || 'Regu', color: rg.color || 'blue',
          members: rg.members || [], score: 0, correctCount: 0, wrongCount: 0, joinedAt: Date.now()
        };
      } else if (Array.isArray(rg.members) && rg.members.length) {
        st.regus[rg.reguId].members = rg.members;
      }
      await this.saveAndBroadcast(true);
      return;
    }

    if (msg.type === 'LEAVE_REGU' && msg.reguId && st.status === 'waiting') {
      delete st.regus[msg.reguId];
      await this.saveAndBroadcast(true);
      return;
    }

    if ((msg.type === 'START_MATCH' || msg.type === 'RESTART_MATCH') && msg.vid === st.hostId) {
      if (msg.type === 'RESTART_MATCH') {
        st.roundSession = (Number(st.roundSession) || 1) + 1;
        Object.keys(st.regus || {}).forEach(function(rid) {
          st.regus[rid].score = 0; st.regus[rid].correctCount = 0; st.regus[rid].wrongCount = 0;
        });
        st.questions = st.questions.slice().sort(function() { return Math.random() - 0.5; });
      }
      st.status = 'playing'; st.qIndex = 0; st.qStartTs = Date.now(); st.locks = {};
      st.alarmAction = 'timeout';
      await this.ctx.storage.setAlarm(Date.now() + (st.timePerQ * 1000));
      await this.saveAndBroadcast(true);
      return;
    }

    if (msg.type === 'ANSWER' && st.status === 'playing' && msg.reguId && st.regus[msg.reguId]) {
      var qIdx = Number(st.qIndex) || 0;
      if (st.locks[qIdx]) return; // SUDAH DIKUNCI REGU LEBIH CEPAT (ATOMIC 1ms!)
      var qItem = st.questions[qIdx]; if (!qItem) return;
      var qType = qItem.qType || 'PG';
      var regu = st.regus[msg.reguId];

      var autoGradable = (qType === 'PG' && Number(qItem.ans) >= 0) || (qType === 'ISIAN' && !!qItem.keyText);
      if (!autoGradable) {
        st.locks[qIdx] = { type: 'pending_judge', reguId: regu.reguId, reguName: regu.name, optIdx: Number(msg.optIdx), answerText: String(msg.answerText || '(Lisan)'), ts: Date.now() };
        st.alarmAction = '';
        await this.ctx.storage.deleteAlarm();
        await this.saveAndBroadcast(false);
        return;
      }

      var isCorrect = qType === 'PG' ? (Number(msg.optIdx) === Number(qItem.ans)) : matchIsianSrv(msg.answerText, qItem.keyText);
      var delta = isCorrect ? 100 : -100;
      regu.score = (Number(regu.score) || 0) + delta;
      if (isCorrect) regu.correctCount = (Number(regu.correctCount) || 0) + 1;
      else regu.wrongCount = (Number(regu.wrongCount) || 0) + 1;

      st.locks[qIdx] = { type: 'answer', reguId: regu.reguId, reguName: regu.name, optIdx: Number(msg.optIdx), answerText: String(msg.answerText || ''), isCorrect: isCorrect, delta: delta, ts: Date.now() };
      st.alarmAction = 'next_q';
      await this.ctx.storage.setAlarm(Date.now() + 2800);
      await this.saveAndBroadcast(true);
      return;
    }

    if (msg.type === 'JUDGE' && msg.vid === st.hostId && st.status === 'playing') {
      var jIdx = Number(st.qIndex) || 0, curLk = st.locks[jIdx];
      if (!curLk || curLk.type !== 'pending_judge') return;
      var ok = !!msg.isCorrect, dlt = ok ? 100 : -100;
      var tgtRg = st.regus[curLk.reguId];
      if (tgtRg) {
        tgtRg.score = (Number(tgtRg.score) || 0) + dlt;
        if (ok) tgtRg.correctCount = (Number(tgtRg.correctCount) || 0) + 1;
        else tgtRg.wrongCount = (Number(tgtRg.wrongCount) || 0) + 1;
      }
      st.locks[jIdx] = { type: 'answer', reguId: curLk.reguId, reguName: curLk.reguName, optIdx: curLk.optIdx, answerText: curLk.answerText, isCorrect: ok, delta: dlt, ts: Date.now() };
      st.alarmAction = 'next_q';
      await this.ctx.storage.setAlarm(Date.now() + 2800);
      await this.saveAndBroadcast(true);
      return;
    }

    if (msg.type === 'DOM_ANSWER' && st.roomType === 'dom' && msg.slot && msg.rec) {
      var di = Number(msg.qIdx) || 0;
      st.rounds[di] = st.rounds[di] || {};
      st.rounds[di][msg.slot] = msg.rec;
      var s1 = 0, s2 = 0, doneBoth = 0;
      for (var k = 0; k < (st.questions || []).length; k++) {
        var rd = st.rounds[k];
        if (rd && rd.p1 && rd.p1.done) s1 += Number(rd.p1.gain || 0);
        if (rd && rd.p2 && rd.p2.done) s2 += Number(rd.p2.gain || 0);
        if (rd && rd.p1 && rd.p1.done && rd.p2 && rd.p2.done) doneBoth++;
      }
      st.p1_score = s1; st.p2_score = s2;
      if (doneBoth >= (st.questions || []).length) st.status = 'finished';
      await this.saveAndBroadcast(true);
    }
  }

  webSocketClose() {}
}
