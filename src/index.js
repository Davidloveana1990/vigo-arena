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

// ====== BATAS TAHAP 2 CF: TEMPEL TAHAP 3 DI BAWAH BARIS INI ======
