/*
 * Lightweight MQTT 3.1.1 WebSocket client adapter.
 * Exposes the small mqtt.js-compatible API used by index.html:
 * mqtt.connect(url, options), client.on(), subscribe(), publish(), end().
 * QoS 0 only. Uses WSS for browser-to-EMQX Cloud connections.
 */
(function (global) {
  'use strict';

  function utf8(str) { return new TextEncoder().encode(String(str)); }
  function encodeString(str) {
    const b = utf8(str), out = new Uint8Array(b.length + 2);
    out[0] = (b.length >> 8) & 255; out[1] = b.length & 255; out.set(b, 2);
    return out;
  }
  function remainingLength(len) {
    const out = [];
    do { let d = len % 128; len = Math.floor(len / 128); if (len) d |= 128; out.push(d); } while (len);
    return new Uint8Array(out);
  }
  function join(parts) {
    const size = parts.reduce((n, p) => n + p.length, 0), out = new Uint8Array(size);
    let offset = 0; parts.forEach(p => { out.set(p, offset); offset += p.length; }); return out;
  }
  function packet(header, body) { return join([new Uint8Array([header]), remainingLength(body.length), body]); }

  function Client(url, options) {
    this.url = url; this.options = options || {}; this.connected = false;
    this.ws = null; this.handlers = {}; this.reconnectTimer = null; this.keepAliveTimer = null;
    this.closedByUser = false; this.packetId = 1; this.subscriptions = new Set();
  }
  Client.prototype.on = function (name, fn) { (this.handlers[name] ||= []).push(fn); return this; };
  Client.prototype.emit = function (name) {
    const args = Array.prototype.slice.call(arguments, 1);
    (this.handlers[name] || []).forEach(fn => { try { fn.apply(null, args); } catch (e) { console.error(e); } });
  };
  Client.prototype._urlParts = function () {
    const u = new URL(this.url);
    if (u.protocol !== 'wss:' && u.protocol !== 'ws:') throw new Error('Broker mesti menggunakan ws:// atau wss://');
    return { protocol: u.protocol, host: u.hostname, port: u.port || (u.protocol === 'wss:' ? '443' : '80'), path: u.pathname || '/mqtt' };
  };
  Client.prototype._connect = function () {
    if (this.closedByUser) return;
    let parts;
    try { parts = this._urlParts(); } catch (e) { this.emit('error', e); return; }
    try { this.ws = new WebSocket(parts.protocol + '//' + parts.host + ':' + parts.port + parts.path, ['mqtt']); }
    catch (e) { this.emit('error', e); this._scheduleReconnect(); return; }
    this.ws.binaryType = 'arraybuffer';
    const self = this;
    this.ws.onopen = function () {
      const o = self.options, user = o.username || '', pass = o.password || '';
      let flags = 0x02; if (user) flags |= 0x80; if (pass) flags |= 0x40;
      const keep = o.keepalive || 30;
      const body = [encodeString('MQTT'), new Uint8Array([4, flags, (keep >> 8) & 255, keep & 255]), encodeString(o.clientId || ('xiao_web_' + Math.random().toString(16).slice(2, 10)))];
      if (user) body.push(encodeString(user)); if (pass) body.push(encodeString(pass));
      self.ws.send(packet(0x10, join(body)));
    };
    this.ws.onmessage = function (event) { self._handlePackets(new Uint8Array(event.data)); };
    this.ws.onerror = function () { self.emit('error', new Error('WebSocket MQTT gagal. Semak URL WSS, port dan akses broker.')); };
    this.ws.onclose = function () {
      self.connected = false; clearInterval(self.keepAliveTimer); self.emit('offline');
      if (!self.closedByUser) self._scheduleReconnect();
    };
  };
  Client.prototype._scheduleReconnect = function () {
    const delay = Number(this.options.reconnectPeriod ?? 5000);
    if (delay <= 0 || this.closedByUser || this.reconnectTimer) return;
    const self = this; this.reconnectTimer = setTimeout(function () { self.reconnectTimer = null; self._connect(); }, delay);
  };
  Client.prototype._handlePackets = function (buf) {
    let i = 0;
    while (i < buf.length) {
      const header = buf[i++], type = header >> 4; let multiplier = 1, len = 0, digit;
      do { if (i >= buf.length) return; digit = buf[i++]; len += (digit & 127) * multiplier; multiplier *= 128; } while (digit & 128);
      if (i + len > buf.length) return;
      const body = buf.slice(i, i + len); i += len;
      if (type === 2) {
        if (body.length < 2 || body[1] !== 0) { this.emit('error', new Error('MQTT CONNACK ditolak, kod ' + (body[1] ?? '?'))); this.end(true); return; }
        this.connected = true; const self = this;
        this.emit('connect'); this.subscriptions.forEach(t => self.subscribe(t));
        clearInterval(this.keepAliveTimer);
        this.keepAliveTimer = setInterval(function () { if (self.ws && self.ws.readyState === WebSocket.OPEN) self.ws.send(new Uint8Array([0xC0, 0])); }, (Number(this.options.keepalive || 30) * 1000));
      } else if (type === 3) {
        if (body.length < 2) continue;
        const topicLen = (body[0] << 8) | body[1];
        const topic = new TextDecoder().decode(body.slice(2, 2 + topicLen));
        const qos = (header >> 1) & 3, offset = 2 + topicLen + (qos > 0 ? 2 : 0);
        const payload = new TextDecoder().decode(body.slice(offset));
        this.emit('message', topic, { toString: () => payload, length: body.length - offset });
      }
    }
  };
  Client.prototype.subscribe = function (topic) {
    this.subscriptions.add(topic); if (!this.connected || !this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    const id = this.packetId++, body = join([new Uint8Array([(id >> 8) & 255, id & 255]), encodeString(topic), new Uint8Array([0])]);
    this.ws.send(packet(0x82, body));
  };
  Client.prototype.publish = function (topic, payload) {
    if (!this.connected || !this.ws || this.ws.readyState !== WebSocket.OPEN) return false;
    const body = join([encodeString(topic), utf8(payload)]); this.ws.send(packet(0x30, body)); return true;
  };
  Client.prototype.end = function (force) {
    this.closedByUser = true; clearTimeout(this.reconnectTimer); clearInterval(this.keepAliveTimer);
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      if (!force) this.ws.send(new Uint8Array([0xE0, 0])); this.ws.close();
    }
    this.connected = false;
  };

  global.Paho = { Client: Client, MQTT: { Client: Client } };
  global.mqtt = {
    connect: function (url, options) { const c = new Client(url, options || {}); c._connect(); return c; }
  };
})(window);
