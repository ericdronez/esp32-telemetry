/* Eclipse Paho MQTT-JS (Lightweight WebSocket Client Wrapper for EMQX Cloud) */
(function(global) {
  function MQTTClient(host, port, path, clientId) {
    if (typeof path === 'string' && !clientId) {
      clientId = path;
      path = '/mqtt';
    }
    this.host = host;
    this.port = port;
    this.path = path || '/mqtt';
    this.clientId = clientId || ('web_' + Math.random().toString(16).substr(2, 8));
    this.ws = null;
    this.onConnectionLost = null;
    this.onMessageArrived = null;
    this._keepAliveTimer = null;
    this._packetId = 1;
  }

  function encodeString(str) {
    const encoder = new TextEncoder();
    const bytes = encoder.encode(str);
    const out = new Uint8Array(2 + bytes.length);
    out[0] = (bytes.length >> 8) & 0xff;
    out[1] = bytes.length & 0xff;
    out.set(bytes, 2);
    return out;
  }

  function encodeRemainingLength(len) {
    const bytes = [];
    do {
      let digit = len % 128;
      len = Math.floor(len / 128);
      if (len > 0) digit |= 0x80;
      bytes.push(digit);
    } while (len > 0);
    return new Uint8Array(bytes);
  }

  function concatBuffers(arrays) {
    let total = 0;
    for (const a of arrays) total += a.length;
    const res = new Uint8Array(total);
    let offset = 0;
    for (const a of arrays) {
      res.set(a, offset);
      offset += a.length;
    }
    return res;
  }

  MQTTClient.prototype.connect = function(options) {
    options = options || {};
    const proto = options.useSSL ? 'wss' : 'ws';
    const url = `${proto}://${this.host}:${this.port}${this.path}`;
    const keepAlive = options.keepAliveInterval || 30;
    const self = this;

    try {
      this.ws = new WebSocket(url, ['mqtt']);
      this.ws.binaryType = 'arraybuffer';
    } catch (e) {
      if (options.onFailure) options.onFailure({ errorMessage: e.message });
      return;
    }

    const timeoutTimer = setTimeout(() => {
      if (self.ws && self.ws.readyState !== WebSocket.OPEN) {
        self.ws.close();
        if (options.onFailure) options.onFailure({ errorMessage: 'Sambungan tamat masa (Timeout)' });
      }
    }, (options.timeout || 8) * 1000);

    this.ws.onopen = function() {
      const protocolName = encodeString('MQTT');
      const protocolLevel = new Uint8Array([4]);
      let connectFlags = 0x02;
      if (options.userName) connectFlags |= 0x80;
      if (options.password) connectFlags |= 0x40;
      const flagsByte = new Uint8Array([connectFlags]);
      const keepAliveBytes = new Uint8Array([(keepAlive >> 8) & 0xff, keepAlive & 0xff]);

      const parts = [protocolName, protocolLevel, flagsByte, keepAliveBytes, encodeString(self.clientId)];
      if (options.userName) parts.push(encodeString(options.userName));
      if (options.password) parts.push(encodeString(options.password));

      const payload = concatBuffers(parts);
      const header = concatBuffers([new Uint8Array([0x10]), encodeRemainingLength(payload.length)]);
      self.ws.send(concatBuffers([header, payload]));
    };

    this.ws.onmessage = function(evt) {
      const buf = new Uint8Array(evt.data);
      let idx = 0;
      while (idx < buf.length) {
        const packetType = buf[idx] >> 4;
        idx++;
        let multiplier = 1;
        let remainingLength = 0;
        let digit;
        do {
          digit = buf[idx++];
          remainingLength += (digit & 127) * multiplier;
          multiplier *= 128;
        } while ((digit & 128) !== 0);

        const body = buf.slice(idx, idx + remainingLength);
        idx += remainingLength;

        if (packetType === 2) {
          clearTimeout(timeoutTimer);
          const returnCode = body[1];
          if (returnCode === 0) {
            self._keepAliveTimer = setInterval(() => {
              if (self.ws && self.ws.readyState === WebSocket.OPEN) {
                self.ws.send(new Uint8Array([0xc0, 0x00]));
              }
            }, keepAlive * 1000);
            if (options.onSuccess) options.onSuccess();
          } else {
            const reasons = { 1: 'Protokol salah', 2: 'Client ID ditolak', 3: 'Pelayan tidak tersedia', 4: 'Username/Password salah', 5: 'Tidak dibenarkan (Not Authorized)' };
            if (options.onFailure) options.onFailure({ errorMessage: reasons[returnCode] || ('Kod ralat: ' + returnCode) });
          }
        } else if (packetType === 3) {
          const qos = (buf[idx - remainingLength - 2] >> 1) & 0x03;
          const topicLen = (body[0] << 8) | body[1];
          const decoder = new TextDecoder();
          const topic = decoder.decode(body.slice(2, 2 + topicLen));
          let payloadOffset = 2 + topicLen;
          if (qos > 0) payloadOffset += 2;
          const payloadStr = decoder.decode(body.slice(payloadOffset));
          if (self.onMessageArrived) {
            self.onMessageArrived({ destinationName: topic, payloadString: payloadStr });
          }
        }
      }
    };

    this.ws.onerror = function() {
      clearTimeout(timeoutTimer);
      if (options.onFailure) options.onFailure({ errorMessage: 'Ralat WebSocket SSL (Semak URL/Port 8084)' });
    };

    this.ws.onclose = function() {
      clearTimeout(timeoutTimer);
      if (self._keepAliveTimer) clearInterval(self._keepAliveTimer);
      if (self.onConnectionLost) self.onConnectionLost({ errorMessage: 'Sambungan terputus' });
    };
  };

  MQTTClient.prototype.subscribe = function(topic) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    const pid = this._packetId++;
    const pidBytes = new Uint8Array([(pid >> 8) & 0xff, pid & 0xff]);
    const topicBytes = encodeString(topic);
    const qosByte = new Uint8Array([0x00]);
    const payload = concatBuffers([pidBytes, topicBytes, qosByte]);
    const header = concatBuffers([new Uint8Array([0x82]), encodeRemainingLength(payload.length)]);
    this.ws.send(concatBuffers([header, payload]));
  };

  global.Paho = {
    Client: MQTTClient,
    MQTT: { Client: MQTTClient }
  };
})(window);
