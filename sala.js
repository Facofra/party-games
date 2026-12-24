/* Conexión compartida por los juegos.
   Los celus no se conectan entre sí: mandan mensajes cifrados por servidores públicos gratuitos (MQTT sobre WebSocket).
   Se usan varios a la vez, así alcanza con que ande uno. Necesita mqtt.min.js cargado antes. */
(() => {
  const SERVERS = window.PISTA_SERVERS || ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt', 'wss://mqtt.eclipseprojects.io:443/mqtt', 'wss://public:public@public.cloud.shiftr.io:443', 'wss://test.mosquitto.org:8081/mqtt'];
  const hex = b => Array.from(new Uint8Array(b), x => x.toString(16).padStart(2, '0')).join('');
  const uid = () => hex(crypto.getRandomValues(new Uint8Array(8)));
  const ID = uid();

  // o: {code, game, sub, got(from, msg), ready(), change()}
  const open = o => {
    const n = { links: [], dead: false, seen: new Set(), line: Promise.resolve(), id: ID };
    const change = () => { if (!n.dead && o.change) o.change(); };
    n.up = () => n.links.filter(l => l.ready).length;
    n.stat = () => `Servidores: ${n.up() ? n.links.map((l, i) => l.ready ? i + 1 + (l.eco ? '' : '?') : 0).filter(Boolean).join(', ') : 'ninguno'} (${n.up()} de ${SERVERS.length})${n.fail ? '. Error: ' + n.fail : ''}`;
    n.close = () => { n.dead = true; n.links.forEach(l => { try { l.end(true); } catch {} }); };
    n.post = (to, m) => {
      if (!n.key || n.dead) return;
      const t = JSON.stringify({ i: uid(), f: ID, m });
      n.line = n.line.then(async () => {
        const iv = crypto.getRandomValues(new Uint8Array(12));
        const e = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, n.key, new TextEncoder().encode(t)));
        const b = new Uint8Array(12 + e.length); b.set(iv); b.set(e, 12);
        n.links.forEach(l => { if (l.ready && l.connected) l.publish(n.base + to, mqtt.Buffer ? mqtt.Buffer.from(b) : b); });
      }).catch(() => {});
    };
    (async () => {
      if (!window.mqtt) throw new Error('no se cargó la conexión');
      const te = new TextEncoder();
      const raw = await crypto.subtle.importKey('raw', te.encode('party-games:' + o.code), 'PBKDF2', false, ['deriveBits']);
      const bits = await crypto.subtle.deriveBits({ name: 'PBKDF2', hash: 'SHA-256', salt: te.encode(o.game), iterations: 50000 }, raw, 512);
      n.key = await crypto.subtle.importKey('raw', bits.slice(0, 32), 'AES-GCM', false, ['encrypt', 'decrypt']);
      n.base = 'party-games/' + hex(bits.slice(32, 48));
      if (n.dead) return;
      n.links = SERVERS.map(u => {
        const l = mqtt.connect(u, { clientId: 'pg' + uid(), clean: true, keepalive: 20, reconnectPeriod: 3000, connectTimeout: 9000, resubscribe: false, queueQoSZero: false });
        l.on('connect', () => l.subscribe(n.base + o.sub, e => { if (e || n.dead) return; l.ready = true; l.publish(n.base + o.sub, 'eco'); o.ready && o.ready(); change(); }));
        l.on('close', () => { if (l.ready && !n.dead) { l.ready = false; change(); } });
        l.on('error', () => {});
        l.on('message', async (_, b) => {
          if (b.length === 3) { l.eco = true; change(); return; }
          try {
            b = new Uint8Array(b);
            const m = JSON.parse(new TextDecoder().decode(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: b.slice(0, 12) }, n.key, b.slice(12))));
            if (n.dead || n.seen.has(m.i)) return;
            n.seen.add(m.i); if (n.seen.size > 3000) n.seen = new Set([...n.seen].slice(-800));
            o.got(String(m.f), m.m);
          } catch (e) { if (e.name !== 'OperationError') console.error(e); }
        });
        return l;
      });
    })().catch(e => { n.fail = String(e.message || e); change(); });
    return n;
  };
  window.Sala = { open, uid, ID, SERVERS };
})();
