/* Conexión entre jugadores sin cuentas ni servidor propio.
   Los mensajes pasan por servidores MQTT públicos y gratuitos. Se usan tres a la vez:
   si uno falla o está bloqueado, siguen los otros. Quien crea la partida junta el estado de todos y se lo
   manda completo a cada uno, así un mensaje perdido se corrige solo con el siguiente. */
const SERVIDORES = window.RED_SERVIDORES || ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt', 'wss://mqtt.eclipseprojects.io/mqtt'];
window.red = {
  async join(code, soyHost) {
    const base = `putrida-ar/v2/${code}/`, id = Math.random().toString(36).slice(2, 12);
    const yo = { peer: id, presence: {} }, oyentes = [], invitados = new Map();
    let lista = [], visto = 0, orden = 0, ultimo = 0, fin = false, envio, reloj;
    const escucho = soyHost ? base + 'h' : base + 'g/' + id;
    const avisar = () => setTimeout(() => !fin && oyentes.forEach(f => f({ peers: api.peers() })), 0);
    const conexiones = SERVIDORES.map(u => mqtt.connect(u, { clientId: 'putrida_' + id, clean: true, keepalive: 30, reconnectPeriod: 2000, connectTimeout: 8000 }));
    const publicar = (tema, m) => {
      m.o = orden = Math.max(orden + 1, Date.now());
      const s = JSON.stringify(m);
      let n = 0;
      for (const c of conexiones) if (c.connected) { c.publish(tema, s); n++ }
      return n;
    };
    /* a cada uno le llegan solo sus cartas; las ajenas van tapadas (-1) */
    const paraEl = (x, quien) => {
      const st = x.presence.st;
      if (!st) return x;
      return { peer: x.peer, presence: { ...x.presence, st: { ...st, hands: st.hands.map((h, i) => st.who[i] === quien ? h : h.map(() => -1)) } } };
    };
    const enviar = () => {
      if (fin) return;
      if (!soyHost) return publicar(base + 'h', { id, p: yo.presence });
      const todos = api.peers();
      for (const g of invitados.values()) publicar(base + 'g/' + g.peer, { l: todos.map(x => paraEl(x, g.presence.p)) });
    };
    const pronto = () => { clearTimeout(envio); envio = setTimeout(enviar, 20) };
    const recibir = d => {
      if (soyHost) {
        if (typeof d.id !== 'string' || !/^[a-z0-9]{1,12}$/.test(d.id)) return;
        const g = invitados.get(d.id);
        if (g && !(d.o > g.o)) return;
        if (d.bye) { if (invitados.delete(d.id)) { pronto(); avisar() } return }
        if (!d.p || typeof d.p !== 'object' || (!g && invitados.size >= 12)) return;
        const { host, st, ...resto } = d.p, s = JSON.stringify(resto);
        if (s.length > 2000) return;
        /* si la misma persona volvió a entrar, su conexión vieja se descarta */
        for (const [k, x] of invitados) if (k !== d.id && x.presence.p === resto.p) invitados.delete(k);
        invitados.set(d.id, { peer: d.id, presence: resto, o: d.o, t: Date.now(), s });
        if (!g || g.s !== s) { pronto(); avisar() }
      } else {
        if (!(d.o > ultimo)) return;
        ultimo = d.o;
        visto = Date.now();
        lista = d.bye || !Array.isArray(d.l) ? [] : d.l.filter(x => x && x.presence && typeof x.presence === 'object');
        avisar();
      }
    };
    const api = {
      peers: () => [yo, ...(soyHost ? [...invitados.values()].map(({ peer, presence }) => ({ peer, presence })) : lista.filter(x => x.peer !== id))],
      onPeers: f => { oyentes.push(f); avisar() },
      async presence(cambios) {
        const q = { ...yo.presence };
        for (const k in cambios) cambios[k] === null ? delete q[k] : q[k] = cambios[k];
        yo.presence = q;
        if (cambios.act && !conexiones.some(c => c.connected)) throw { code: 'upstream_error' };
        pronto(); avisar();
      },
      async leave() {
        if (soyHost) for (const g of invitados.values()) publicar(base + 'g/' + g.peer, { bye: 1 });
        else publicar(base + 'h', { id, bye: 1 });
        fin = true; clearInterval(reloj);
        document.removeEventListener('visibilitychange', volver);
        conexiones.forEach(c => c.end());
      }
    };
    const volver = () => { if (!document.hidden) { conexiones.forEach(c => { if (!c.connected && !c.reconnecting) c.reconnect() }); enviar() } };
    await new Promise((ok, mal) => {
      const t = setTimeout(() => { conexiones.forEach(c => c.end(true)); mal({ code: 'upstream_error' }) }, 15000);
      for (const c of conexiones) {
        c.on('error', () => {});
        c.on('message', (tema, m) => { try { const d = JSON.parse(m.toString()); if (d && typeof d === 'object') recibir(d) } catch (e) {} });
        c.on('connect', () => c.subscribe(escucho, e => { if (!e) { clearTimeout(t); ok(); enviar() } }));
      }
    });
    document.addEventListener('visibilitychange', volver);
    reloj = setInterval(() => {
      enviar();
      if (soyHost) { for (const [k, g] of invitados) if (Date.now() - g.t > 11000) { invitados.delete(k); avisar() } }
      else if (lista.length && Date.now() - visto > 11000) { lista = []; avisar() }
    }, 3000);
    return api;
  }
};
