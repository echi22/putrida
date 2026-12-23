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
    /* cada conexión se manda un eco a sí misma: si no vuelve, está muerta aunque
       diga lo contrario (pasa al volver de otra app en el celular) y se rehace */
    let listo = () => {};
    const crear = u => {
      const c = mqtt.connect(u, { clientId: 'putrida_' + Math.random().toString(36).slice(2, 12), clean: true, keepalive: 30, reconnectPeriod: 2000, connectTimeout: 8000 });
      c.url = u; c.vivo = Date.now();
      c.on('error', () => {});
      c.on('message', (tema, m) => {
        try {
          const d = JSON.parse(m.toString());
          if (!d || typeof d !== 'object') return;
          c.vivo = Date.now();
          if (!d.eco) recibir(d);
        } catch (e) {}
      });
      c.on('connect', () => { c.vivo = Date.now(); c.subscribe(escucho, e => { if (!e && !fin) { listo(); enviar() } }) });
      return c;
    };
    const ecos = () => conexiones.forEach(c => c.connected && c.publish(escucho, '{"eco":1}'));
    const revisar = max => conexiones.forEach((c, i) => {
      if (c.connected && Date.now() - c.vivo > max) { c.end(true); conexiones[i] = crear(c.url) }
    });
    const conexiones = SERVIDORES.map(crear);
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
    const volver = () => {
      if (document.hidden || fin) return;
      const t = Date.now();
      ecos(); enviar();
      setTimeout(() => { if (!fin) revisar(Date.now() - t + 1) }, 2500);
    };
    await new Promise((ok, mal) => {
      const t = setTimeout(() => { fin = true; conexiones.forEach(c => c.end(true)); mal({ code: 'upstream_error' }) }, 15000);
      listo = () => { clearTimeout(t); ok() };
    });
    document.addEventListener('visibilitychange', volver);
    let latido = Date.now();
    reloj = setInterval(() => {
      const ahora = Date.now(), pausa = ahora - latido > 7000;
      latido = ahora;
      if (pausa) {   /* la página estuvo congelada: no culpar a los demás por ese silencio */
        visto = ahora; for (const g of invitados.values()) g.t = ahora;
        return volver();
      }
      revisar(9000); ecos(); enviar();
      if (soyHost) { for (const [k, g] of invitados) if (ahora - g.t > 14000) { invitados.delete(k); avisar() } }
      else if (lista.length && ahora - visto > 14000) { lista = []; avisar() }
    }, 3000);
    return api;
  }
};
