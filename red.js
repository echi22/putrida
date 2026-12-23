/* Conexión entre jugadores sin cuentas: quien crea la partida recibe a los demás
   directamente (WebRTC con PeerJS) y les reenvía el estado de todos. */
window.red = {
  async join(name, soyHost) {
    const ID = 'putrida-ar-' + name, yo = { peer: '', presence: {} }, oyentes = [], invitados = new Map();
    let peer, conn, lista = [], fin = false, visto = 0, reloj, envio;
    const avisar = () => setTimeout(() => !fin && oyentes.forEach(f => f({ peers: api.peers() })), 0);
    /* a cada uno le llegan solo sus cartas; las ajenas van tapadas (-1) */
    const paraEl = (x, quien) => {
      const st = x.presence.st;
      if (!st) return x;
      return { peer: x.peer, presence: { ...x.presence, st: { ...st, hands: st.hands.map((h, i) => st.who[i] === quien ? h : h.map(() => -1)) } } };
    };
    const difundir = () => {
      clearTimeout(envio);
      envio = setTimeout(() => {
        const todos = [yo, ...[...invitados.values()].filter(g => g.presence.p).map(g => ({ peer: g.peer, presence: g.presence }))];
        for (const [c, g] of invitados) if (c.open) c.send({ l: todos.map(x => paraEl(x, g.presence.p)) });
      }, 20);
    };
    const sacar = c => { if (invitados.delete(c)) { try { c.close() } catch (e) {} difundir(); avisar() } };
    const recibir = c => {
      invitados.set(c, { peer: c.peer, presence: {}, t: Date.now() });
      c.on('data', d => {
        const g = invitados.get(c);
        if (!g) return;
        g.t = Date.now();
        if (!d || typeof d.p !== 'object' || !d.p || JSON.stringify(d.p).length > 2000) return;
        const { host, st, ...resto } = d.p;
        /* si la misma persona volvió a entrar, la conexión vieja se descarta */
        for (const [c2, g2] of invitados) if (c2 !== c && g2.presence.p && g2.presence.p === resto.p) sacar(c2);
        g.presence = resto; difundir(); avisar();
      });
      c.on('close', () => sacar(c)); c.on('error', () => sacar(c));
    };
    const abrir = id => new Promise((ok, mal) => {
      const p = new Peer(id, window.PEER_OPTS || {}), t = setTimeout(() => { p.destroy(); mal({ code: 'upstream_error' }) }, 15000);
      p.on('open', () => { clearTimeout(t); ok(p) });
      p.on('error', e => { if (!p.open && e.type !== 'peer-unavailable') { clearTimeout(t); p.destroy(); mal({ code: e.type === 'unavailable-id' ? 'ocupado' : 'upstream_error' }) } });
      p.on('disconnected', () => setTimeout(() => { if (!fin && !p.destroyed && p.disconnected) p.reconnect() }, 1000));
    });
    const buscar = () => {
      if (fin || conn && conn.open && Date.now() - visto < 10000) return;
      if (lista.length) { lista = []; avisar() }
      if (conn) { try { conn.close() } catch (e) {} }
      if (peer.disconnected && !peer.destroyed) { peer.reconnect(); return }
      const c = conn = peer.connect(ID, { serialization: 'json', reliable: true });
      if (!c) return;
      c.on('open', () => { visto = Date.now(); c.send({ p: yo.presence }) });
      c.on('data', d => {
        if (c !== conn) return;
        visto = Date.now();
        if (Array.isArray(d?.l)) { lista = d.l.filter(x => x && typeof x.presence === 'object' && x.presence); avisar() }
      });
    };
    const api = {
      peers: () => soyHost ? [yo, ...[...invitados.values()].filter(g => g.presence.p)] : [yo, ...lista.filter(x => x.peer !== yo.peer)],
      onPeers: f => { oyentes.push(f); avisar() },
      async presence(cambios) {
        const q = { ...yo.presence };
        for (const k in cambios) cambios[k] === null ? delete q[k] : q[k] = cambios[k];
        yo.presence = q;
        if (soyHost) difundir();
        else if (conn && conn.open) conn.send({ p: q });
        else if (cambios.act) throw { code: 'upstream_error' };
        avisar();
      },
      async leave() { fin = true; clearInterval(reloj); peer.destroy() }
    };
    if (soyHost) {
      /* al recargar, el servidor tarda un poco en liberar el código */
      for (let i = 0; !peer; i++) {
        try { peer = await abrir(ID) }
        catch (e) { if (e.code !== 'ocupado' || i > 30) throw { code: 'upstream_error' }; await new Promise(r => setTimeout(r, 2000)) }
      }
      peer.on('connection', recibir);
      reloj = setInterval(() => { for (const [c, g] of invitados) { if (Date.now() - g.t > 10000) sacar(c); else if (c.open) c.send({ v: 1 }) } }, 3000);
    } else {
      peer = await abrir();
      let n = 0;
      buscar();
      reloj = setInterval(() => { if (conn && conn.open) conn.send({ v: 1 }); if (++n % 2 === 0 || conn && conn.open) buscar() }, 3000);
    }
    yo.peer = peer.id;
    return api;
  }
};
