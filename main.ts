// VLESS over WebSocket relay entry (TCP only), Deno Deploy edition.
// Line config from LINES_JSON env: {"lines":{id:{uuid,path,ur_host,ur_port}}}
const lines = new Map<string, { uuid: Uint8Array; host: string; port: number }>();
try {
  const cfg = JSON.parse(Deno.env.get("LINES_JSON") || "{}");
  for (const l of Object.values<any>(cfg.lines || {})) {
    const hex = String(l.uuid).replace(/-/g, "");
    if (!/^[0-9a-f]{32}$/i.test(hex) || !l.path || !l.ur_host) continue;
    const uuid = new Uint8Array(hex.match(/../g)!.map((h: string) => parseInt(h, 16)));
    lines.set(l.path, { uuid, host: l.ur_host, port: Number(l.ur_port) });
  }
  console.log("config loaded:", [...lines.keys()].join(","));
} catch (e) { console.error("LINES_JSON parse failed", e); }

async function dial(line: any, host: string, port: number) {
  const conn = await Deno.connectTls({ hostname: line.host, port: line.port });
  const enc = new TextEncoder();
  await conn.write(enc.encode(`CONNECT ${host}:${port} HTTP/1.1\r\nHost: ${host}:${port}\r\nProxy-Connection: keep-alive\r\n\r\n`));
  let buf = new Uint8Array(0);
  const tmp = new Uint8Array(4096);
  while (true) {
    const n = await conn.read(tmp);
    if (!n) throw new Error("proxy closed");
    buf = concat(buf, tmp.subarray(0, n));
    const s = new TextDecoder().decode(buf);
    const idx = s.indexOf("\r\n\r\n");
    if (idx >= 0) {
      if (!/^HTTP\/1\.[01] 200/.test(s)) throw new Error("proxy refused: " + s.split("\r\n")[0]);
      return { conn, rest: buf.subarray(idx + 4) };
    }
    if (buf.length > 8192) throw new Error("bad proxy resp");
  }
}
function concat(a: Uint8Array, b: Uint8Array) {
  const o = new Uint8Array(a.length + b.length); o.set(a); o.set(b, a.length); return o;
}

Deno.serve((req) => {
  const url = new URL(req.url);
  const line = lines.get(url.pathname);
  if (!line || req.headers.get("upgrade")?.toLowerCase() !== "websocket") {
    return new Response("<!doctype html><title>Notes</title><h1>Notes</h1><p>Personal notes service. Nothing to see here.</p>", { headers: { "content-type": "text/html; charset=utf-8" } });
  }
  const { socket, response } = Deno.upgradeWebSocket(req);
  socket.binaryType = "arraybuffer";
  let buf = new Uint8Array(0), remote: Deno.TlsConn | null = null, headerDone = false;
  const queue: Uint8Array[] = [];
  const fail = () => { try { socket.close(); } catch {} try { remote?.close(); } catch {} };
  socket.onmessage = async (ev) => {
    const chunk = new Uint8Array(ev.data as ArrayBuffer);
    if (headerDone) { if (remote) { try { await remote.write(chunk); } catch { fail(); } } else queue.push(chunk); return; }
    buf = concat(buf, chunk);
    if (buf.length > 65536) return fail();
    if (buf.length < 18) return;
    if (buf[0] !== 0 || !line.uuid.every((v, i) => buf[1 + i] === v)) return fail();
    const base = 18 + buf[17];
    if (buf.length < base + 4) return;
    if (buf[base] !== 1) return fail(); // TCP only
    const port = (buf[base + 1] << 8) | buf[base + 2];
    const at = buf[base + 3];
    let host = "", end = 0;
    if (at === 1) { if (buf.length < base + 8) return; host = [...buf.subarray(base + 4, base + 8)].join("."); end = base + 8; }
    else if (at === 2) { if (buf.length < base + 5) return; const len = buf[base + 4]; if (buf.length < base + 5 + len) return; host = new TextDecoder().decode(buf.subarray(base + 5, base + 5 + len)); end = base + 5 + len; }
    else if (at === 3) { if (buf.length < base + 20) return; const p = []; for (let i = 0; i < 8; i++) p.push(((buf[base + 4 + i * 2] << 8) | buf[base + 5 + i * 2]).toString(16)); host = p.join(":"); end = base + 20; }
    else return fail();
    headerDone = true;
    const rest = buf.subarray(end);
    try {
      const { conn, rest: proxyRest } = await dial(line, host, port);
      remote = conn;
      socket.send(new Uint8Array([0, 0]));
      if (proxyRest.length) socket.send(proxyRest);
      if (rest.length) await conn.write(rest);
      for (const q of queue) await conn.write(q);
      (async () => {
        const tmp = new Uint8Array(32768);
        try { while (true) { const n = await conn.read(tmp); if (!n) break; if (socket.readyState === WebSocket.OPEN) socket.send(tmp.subarray(0, n).slice()); } } catch {}
        fail();
      })();
    } catch (e) { console.error("dial failed", String(e)); fail(); }
  };
  socket.onclose = () => { try { remote?.close(); } catch {} };
  socket.onerror = fail;
  return response;
});
