import { DurableObject } from "cloudflare:workers";

const BROKER = "https://broker.hivemq.com:8884/mqtt";
// "+" = n'importe quel nom de canal (LongFast ou un futur canal privé)
const TOPIC = "yann-poul-7k3q/2/json/+/!1b9e4eec";
const BASE_ID = 463359724; // les mesures propres à BASE sont ignorées
const H24 = 24 * 3600 * 1000;

// --- MQTT minimal ---
const enc = new TextEncoder(), dec = new TextDecoder();
const str = s => { const b = enc.encode(s); return [b.length >> 8, b.length & 255, ...b]; };
function packet(type, body) {
  const len = []; let n = body.length;
  do { let b = n % 128; n = Math.floor(n / 128); if (n) b |= 128; len.push(b); } while (n);
  return new Uint8Array([type, ...len, ...body]);
}

export class Collecteur extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.rows = [];
    ctx.blockConcurrencyWhile(async () => {
      this.rows = (await ctx.storage.get("rows")) || [];
    });
  }

  async connect() {
    if (this.ws || this.connecting) return;
    this.connecting = true;
    try {
      const r = await fetch(BROKER, { headers: { Upgrade: "websocket", "Sec-WebSocket-Protocol": "mqtt" } });
      const ws = r.webSocket;
      if (!ws) return;
      ws.binaryType = "arraybuffer";
      ws.accept();
      this.ws = ws; this.buf = new Uint8Array(0); this.lastRx = Date.now(); this.ok = false;
      ws.addEventListener("message", e => this.onData(e.data));
      const drop = () => { if (this.ws === ws) this.ws = null; };
      ws.addEventListener("close", drop);
      ws.addEventListener("error", drop);
      const id = "poul_col_" + Math.random().toString(16).slice(2, 10);
      ws.send(packet(0x10, [...str("MQTT"), 4, 2, 0, 60, ...str(id)]));
    } catch (e) {
      console.log("connexion", e.message);
    } finally {
      this.connecting = false;
    }
  }

  onData(data) {
    this.lastRx = Date.now();
    this.buf = new Uint8Array([...this.buf, ...new Uint8Array(data)]);
    for (;;) {
      let n = 0, mult = 1, i = 1, b;
      do {
        if (i >= this.buf.length) return;
        b = this.buf[i++]; n += (b & 127) * mult; mult *= 128;
      } while (b & 128);
      if (this.buf.length < i + n) return;
      const type = this.buf[0] >> 4, qos = this.buf[0] & 6;
      const body = this.buf.slice(i, i + n);
      this.buf = this.buf.slice(i + n);
      if (type === 2) this.ws?.send(packet(0x82, [0, 1, ...str(TOPIC), 0]));
      if (type === 9) this.ok = true;
      if (type === 3) {
        const start = 2 + (body[0] << 8 | body[1]) + (qos ? 2 : 0);
        this.handle(dec.decode(body.slice(start)));
      }
    }
  }

  handle(text) {
    let m;
    try { m = JSON.parse(text); } catch { return; }
    if (m.type !== "telemetry" || m.from === BASE_ID || !m.payload) return;
    const p = m.payload, now = Date.now();
    const row = {
      t: now,
      batt12: p.voltage_ch3 ?? p.voltage_ch1,
      temp: p.temperature,
      hum: p.relative_humidity,
      nodeBatt: p.battery_level
    };
    if (Object.values(row).filter(v => v !== undefined).length < 2) return;
    row.rssi = m.rssi;
    this.rows = [...this.rows.filter(r => now - r.t < H24), row].slice(-2000);
    this.ctx.storage.put("rows", this.rows);
  }

  async alarm() {
    await this.ctx.storage.setAlarm(Date.now() + 30000);
    if (this.ws && Date.now() - this.lastRx > 90000) { this.ws.close(); this.ws = null; }
    if (this.ws) this.ws.send(new Uint8Array([0xC0, 0])); // ping
    else await this.connect();
  }

  async fetch() {
    if (!(await this.ctx.storage.getAlarm())) await this.ctx.storage.setAlarm(Date.now() + 30000);
    await this.connect();
    const rows = this.rows.filter(r => Date.now() - r.t < H24);
    return Response.json(
      { connected: !!(this.ws && this.ok), rows },
      { headers: { "Access-Control-Allow-Origin": "*", "Cache-Control": "no-store" } }
    );
  }
}

const objet = env => env.COLLECTEUR.getByName("poul");
export default {
  fetch: (request, env) => objet(env).fetch(request),
  scheduled: (event, env, ctx) => ctx.waitUntil(objet(env).fetch("https://collecteur/"))
};
