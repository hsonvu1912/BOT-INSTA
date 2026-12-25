/**
 * poster-cut — xin ĐƯỜNG CẮT NỀN từ tool poster (GET /api/cut/<fileId>, Cloudflare Images tách nền).
 * Bot đăng nhập như một nhân viên bằng mật khẩu chung của tool poster (POSTER_APP_PASSWORD). Chỉ ĐỌC, không ghi gì
 * sang bên đó. Đường cắt lấy về được cất ở render-store nên mỗi ảnh chỉ xin một lần.
 */
const axios = require("axios");
const store = require("./render-store");
const { UserError } = require("./plan");

const env = (k, d = "") => (process.env[k] || "").trim() || d;
const base = () => env("POSTER_BASE_URL", "https://maume-poster.pages.dev").replace(/\/$/, "");
const enabled = () => !!env("POSTER_APP_PASSWORD");
// validateStatus: tự xét mã trả về; không để axios ném lỗi mang theo config (có cookie / mật khẩu)
const ax = axios.create({ timeout: 75 * 1000, maxRedirects: 0, validateStatus: () => true });

let cookie = null;
async function login() {
  const r = await ax.post(`${base()}/api/login`, new URLSearchParams({ password: env("POSTER_APP_PASSWORD") }));
  const m = /poster_auth=[a-f0-9]+/.exec(String(r.headers["set-cookie"] || ""));
  if (!m) throw new UserError(r.status === 401 ? "Mật khẩu tool poster (POSTER_APP_PASSWORD) không đúng." : `Tool poster không cho đăng nhập (mã ${r.status}).`, 502);
  cookie = m[0];
}

const isPng = (b) => b.length > 20 && b.readUInt32BE(0) === 0x89504e47;
const isWebp = (b) => b.length > 20 && b.toString("latin1", 0, 4) === "RIFF" && b.toString("latin1", 8, 12) === "WEBP";
const typeOf = (b) => (isPng(b) ? "image/png" : isWebp(b) ? "image/webp" : null);

async function fetchCut(id) {
  for (let i = 0; ; i++) {
    if (!cookie) await login();
    const r = await ax.get(`${base()}/api/cut/${id}`, { headers: { cookie }, responseType: "arraybuffer" });
    const body = Buffer.from(r.data);
    if (r.status === 200 && typeOf(body)) return body;
    if (r.status === 401 && i === 0) { cookie = null; continue; } // mật khẩu vừa đổi / cookie hết hạn
    if (r.status >= 500 && r.status !== 501 && i === 0) { await new Promise((ok) => setTimeout(ok, 1500)); continue; }
    if (r.status === 429) throw new UserError("Hết lượt tách nền của tháng (Cloudflare).", 429);
    throw new UserError(`Tool poster không tách được nền ảnh này (mã ${r.status}).`, 502);
  }
}

// Tối đa 6 ảnh một lúc, và hai chỗ cùng xin một ảnh thì chỉ xin một lần.
const running = new Map();
const waiting = [];
let active = 0;
async function slot(fn) {
  if (active >= 6) await new Promise((ok) => waiting.push(ok));
  active++;
  try { return await fn(); } finally { active--; waiting.shift()?.(); }
}

async function getCut(id) {
  const hit = await store.read("cut", id).catch(() => null);
  if (hit && typeOf(hit)) return { body: hit, type: typeOf(hit) };
  if (!enabled()) throw new UserError("Bot chưa có mật khẩu tool poster (biến POSTER_APP_PASSWORD) nên chưa tách nền được.", 501);
  if (!running.has(id)) {
    running.set(id, slot(async () => {
      const body = await fetchCut(id);
      await store.write("cut", id, body).catch((e) => console.error(`[SORTER] không cất được đường cắt: ${e.message}`));
      return { body, type: typeOf(body) };
    }).finally(() => running.delete(id)));
  }
  return running.get(id);
}

module.exports = { getCut, enabled };
