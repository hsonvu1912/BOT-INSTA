/**
 * bai-viet — bài giới thiệu từng món (Gemini viết, Claude làm ảnh), mỗi bài một nội dung cho cả Instagram, Threads, Facebook (2/1/2027).
 *
 *   trạm chuyển tin POST /bai-viet → tab BAI_VIET, trả về chìa khoá của riêng bài đó → trạm gắn vào link trong tin Discord
 *   → người bấm link mở trang sửa bài (repo sua-chu): sửa chữ, chọn kênh, chọn giờ, bấm chốt → trang gửi ảnh đã vẽ xong và chữ về đây
 *   → tab BAI_CHU_DE, chung sổ với bài theo chủ đề → tới giờ src/bai-chu-de.js soát drop, soát kho rồi đăng → báo kết quả vào Discord.
 *
 * NGUYÊN TẮC
 *  - Không ai bấm chốt thì không có gì lên mạng xã hội. Trạm chỉ gửi được bài vào sổ, không chốt được.
 *  - Ai cầm link là sửa và chốt được đúng một bài đó (giống nút duyệt flash sale: ai ở trong kênh cũng bấm được). Chốt hay huỷ đều báo vào kênh.
 *  - Chìa khoá tính từ FLASH_SALE_TOKEN, mã bí mật sẵn có giữa trạm và bot. Đổi mã đó thì mọi link cũ hết dùng. Thiếu thì cả tính năng tắt.
 */
const crypto = require("crypto");
const { DateTime } = require("luxon");
const store = require("./render-store");
const D = require("./flash-data");
const { RENDER_ID, FILE_ID } = require("./plan");
const { ZONE, doc, noi } = require("./gio-dang");

const PATH = "/bai-viet", TAB = "BAI_VIET", DAU = "bv-", COLS = ["id", "tao_luc", "sku", "tieu_de", "du_lieu"];
const TRANG = "https://hsonvu1912.github.io"; // nơi đặt trang sửa bài
const HAN = 30; // ngày: bài cũ hơn thì không chốt được nữa
const TEN = { ig: "Instagram", threads: "Threads", fb: "Facebook" };
const ID = /^[\w-]{8,36}$/, MAX_TIN = 40 * 1024, MAX_ANH = 6 * 1024 * 1024;
const env = (k) => (process.env[k] || "").trim();
const bat = () => !!env("FLASH_SALE_TOKEN");
const log = (m) => console.log(`[BAIVIET] ${m}`);
const short = (e) => String(e?.message || e).replace(/\s+/g, " ").slice(0, 240);
const LOI = (ma, loi) => Object.assign(new Error(loi), { ma });
const ky = (chu) => crypto.createHmac("sha256", env("FLASH_SALE_TOKEN")).update(`bai-viet:${chu}`).digest("base64url").slice(0, 24);
const bam = (s) => crypto.createHash("sha256").update(String(s)).digest();
const khop = (a, b) => crypto.timingSafeEqual(bam(a), bam(b));
const kenhDiscord = () => env("FLASH_SALE_CHANNEL_ID") || env("ALLOWED_CHANNEL_IDS").split(",")[0].trim() || env("DISCORD_ALERT_CHANNEL_ID");

function createBook({ sheets, sheetId }) {
  const V = sheets.spreadsheets.values, last = String.fromCharCode(64 + COLS.length); let ready = false;
  const so = (r) => Object.fromEntries(COLS.map((c, k) => [c, String(r[k] ?? "")]));
  async function ensure() {
    if (ready) return;
    const meta = await sheets.spreadsheets.get({ spreadsheetId: sheetId, fields: "sheets(properties(title))" });
    if (!(meta.data.sheets || []).some((s) => s.properties?.title === TAB)) {
      await sheets.spreadsheets.batchUpdate({ spreadsheetId: sheetId, requestBody: { requests: [{ addSheet: { properties: { title: TAB, gridProperties: { rowCount: 1000, columnCount: COLS.length, frozenRowCount: 1 } } } }] } });
      await V.update({ spreadsheetId: sheetId, range: `${TAB}!A1:${last}1`, valueInputOption: "RAW", requestBody: { values: [COLS] } });
    }
    ready = true;
  }
  return {
    async tim(id) { // đọc cột mã trước cho nhẹ, rồi mới lấy đúng dòng
      await ensure(); const ds = (await V.get({ spreadsheetId: sheetId, range: `${TAB}!A:A` })).data.values || [], i = ds.findIndex((r) => r[0] === id);
      if (i < 1) return null; return so((await V.get({ spreadsheetId: sheetId, range: `${TAB}!A${i + 1}:${last}${i + 1}` })).data.values?.[0] || []);
    },
    async them(x) { await ensure(); await V.append({ spreadsheetId: sheetId, range: `${TAB}!A:${last}`, valueInputOption: "RAW", insertDataOption: "INSERT_ROWS", requestBody: { values: [COLS.map((c) => x[c])] } }); },
  };
}

function createBaiViet({ client, sheets, drive, queueSheetId, stockSheetId, khoDoc = () => D.loadStock(sheets, stockSheetId) }) {
  const book = createBook({ sheets, sheetId: queueSheetId }), nho = new Map(); // nho: bài đã đọc, chữ gốc không bao giờ đổi
  const T = { now: () => DateTime.now().setZone(ZONE), gap: (ms) => new Promise((r) => setTimeout(r, ms)) };
  const retry = async (fn, tries = 3) => { for (let i = 1; ; i++) { try { return await fn(); } catch (e) { if (e.ma || i >= tries) throw e; await T.gap(1500 * i); } } };
  let so = null; // sổ chung, gắn vào bằng noiSo()

  async function layBai(id) {
    if (!nho.has(id)) { const r = await retry(() => book.tim(id)); if (!r) throw LOI(404, "Không thấy bài này."); nho.set(id, { ...r, du_lieu: JSON.parse(r.du_lieu) }); if (nho.size > 60) nho.delete(nho.keys().next().value); }
    return nho.get(id);
  }
  async function bao(bai, tin) { // vào đúng kênh đã gửi bài; không vào được thì kênh mặc định của bot
    for (const k of new Set([bai.du_lieu.kenhDiscord, kenhDiscord()].filter(Boolean))) {
      try { const c = await client.channels.fetch(k); await c.send({ content: tin, allowedMentions: { parse: [] }, flags: 4 }); return; } catch (e) { log(`${bai.id}: không nhắn được kênh ${k}: ${short(e)}`); }
    }
  }
  const ten = (bai) => `**${bai.tieu_de.replace(/[*_`~|]/g, "")}**`, cac = (kn) => kn.map((k) => TEN[k]).join(", ");

  /* ===== src/bai-chu-de.js hỏi sang đây ===== */
  const baiCua = (row) => layBai(row.ma.slice(DAU.length));
  const nguon = {
    bat, la: (ma) => String(ma).startsWith(DAU),
    async soat(row) {
      const bai = await baiCua(row), { dropped } = D.matchStock([{ sku: bai.sku, was: 0, sale: 0 }], await khoDoc());
      if (dropped.length) return { huy: `món này ${dropped[0].why}` };
      const tep = row.so_anh.tep || []; store.learn({ drive: Object.fromEntries(tep.filter((x) => x[1])) });
      const con = await store.present(drive, tep.map((x) => x[0])); if (tep.some((x) => !con.has(x[0]))) return { huy: "ảnh của bài không còn. Mở lại link của bài rồi chốt lại" };
      return {};
    },
    async anh(row, i) { const [id, f] = row.so_anh.tep[i - 1]; if (f) store.learn({ drive: { [id]: f } }); const b = await store.readRender(drive, id); if (!b) throw new Error("ảnh không còn"); return b; },
    async ketQua(row, loai, tin, kenh) {
      const bai = await baiCua(row), link = row.kn.map((k) => (kenh[k].link ? `[${TEN[k]}](${kenh[k].link})` : `${TEN[k]}: ${kenh[k].tin}`)).join(" · ");
      if (row.thieu) { // mỗi phần một tin cho dễ chép trên điện thoại
        await bao(bai, `💬 ${ten(bai)}: Threads mới lên phần đầu, bot chưa viết được ${row.thieu.phan.length} bình luận phía sau (${row.thieu.vi}). Mở [bài Threads](${row.threads.link}) xem rồi dán giúp các phần dưới đây:`);
        for (const p of row.thieu.phan) await bao(bai, p);
      }
      await bao(bai, loai === "xong" ? `✅ Đã đăng ${ten(bai)}\n${link}` : `${loai === "doi" ? "↪️" : "⚠️"} ${ten(bai)}: ${tin}`);
    },
  };

  /* ===== Cửa vào ===== */
  async function nhan(b) {
    const chu = Object.fromEntries(["viet", "anh"].map((k) => [k, typeof b.chu?.[k] === "string" ? b.chu[k].trim().slice(0, 5000) : ""]));
    const vat = (x) => (x && typeof x === "object" ? x : {}), ma = vat(b.ma), mang = vat(b.mang); // { số ảnh: mã Drive }, { m1: [link, tác giả, giấy phép] }
    if (!ID.test(b.id || "") || !b.sku || !b.t || !chu.viet || !Array.isArray(b.bo) || !b.bo.length || b.bo.length > 20) throw LOI(400, "Thiếu thông tin bài.");
    if (!(await retry(() => book.tim(b.id)))) {
      const du = JSON.stringify({ t: String(b.t).slice(0, 200), bo: b.bo, ma, mang, chu, kenhDiscord: /^\d{15,22}$/.test(b.kenhDiscord || "") ? b.kenhDiscord : "" });
      if (du.length > 45000) throw LOI(413, "Dài quá."); // một ô Google Sheet chứa tối đa 50.000 ký tự
      await book.them({ id: b.id, tao_luc: T.now().toISO(), sku: String(b.sku).slice(0, 60), tieu_de: String(b.t).slice(0, 200), du_lieu: du }); log(`${b.id}: nhận "${b.t}"`);
    }
    return { ok: true, k: ky(b.id) };
  }
  async function chot(bai, b) {
    if (T.now() > DateTime.fromISO(bai.tao_luc).plus({ days: HAN })) throw LOI(410, `Bài này đã quá ${HAN} ngày.`);
    const tep = (Array.isArray(b.tep) ? b.tep : []).map((x) => { const [id, f, k] = String(x).split("."); if (!RENDER_ID.test(id || "") || (f && !FILE_ID.test(f)) || !khop(k || "", ky(`${bai.id}:${id}:${f}`))) throw LOI(400, "Ảnh lạ."); return [id, f]; });
    if (tep.length !== bai.du_lieu.bo.length) throw LOI(400, "Số ảnh không đúng.");
    if (!/^[\w-]{6,12}$/.test(b.lan || "")) throw LOI(400, "Thiếu thông tin bài.");
    await so.chot({ id: `${bai.id}-${b.lan}`, ma: DAU + bai.id, tieuDe: bai.tieu_de, gio: b.gio, kenh: b.kenh, chu: b.chu, tep });
    const { lich } = await so.xem(DAU + bai.id); await bao(bai, `📅 Đã hẹn ${ten(bai)}: ${noi(doc(lich?.gio || b.gio))}, lên ${cac(lich?.kn || b.kenh)}.`);
    return { lich };
  }
  async function huy(bai) {
    const { lich } = await so.xem(DAU + bai.id); if (!lich) throw LOI(404, "Bài này chưa có lịch.");
    await so.huy(lich.id); await bao(bai, `Đã huỷ lịch ${ten(bai)} (${lich.noi}).`); return { lich: null };
  }
  async function anh(bai, buf) {
    if (buf.length < 1000 || buf[0] !== 0xff || buf[1] !== 0xd8) throw LOI(400, "Ảnh hỏng.");
    const id = `nen-${crypto.createHash("sha256").update(buf).digest("hex").slice(0, 32)}`; await store.saveRender(drive, id, buf, "bai-viet");
    const f = store.driveId(id) || ""; return { tep: `${id}.${f}.${ky(`${bai.id}:${id}:${f}`)}` };
  }
  async function doc_(req, toiDa) { const l = []; let n = 0; for await (const c of req) { n += c.length; if (n > toiDa) throw LOI(413, "Dài quá."); l.push(c); } return Buffer.concat(l); }
  const json = async (req, toiDa) => { try { return JSON.parse((await doc_(req, toiDa)).toString("utf8")) || {}; } catch (e) { throw e.ma ? e : LOI(400, "Dữ liệu lạ."); } };

  async function handle(req, res, u) {
    res.setHeader("Access-Control-Allow-Origin", TRANG); res.setHeader("Vary", "Origin"); res.setHeader("Cache-Control", "no-store");
    const tra = (code, o) => { res.statusCode = code; res.setHeader("Content-Type", "application/json; charset=utf-8"); res.end(JSON.stringify(o)); };
    if (req.method === "OPTIONS") { res.statusCode = 204; res.setHeader("Access-Control-Allow-Methods", "GET, POST"); res.setHeader("Access-Control-Allow-Headers", "Authorization, Content-Type"); res.setHeader("Access-Control-Max-Age", "86400"); return res.end(); }
    if (!bat()) return tra(404, { loi: "Tính năng chưa bật." });
    const khoa = String(req.headers.authorization || ""), [, , id, viec = ""] = u.pathname.split("/");
    try {
      if (!id) { // trạm gửi bài mới
        if (req.method !== "POST" || !khop(khoa, `Bearer ${env("FLASH_SALE_TOKEN")}`)) return tra(403, { loi: "Sai khoá." });
        return tra(200, await nhan(await json(req, MAX_TIN)));
      }
      if (!ID.test(id) || !khop(khoa, `Bearer ${ky(id)}`)) return tra(403, { loi: "Link này không đúng. Bấm lại link trong Discord." });
      const bai = await layBai(id);
      if (req.method === "GET" && !viec) { const { kenhDiscord: _, ...b } = bai.du_lieu; const [x, binhLuan] = await Promise.all([so.xem(DAU + id), so.coBinhLuan()]); return tra(200, { bai: b, ...x, binhLuan }); }
      if (req.method === "GET" && viec === "xet") return tra(200, await so.xem(DAU + id, u.searchParams.get("gio") || ""));
      if (req.method === "POST" && viec === "anh") return tra(200, await anh(bai, await doc_(req, MAX_ANH)));
      if (req.method === "POST" && viec === "chot") return tra(200, await chot(bai, await json(req, MAX_TIN)));
      if (req.method === "POST" && viec === "huy") return tra(200, await huy(bai));
      return tra(404, { loi: "Không có." });
    } catch (e) { if (!e.ma) console.error(`[BAIVIET] ${req.method} ${viec} lỗi: ${short(e)}`); return tra(e.ma || 502, { loi: e.ma ? e.message : "Bot đang bận, thử lại sau một phút." }); }
  }
  return { handle, nguon, T, noiSo: (x) => { so = x; } };
}
module.exports = { createBaiViet, PATH, TAB, ky };
