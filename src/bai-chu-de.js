/**
 * bai-chu-de — nhận bài theo chủ đề đã CHỐT từ công cụ "Bài theo chủ đề", tới giờ thì đăng lên Instagram, Threads, Facebook của Màu Mè.
 *
 *   công cụ (người bấm Chốt) → POST /bai-chu-de → tab BAI_CHU_DE trong sheet hàng đợi
 *   → tới giờ: soát drop, nhờ công cụ soát hàng còn và giá, lấy ảnh → đăng từng kênh → báo lại công cụ để nhắn Discord.
 *
 * NGUYÊN TẮC
 *  - Tách hẳn khỏi QUEUE: không tìm caption trong kho, không ghi kho, không kích cập nhật website, bot đăng chéo không nhặt.
 *  - Drop luôn được ưu tiên: vướng drop thì tự dời sang giờ kế, có báo.
 *  - Mỗi kênh một trạng thái riêng, ghi sổ TRƯỚC khi đăng. Không rõ đã lên chưa thì soi lại bài mới nhất của kênh; vẫn không thấy thì báo người, KHÔNG tự đăng lại.
 *  - Bài giới thiệu từng món (src/bai-viet.js) đi chung sổ và chung đường đăng này để hai loại tự né nhau. Chỗ nào hai loại khác nhau thì hỏi `nguon`.
 *  - Việc phụ: lỗi ở đây không được chạm vào việc đăng drop. Thiếu BAI_CHU_DE_TOKEN hoặc BAI_CHU_DE_URL thì cả tính năng tắt.
 */
const crypto = require("crypto");
const axios = require("axios");
const { DateTime } = require("luxon");
const store = require("./render-store");
const { driveDirectDownloadUrl } = require("./drive");
const { fetchAllJobs } = require("./queue");
const { isRateLimitError } = require("./ig");
const { createKenh } = require("./kenh-dang");
const { tachThreads } = require("./tach-threads");
const { ZONE, doc, noi, cacDot, noiThoiQuen, xet, goiY } = require("./gio-dang");

const TAB = "BAI_CHU_DE", PATH = "/bai-chu-de";
const COLS = ["id", "ma", "tao_luc", "trang_thai", "gio", "tieu_de", "caption", "kenh", "so_anh", "ig", "threads", "fb", "ghi_chu", "giu", "so_doi"];
const S = { HEN: "hen", DANG: "dang", XONG: "xong", HUY: "huy", LOI: "loi" };
const KENH = ["ig", "threads", "fb"], TEN = { ig: "Instagram", threads: "Threads", fb: "Facebook" };
const TRE = 45; // quá giờ hẹn chừng này mà chưa đăng được kênh nào thì dời sang giờ kế
const LAN = 3, GIAN = 5, GIAN_RL = 30; // mỗi kênh thử tối đa 3 lần, cách 5 phút; Instagram báo quá lượt thì cách 30 phút
const DAI = 2200; // Instagram cho tối đa 2200 ký tự; bài giới thiệu món dài hơn 500 thì phần sau xuống bình luận Threads
const DOI_TOI_DA = 6; // dời quá nhiều lần thì thôi, gọi người
const GIU = 15; // bản bot khác giữ chỗ quá chừng này phút thì coi như đã tắt
const ME = crypto.randomBytes(4).toString("hex");
const env = (k) => (process.env[k] || "").trim();
const enabled = () => env("BAI_CHU_DE_TOKEN").length >= 24 && !!env("BAI_CHU_DE_URL");
const log = (m) => console.log(`[CHUDE] ${m}`);
const short = (e) => String(e?.response?.data?.error?.message || e?.response?.data?.loi || e?.message || e).replace(/access_token=[^&\s]+/g, "").replace(/\s+/g, " ").slice(0, 240);
const LOI = (ma, loi) => Object.assign(new Error(loi), { ma });

function createBook({ sheets, sheetId }) {
  const V = sheets.spreadsheets.values, last = String.fromCharCode(64 + COLS.length); let ready = false;
  async function ensure() {
    if (ready) return;
    const meta = await sheets.spreadsheets.get({ spreadsheetId: sheetId, fields: "sheets(properties(title))" });
    if (!(meta.data.sheets || []).some((s) => s.properties?.title === TAB)) {
      await sheets.spreadsheets.batchUpdate({ spreadsheetId: sheetId, requestBody: { requests: [{ addSheet: { properties: { title: TAB, gridProperties: { rowCount: 1000, columnCount: COLS.length, frozenRowCount: 1 } } } }] } });
      await V.update({ spreadsheetId: sheetId, range: `${TAB}!A1:${last}1`, valueInputOption: "RAW", requestBody: { values: [COLS] } });
    }
    ready = true;
  }
  const o = (s) => { try { return JSON.parse(s) || {}; } catch { return {}; } };
  return {
    async all() {
      await ensure(); const r = await V.get({ spreadsheetId: sheetId, range: `${TAB}!A:${last}` });
      return (r.data.values || []).slice(1).map((row, i) => { const x = { rowNum: i + 2 }; COLS.forEach((c, k) => { x[c] = String(row[k] ?? ""); }); for (const k of [...KENH, "so_anh"]) x[k] = o(x[k]); x.kn = x.kenh.split(",").filter((k) => KENH.includes(k)); return x; }).filter((x) => x.id);
    },
    async add(x) { await ensure(); await V.append({ spreadsheetId: sheetId, range: `${TAB}!A:${last}`, valueInputOption: "RAW", insertDataOption: "INSERT_ROWS", requestBody: { values: [COLS.map((c) => (typeof x[c] === "object" ? JSON.stringify(x[c]) : x[c] ?? ""))] } }); },
    async set(row, patch) {
      const data = Object.entries(patch).map(([k, v]) => ({ range: `${TAB}!${String.fromCharCode(65 + COLS.indexOf(k))}${row.rowNum}`, values: [[typeof v === "object" ? JSON.stringify(v) : v ?? ""]] }));
      await V.batchUpdate({ spreadsheetId: sheetId, requestBody: { valueInputOption: "RAW", data } }); Object.assign(row, patch);
    },
  };
}

function createBaiChuDe({ sheets, queueSheetId, shop, isPaused = () => false, me = ME, kenh: kenhGia, nguon = null }) {
  const book = createBook({ sheets, sheetId: queueSheetId }), busy = new Set();
  const T = { now: () => DateTime.now().setZone(ZONE), gap: (ms) => new Promise((r) => setTimeout(r, ms)) };
  const retry = async (fn, tries = 3) => { for (let i = 1; ; i++) { try { return await fn(); } catch (e) { if (i >= tries) throw e; await T.gap(4000 * i); } } };
  const threadsToken = async () => { // bot đăng chéo giữ và tự làm mới mã Threads trong tab BotState
    const r = await sheets.spreadsheets.values.get({ spreadsheetId: queueSheetId, range: "BotState!A:B" }), t = (r.data.values || []).find((x) => x[0] === "threads_access_token")?.[1];
    if (!t) throw new Error("không thấy mã Threads trong tab BotState"); return String(t).trim();
  };
  const kenh = kenhGia || createKenh({ shop, threadsToken });

  const goi = async (duong, than) => (await axios({ url: env("BAI_CHU_DE_URL").replace(/\/$/, "") + duong, method: than ? "POST" : "GET", data: than, headers: { authorization: `Bearer ${env("BAI_CHU_DE_TOKEN")}` }, timeout: 240 * 1000, ...(than ? {} : { responseType: "arraybuffer", maxContentLength: 9e6 }) })).data;
  const rieng = (row) => !!nguon && nguon.la(row.ma); // bài giới thiệu món: ảnh, soát kho, báo tin đều do bot tự lo, không qua công cụ
  const bao = (row, loai, tin) => retry(() => (rieng(row) ? nguon.ketQua(row, loai, tin, tomTat(row)) : goi("/bot/ket-qua", { id: row.id, loai, tin, kenh: loai === "xong" ? tomTat(row) : {} }))).catch((e) => log(`${row.id}: không báo được kết quả: ${short(e)}`));
  // bài giới thiệu món cất { viet, anh }: Threads chỉ lấy tiếng Việt và tách ra, hai kênh kia đăng cả hai thứ tiếng
  const phanThreads = (row) => (rieng(row) ? tachThreads(JSON.parse(row.caption).viet) : [row.caption]);
  const cauCua = (row, k) => { if (k === "threads") return phanThreads(row)[0]; if (!rieng(row)) return row.caption; const { viet, anh } = JSON.parse(row.caption); return anh ? `${viet}\n\n${anh}` : viet; };

  const noiKenh = (v) => ({ cho: "Chờ đăng", dang: "Đang đăng", ok: "Đã đăng", hong: `Chưa lên được: ${v.tin}`, bo: `Không đăng được: ${v.tin}`, khongro: `Không rõ đã lên chưa, mở kênh xem giúp. ${v.tin || ""}`.trim() })[v.t] || "Chờ đăng";
  const tomTat = (row) => Object.fromEntries(row.kn.map((k) => [k, { link: row[k].t === "ok" ? row[k].link : "", tin: noiKenh(row[k]) }]));
  const raNgoai = (row) => ({ id: row.id, ma: row.ma, gio: row.gio, trangThai: row.trang_thai, tieuDe: row.tieu_de, caption: row.caption, ghiChu: row.ghi_chu, kenh: tomTat(row) });

  /** Mọi thứ cần để xét giờ: hàng đợi drop và các bài theo chủ đề khác. */
  async function boiCanh(rows, tru = "", loaiRieng = false) {
    const { items } = await retry(() => fetchAllJobs(sheets, { queueSheetId })), now = T.now();
    const song = rows.filter((r) => r.id !== tru && [S.HEN, S.DANG, S.XONG].includes(r.trang_thai)), gio = (l) => l.map((r) => doc(r.gio)).filter((t) => t.isValid && t > now.minus({ days: 2 }));
    return { items, now, baiKhac: gio(song), cungLoai: gio(song.filter((r) => rieng(r) === loaiRieng)) }; // cách nhau 3 tiếng tính cả hai loại, mỗi ngày một bài tính riêng từng loại
  }

  /* ===== Cửa vào ===== */
  async function xem(q) {
    const rows = await retry(() => book.all()), bc = await boiCanh(rows);
    if (q.get("xet")) return xet(doc(q.get("xet")), bc);
    return { gio: goiY(bc).map((x) => ({ gio: x.t.toFormat("yyyy-MM-dd'T'HH:mm"), lyDo: x.lyDo })), thoiQuen: noiThoiQuen(cacDot(bc.items, bc.now)), bai: rows.filter((r) => !rieng(r)).slice(-60).map(raNgoai) };
  }
  async function nhan(b) {
    const ta = rieng({ ma: String(b.ma || "") }); if (ta) return nhanRieng(b);
    const kn = KENH.filter((k) => Array.isArray(b.kenh) && b.kenh.includes(k)), gio = doc(b.gio), so = b.soAnh || {}, cau = typeof b.caption === "string" ? b.caption.trim() : "";
    if (!/^[\w-]{8,60}$/.test(b.id || "") || !/^[\w-]{1,40}$/.test(b.ma || "") || !kn.length || !cau || !gio.isValid) throw LOI(400, "Thiếu thông tin bài.");
    if (cau.length > (kn.includes("threads") ? 500 : 2200)) throw LOI(400, "Caption dài quá.");
    if (kn.some((k) => { const n = so[k === "fb" ? "fb" : "ig"]; return !Number.isInteger(n) || n < 1 || n > 20; })) throw LOI(400, "Số ảnh không đúng.");
    return ghiLich(b, { kn, gio, so, cau });
  }
  async function nhanRieng(b) {
    const kn = KENH.filter((k) => Array.isArray(b.kenh) && b.kenh.includes(k)), gio = doc(b.gio), [viet, anh] = ["viet", "anh"].map((k) => (typeof b.chu?.[k] === "string" ? b.chu[k].normalize("NFC").trim() : "")), dai = viet.length + (anh && anh.length + 2);
    if (!/^[\w-]{8,60}$/.test(b.id || "") || !/^[\w-]{1,40}$/.test(b.ma || "") || !gio.isValid) throw LOI(400, "Thiếu thông tin bài.");
    if (!kn.length) throw LOI(400, "Chọn ít nhất một kênh.");
    if (!viet) throw LOI(400, "Phần tiếng Việt đang trống."); if (dai > DAI) throw LOI(400, `Bài dài ${dai} ký tự, tối đa ${DAI}.`);
    const n = b.tep?.length; if (!Number.isInteger(n) || n < 1 || n > 20) throw LOI(400, "Số ảnh không đúng.");
    return ghiLich(b, { kn, gio, so: { ig: n, fb: n, tep: b.tep }, cau: JSON.stringify({ viet, anh }) });
  }
  async function ghiLich(b, { kn, gio, so, cau }) {
    const rows = await retry(() => book.all()); if (rows.some((r) => r.id === b.id)) return { ok: true }; // gửi lại cùng một lần chốt thì thôi
    if (rows.some((r) => r.ma === b.ma && [S.HEN, S.DANG].includes(r.trang_thai))) throw LOI(409, "Bài này đã có lịch đăng.");
    const r = xet(gio, await boiCanh(rows)); if (r.muc === "cam") throw LOI(409, r.lyDo);
    await book.add({ id: b.id, ma: b.ma, tao_luc: T.now().toISO(), trang_thai: S.HEN, gio: gio.toFormat("yyyy-MM-dd'T'HH:mm"), tieu_de: String(b.tieuDe || "").slice(0, 120), caption: cau, kenh: kn.join(","), so_anh: so, ...Object.fromEntries(kn.map((k) => [k, { t: "cho" }])) });
    nho = null; log(`${b.id}: nhận "${b.tieuDe}", hẹn ${noi(gio)}, ${kn.join("+")}`); return { ok: true };
  }
  async function huy(b) {
    if (busy.has(b.id)) throw LOI(409, "Bot đang đăng bài này rồi, không huỷ được nữa.");
    const row = (await retry(() => book.all())).find((r) => r.id === b.id); if (!row) throw LOI(404, "Không thấy lịch này.");
    if (row.trang_thai !== S.HEN || busy.has(b.id)) throw LOI(409, row.trang_thai === S.HUY ? "Lịch này đã huỷ." : "Bài này đã đăng hoặc đang đăng.");
    await book.set(row, { trang_thai: S.HUY }); nho = null; log(`${b.id}: huỷ`); return { ok: true };
  }
  let hang = Promise.resolve(); // chốt, huỷ đi lần lượt để hai người bấm cùng lúc không giẫm nhau
  const lanLuot = (f) => (hang = hang.catch(() => {}).then(f));
  async function handle(req, res, u) {
    const tra = (code, o) => { res.statusCode = code; res.setHeader("Content-Type", "application/json; charset=utf-8"); res.end(JSON.stringify(o)); };
    if (!enabled()) return tra(404, { loi: "Tính năng chưa bật." });
    const h = (s) => crypto.createHash("sha256").update(s).digest();
    if (!crypto.timingSafeEqual(h(String(req.headers.authorization || "")), h(`Bearer ${env("BAI_CHU_DE_TOKEN")}`))) return tra(403, { loi: "Sai khoá." });
    try {
      if (req.method === "GET" && u.pathname === PATH) return tra(200, await xem(u.searchParams));
      if (req.method !== "POST") return tra(405, { loi: "Không hỗ trợ." });
      const chunks = []; let n = 0; for await (const c of req) { n += c.length; if (n > 20 * 1024) throw LOI(413, "Dài quá."); chunks.push(c); }
      let b; try { b = JSON.parse(Buffer.concat(chunks).toString("utf8")); } catch { throw LOI(400, "Dữ liệu lạ."); }
      if (u.pathname === PATH) return tra(200, await lanLuot(() => nhan(b || {})));
      if (u.pathname === `${PATH}/huy`) return tra(200, await lanLuot(() => huy(b || {})));
      return tra(404, { loi: "Không có." });
    } catch (e) { if (!e.ma) console.error(`[CHUDE] ${req.method} lỗi: ${short(e)}`); return tra(e.ma || 502, { loi: e.ma ? e.message : "Bot chưa đọc được sổ, thử lại sau một phút." }); }
  }

  /* ===== Tới giờ ===== */
  async function doi(row, rows, lyDo) {
    const lan = Number(row.so_doi || 0) + 1, moi = lan <= DOI_TOI_DA ? goiY(await boiCanh(rows, row.id, rieng(row)), 1)[0] : null;
    if (!moi) { await book.set(row, { trang_thai: S.LOI, ghi_chu: `Không đăng: ${lyDo}`, giu: "" }); return bao(row, "loi", `không đăng được. ${lyDo} Mở ${rieng(row) ? "lại link của bài" : "công cụ"} chốt lại giờ khác.`); }
    await book.set(row, { gio: moi.t.toFormat("yyyy-MM-dd'T'HH:mm"), ghi_chu: `Đã dời lịch. ${lyDo}`, giu: "", so_doi: String(lan) });
    log(`${row.id}: dời sang ${noi(moi.t)}: ${lyDo}`); return bao(row, "doi", `dời sang **${noi(moi.t)}**. ${lyDo}`);
  }
  async function layAnh(row) {
    const ra = {};
    for (const bo of new Set(row.kn.map((k) => (k === "fb" ? "fb" : "ig")))) {
      ra[bo] = [];
      for (let i = 1; i <= row.so_anh[bo]; i++) {
        const buf = Buffer.from(await retry(() => (rieng(row) ? nguon.anh(row, i) : goi(`/bot/anh?id=${row.id}&ten=${bo}-${i}.jpg`))));
        if (buf.length < 1000 || buf[0] !== 0xff || buf[1] !== 0xd8) throw new Error(`ảnh ${bo}-${i} hỏng`);
        const id = `nen-${crypto.createHash("sha256").update(buf).digest("hex").slice(0, 32)}`; await store.write("render", id, buf); ra[bo].push(driveDirectDownloadUrl(id)); // cùng đường phục vụ với ảnh đổi nền
      }
    }
    return ra;
  }
  const heldByOther = (row) => { const m = /^(\w+) (\d+)$/.exec(row.giu); return !!m && m[1] !== me && T.now().toMillis() - Number(m[2]) < GIU * 60000; };
  /** Hai bản bot có thể cùng chạy vài chục giây lúc cập nhật: ghi tên, đợi, đọc lại còn đúng tên mình mới làm. */
  async function giuCho(row) {
    const dau = `${me} ${T.now().toMillis()}`; await book.set(row, { giu: dau }); await T.gap(6000);
    const moi = (await book.all()).find((r) => r.id === row.id); if (!moi || moi.giu !== dau || moi.trang_thai !== row.trang_thai) return null; return moi;
  }
  const conViec = (v) => v.t === "cho" || (v.t === "hong" && T.now().toMillis() >= (v.sau || 0));
  const chuaXong = (v) => v.t === "cho" || v.t === "hong" || v.t === "dang";

  async function dangKenh(row, k, anh) {
    const lan = (row[k].lan || 0) + 1, tu = T.now().toMillis(), caption = cauCua(row, k); await book.set(row, { [k]: { t: "dang", lan, tu } }); // ghi TRƯỚC khi đăng
    let kq = null, loi = null;
    try { kq = await kenh.dang(k, { caption, anh: anh[k === "fb" ? "fb" : "ig"] }); } catch (e) { loi = e; }
    if (loi && !loi.notPosted) { // không rõ: soi bài mới nhất của kênh
      for (let i = 0; i < 3 && !kq; i++) { await T.gap(15000); kq = await kenh.tim(k, { caption, tu }).catch(() => null); }
      if (!kq) { log(`${row.id}: ${k} không rõ: ${short(loi)}`); return retry(() => book.set(row, { [k]: { t: "khongro", lan, tin: short(loi) } })); }
    }
    if (kq) { // từ đây bài ĐÃ lên: lỗi phía sau không được quay lại bước đăng
      const link = kq.link || (await kenh.tim(k, { id: kq.id }).catch(() => null))?.link || { ig: "https://www.instagram.com/maume.decor/", threads: "https://www.threads.net/@maume.decor", fb: `https://www.facebook.com/${kq.id}` }[k];
      log(`${row.id}: ${k} đã đăng ${kq.id}`); await retry(() => book.set(row, { [k]: { t: "ok", id: String(kq.id), link } }), 5);
      return k === "threads" ? binhLuan(row) : undefined;
    }
    log(`${row.id}: ${k} hỏng lần ${lan}: ${short(loi)}`);
    return retry(() => book.set(row, { [k]: lan >= LAN ? { t: "bo", lan, tin: short(loi) } : { t: "hong", lan, tin: short(loi), sau: tu + (isRateLimitError(loi) ? GIAN_RL : GIAN) * 60000 } }));
  }

  /** Phần sau của bài trên Threads, nối tiếp nhau dưới bài chính. `bl` là số bình luận chắc chắn đã lên. Hỏng hay bot tắt giữa chừng thì ket() đưa phần thiếu cho người dán tay, KHÔNG tự gửi lại. */
  async function binhLuan(row) {
    let cha = row.threads.id;
    for (const [i, chu] of phanThreads(row).slice(1).entries()) {
      let kq = null, loi = null;
      for (let lan = 1; lan <= LAN && !kq; lan++) { await T.gap(5000 * lan); try { kq = await kenh.traLoi({ id: cha, chu }); } catch (e) { loi = e; if (!e.notPosted) break; } }
      if (!kq) { log(`${row.id}: threads hỏng bình luận ${i + 1}: ${short(loi)}`); return retry(() => book.set(row, { threads: { ...row.threads, tin: short(loi) } })); }
      cha = String(kq.id); await retry(() => book.set(row, { threads: { ...row.threads, bl: i + 1 } }), 5);
    }
  }
  const thieuBinhLuan = (row) => (row.threads.t === "ok" ? phanThreads(row).slice(1 + (row.threads.bl || 0)) : []);

  async function lam(row, rows) {
    const gio = doc(row.gio), tre = T.now().diff(gio, "minutes").minutes, daLen = row.kn.some((k) => row[k].t !== "cho");
    if (!daLen) {
      if (tre > TRE) return doi(row, rows, row.ghi_chu.startsWith("Chờ: ") ? row.ghi_chu.slice(5, 6).toUpperCase() + row.ghi_chu.slice(6) : "Bot không chạy lúc tới giờ.");
      if (isPaused()) return doi(row, rows, `Bot đang tạm dừng đăng cho ${shop.name}.`);
      const bc = await boiCanh(rows, row.id), r = xet(bc.now, bc); if (r.muc === "cam") return doi(row, rows, r.lyDo); // drop thường chỉ lên lịch trước vài tiếng nên phải soát lại đúng lúc này
    }
    row = await giuCho(row); if (!row) return log("bản bot khác đang lo, thôi");
    if (!daLen) {
      let s; try { s = rieng(row) ? await nguon.soat(row) : await goi("/bot/soat", { id: row.id }); } catch (e) { return book.set(row, { ghi_chu: `Chờ: ${rieng(row) ? "chưa soát được kho" : "công cụ chưa trả lời"} (${short(e)}).`, giu: "" }); } // phút sau thử lại
      if (s.huy) { await book.set(row, { trang_thai: S.LOI, ghi_chu: `Không đăng: ${s.huy}`, giu: "" }); return bao(row, "loi", `không đăng, ${s.huy}.`); }
      await book.set(row, { so_anh: s.soAnh || row.so_anh, ghi_chu: s.ghiChu || "" });
    }
    let anh; try { anh = await layAnh(row); } catch (e) { return book.set(row, { ghi_chu: daLen ? row.ghi_chu : `Chờ: chưa lấy được ảnh (${short(e)}).`, giu: "" }); }
    await book.set(row, { trang_thai: S.DANG });
    for (const k of row.kn) if (conViec(row[k])) await dangKenh(row, k, anh);
    if (row.kn.some((k) => chuaXong(row[k]))) return book.set(row, { giu: "" }); // còn kênh chờ thử lại
    await ket(row);
  }
  async function ket(row) {
    const ok = row.kn.filter((k) => row[k].t === "ok").length; await retry(() => book.set(row, { trang_thai: ok ? S.XONG : S.LOI, giu: "" }), 5); log(`${row.id}: xong ${ok}/${row.kn.length} kênh`);
    const thieu = thieuBinhLuan(row); if (thieu.length) row.thieu = { phan: thieu, vi: row.threads.tin || "bot khởi động lại giữa chừng" };
    await bao(row, ok ? "xong" : "loi", ok ? row.ghi_chu : `không lên được kênh nào. ${row.kn.map((k) => `${TEN[k]}: ${noiKenh(row[k])}`).join(" ")}`);
  }

  /* ===== Vòng soát: mỗi phút, chỉ đọc sheet khi có bài tới giờ hoặc đã 10 phút chưa đọc ===== */
  let nho = null, docLuc = 0, dangSoat = false;
  const canLam = (r) => (r.trang_thai === S.HEN && doc(r.gio) <= T.now()) || r.trang_thai === S.DANG;
  async function sweep() {
    const cu = T.now().toMillis() - docLuc > 10 * 60000; if (nho && !cu && !nho.some(canLam)) return;
    nho = await book.all(); docLuc = T.now().toMillis();
    for (const row of nho.filter(canLam)) {
      if (heldByOther(row)) continue; busy.add(row.id);
      try {
        const treo = row.kn.filter((k) => row[k].t === "dang"); // bot tắt giữa lúc đăng: soi lại, không đăng lại
        for (const k of treo) { const kq = await kenh.tim(k, { caption: cauCua(row, k), tu: row[k].tu || 0 }).catch(() => null); await book.set(row, { [k]: kq ? { t: "ok", id: String(kq.id), link: kq.link } : { t: "khongro", tin: "Bot khởi động lại giữa lúc đăng." } }); }
        if (row.trang_thai === S.DANG && !row.kn.some((k) => chuaXong(row[k]))) await ket(row); else if (row.trang_thai === S.HEN || row.kn.some((k) => conViec(row[k]))) await lam(row, nho);
      } catch (e) { console.error(`[CHUDE] ${row.id}: ${short(e)}`); } finally { busy.delete(row.id); docLuc = 0; }
    }
  }
  const safeSweep = async () => { if (dangSoat) return; dangSoat = true; try { await sweep(); } catch (e) { console.error(`[CHUDE] soát lỗi: ${short(e)}`); } finally { dangSoat = false; } };
  /* ===== Cho src/bai-viet.js dùng chung sổ ===== */
  let quyen = null; // mã Threads có được viết bình luận không; hỏi lại sau một giờ
  const rieng_ = {
    async coBinhLuan() { const t = T.now().toMillis(); if (!quyen || t - quyen.luc > 3600000) quyen = { luc: t, co: await kenh.coBinhLuan().catch(() => null) }; return quyen.co; },
    chot: (b) => lanLuot(() => nhan(b)), huy: (id) => lanLuot(() => huy({ id })),
    async xem(ma, gio) {
      const rows = await retry(() => book.all()), row = rows.filter((r) => r.ma === ma && r.trang_thai !== S.HUY).at(-1), bc = await boiCanh(rows, row?.trang_thai === S.HEN ? row.id : "", true);
      if (gio !== undefined) return xet(doc(gio), bc);
      return { gio: goiY(bc).map((x) => ({ gio: x.t.toFormat("yyyy-MM-dd'T'HH:mm"), noi: noi(x.t) })), lich: row ? { ...raNgoai(row), noi: noi(doc(row.gio)), kn: row.kn } : null };
    },
  };
  function init() { if (!enabled() && !nguon?.bat()) return log("tắt (chưa đặt BAI_CHU_DE_TOKEN, BAI_CHU_DE_URL)"); log("bật"); setInterval(safeSweep, 60 * 1000); safeSweep(); }
  return { init, handle, sweep: safeSweep, T, book, rieng: rieng_ };
}
module.exports = { createBaiChuDe, PATH, TAB, S };
