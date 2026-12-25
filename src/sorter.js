/**
 * sorter — TRANG SẮP XẾP của một đợt /ig_folder_schedule: thứ tự bài, ảnh bìa, màu nền, bỏ bài, lên lịch.
 * Thay cho web app Apps Script cũ. Giao diện dựng sẵn nằm ở sorter-dist/ (mã nguồn: web/).
 *
 *   GET  /sap-xep/                       trang
 *   GET  /sap-xep/api/batch              danh sách bài + ảnh thật trong từng folder
 *   GET  /sap-xep/api/thumb/<fileId>     ảnh nhỏ (Drive thu sẵn)      GET /sap-xep/api/photo/<fileId>   ảnh gốc
 *   GET  /sap-xep/api/video/<fileId>     video, có Range (Safari bắt buộc)
 *   GET  /sap-xep/api/cut/<fileId>       đường cắt nền
 *   POST /sap-xep/api/missing            ảnh đổi nền nào bot chưa có   PUT|GET /sap-xep/api/render/<mã>     nhận / xem ảnh đổi nền
 *   POST /sap-xep/api/save               ghi sheet + báo Discord
 *
 * Bảo vệ: mỗi đợt một chữ ký HMAC trong link (?batch=…&k=…), ai không có link thì không vào được. Mọi fileId đều phải
 * thuộc đúng đợt đó — trang này KHÔNG phải cửa đọc cả Drive.
 */
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");
const axios = require("axios");
const { fetchAllJobs, updateRows, ensurePlanColumn } = require("./queue");
const { listMediaFiles } = require("./drive");
const store = require("./render-store");
const posterCut = require("./poster-cut");
const { FILE_ID, isVideoName, orderedMedia, parsePlan, isEditable, timeOf, buildSave, rowKey, UserError } = require("./plan");

const PREFIX = "/sap-xep";
const DIST = path.join(__dirname, "..", "sorter-dist");
const MEDIA_TTL_MS = 10 * 60 * 1000;
const MAX_RENDER_BYTES = 8 * 1024 * 1024;
const TYPES = { ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8", ".webp": "image/webp", ".svg": "image/svg+xml", ".woff2": "font/woff2" };

const secret = () => process.env.MEDIA_PROXY_TOKEN || "";
const sign = (batchId) => crypto.createHmac("sha256", secret()).update(`sap-xep:${batchId}`).digest("base64url").slice(0, 24);
function signedOk(batchId, k) {
  if (!secret() || !batchId || !k) return false;
  const a = Buffer.from(sign(batchId)), b = Buffer.from(String(k));
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

/** Link gửi vào Discord. null = bot chưa có địa chỉ công khai. */
function sorterUrl(batchId) {
  const base = (process.env.PUBLIC_BASE_URL || "").replace(/\/$/, "");
  return base && secret() ? `${base}${PREFIX}/?batch=${encodeURIComponent(batchId)}&k=${sign(batchId)}` : null;
}

async function pool(items, n, fn) {
  const out = new Array(items.length);
  let i = 0;
  await Promise.all(Array.from({ length: Math.min(n, items.length) }, async () => { while (i < items.length) { const k = i++; out[k] = await fn(items[k], k); } }));
  return out;
}

async function readBody(req, max) {
  const chunks = [];
  let size = 0;
  for await (const c of req) {
    size += c.length;
    if (size > max) throw new UserError("Dữ liệu gửi lên quá lớn.", 413);
    chunks.push(c);
  }
  return Buffer.concat(chunks);
}
async function readJson(req) {
  try { return JSON.parse((await readBody(req, 1024 * 1024)).toString("utf8")); }
  catch (e) { if (e instanceof UserError) throw e; throw new UserError("Dữ liệu gửi lên bị hỏng."); }
}

function createSorter({ sheets, drive, queueSheetId, shopName, onSaved, cancelledRowNums = new Set() }) {
  // folder_id → { ts, files } | { ts, error }. Giữ ngắn: người dùng hay thêm ảnh vào folder rồi tải lại trang.
  const folders = new Map();
  const fileMeta = new Map(); // fileId → { name, thumbnailLink }

  async function mediaOfFolder(folderId, fresh) {
    const hit = folders.get(folderId);
    if (hit && !fresh && Date.now() - hit.ts < MEDIA_TTL_MS) return hit;
    let entry;
    try { entry = { ts: Date.now(), files: await listMediaFiles(drive, folderId) }; }
    catch (e) { entry = { ts: Date.now(), files: [], error: e.message }; }
    folders.set(folderId, entry);
    for (const f of entry.files) fileMeta.set(f.id, f);
    return entry;
  }

  async function batchRows(batchId) {
    const { items } = await fetchAllJobs(sheets, { queueSheetId });
    const rows = items.filter((j) => j.batch_id === batchId);
    if (!rows.length) throw new UserError("Không tìm thấy đợt đăng này trong sheet QUEUE.", 404);
    for (const r of rows) store.learn(parsePlan(r.media_plan));
    return rows;
  }

  // batchId → Set fileId. Trang mở cả trăm ảnh, không thể mỗi ảnh một lần đọc sheet.
  const allowed = new Map();
  async function allowedFiles(batchId) {
    const hit = allowed.get(batchId);
    if (hit && Date.now() - hit.ts < MEDIA_TTL_MS) return hit.ids;
    const rows = await batchRows(batchId);
    const lists = await pool(rows, 6, (r) => mediaOfFolder(r.folder_id));
    return remember(batchId, lists);
  }
  function remember(batchId, lists) {
    const ids = new Set(lists.flatMap((l) => l.files.map((f) => f.id)));
    allowed.set(batchId, { ts: Date.now(), ids });
    if (allowed.size > 50) allowed.delete(allowed.keys().next().value);
    return ids;
  }
  async function checkFile(batchId, id) {
    if (!id || !FILE_ID.test(id) || !(await allowedFiles(batchId)).has(id)) throw new UserError("Ảnh này không thuộc đợt đăng.", 404);
  }

  const json = (res, data, status = 200) => {
    res.statusCode = status;
    res.setHeader("Content-Type", "application/json; charset=utf-8");
    res.setHeader("Cache-Control", "no-store");
    res.end(JSON.stringify(data));
  };

  async function apiBatch(batchId, res) {
    const rows = await batchRows(batchId);
    const lists = await pool(rows, 6, (r) => mediaOfFolder(r.folder_id, true));
    remember(batchId, lists);
    const now = Date.now();
    const plans = rows.map((r) => parsePlan(r.media_plan));
    const still = await store.present(drive, plans.flatMap((p) => Object.values(p?.renders ?? {})));
    const posts = rows.map((r, i) => {
      const plan = plans[i];
      const renders = Object.entries(plan?.renders ?? {});
      const kept = renders.filter(([, id]) => still.has(id));
      return {
        key: rowKey(r), sku: r.sku, time: timeOf(r.scheduled_time), status: r.status, permalink: r.ig_permalink,
        locked: !isEditable(r, now), skipped: r.status.startsWith("CANCELLED"),
        media: orderedMedia(lists[i].files, plan).map((f) => ({ id: f.id, name: f.name, video: isVideoName(f.name) })),
        ui: plan?.ui ?? null, renders: Object.fromEntries(kept),
        lost: kept.length < renders.length, // ảnh đổi nền không còn (chưa nối Drive mà bot khởi động lại, hoặc bị xoá): phải làm lại
        error: lists[i].error ?? null,
      };
    }).sort((a, b) => a.time - b.time);
    json(res, { shop: shopName(rows[0].shop), posts, canCut: posterCut.enabled(), persistent: store.persistent() });
  }

  async function accessToken() { const t = await drive.context?._options?.auth?.getAccessToken?.(); return typeof t === "string" ? t : t?.token; }

  const cacheable = (res) => { res.setHeader("Cache-Control", "private, max-age=86400"); res.setHeader("X-Content-Type-Options", "nosniff"); };

  async function apiThumb(id, res) {
    let f = fileMeta.get(id);
    for (let i = 0; i < 2; i++) {
      if (f?.thumbnailLink) {
        const url = f.thumbnailLink.replace(/=s\d+(-[a-z0-9]+)*$/i, "=s900");
        // token chỉ gửi cho máy chủ của Google
        const token = /^https:\/\/[^/]+\.(googleusercontent|google)\.com\//.test(url) ? await accessToken().catch(() => null) : null;
        const r = await axios.get(url, { responseType: "arraybuffer", timeout: 20000, validateStatus: () => true, headers: token ? { Authorization: `Bearer ${token}` } : {} }).catch(() => null);
        if (r?.status === 200 && /^image\//.test(r.headers["content-type"] || "")) {
          res.statusCode = 200; res.setHeader("Content-Type", r.headers["content-type"]); cacheable(res);
          return res.end(Buffer.from(r.data));
        }
      }
      if (i === 0) { // link ảnh nhỏ của Drive chỉ sống vài giờ ⇒ xin lại
        const m = await drive.files.get({ fileId: id, fields: "id,name,thumbnailLink", supportsAllDrives: true }).catch(() => null);
        if (!m?.data?.thumbnailLink) break;
        f = { ...f, ...m.data }; fileMeta.set(id, f);
      }
    }
    if (isVideoName(f?.name)) throw new UserError("Drive chưa có ảnh nhỏ của video này.", 404);
    return stream(id, null, res);
  }

  async function stream(id, range, res) {
    const r = await drive.files.get({ fileId: id, alt: "media", supportsAllDrives: true }, { responseType: "stream", ...(range ? { headers: { Range: range } } : {}) });
    res.statusCode = r.status === 206 ? 206 : 200;
    // googleapis trả headers kiểu object thường hoặc kiểu Headers tuỳ phiên bản
    const head = (k) => (typeof r.headers?.get === "function" ? r.headers.get(k) : r.headers?.[k]);
    const video = isVideoName(fileMeta.get(id)?.name);
    res.setHeader("Content-Type", video ? "video/mp4" : "image/jpeg");
    for (const k of ["content-length", "content-range"]) if (head(k)) res.setHeader(k, head(k));
    if (video) res.setHeader("Accept-Ranges", "bytes");
    cacheable(res);
    r.data.on("error", () => res.destroy());
    res.on("close", () => r.data.destroy?.());
    r.data.pipe(res);
  }

  async function apiSave(batchId, req, res) {
    const body = await readJson(req);
    if (!Array.isArray(body.posts) || body.posts.length > 500) throw new UserError("Danh sách bài không hợp lệ.");
    await ensurePlanColumn(sheets, { queueSheetId });
    const rows = await batchRows(batchId);
    const lists = new Map();
    await pool(rows, 6, async (r) => lists.set(rowKey(r), await mediaOfFolder(r.folder_id)));
    const updates = buildSave({ rows, posts: body.posts, mediaOf: (r) => lists.get(rowKey(r)).files, nowMs: Date.now(), driveOf: store.driveId });
    const bad = updates.find((u) => !u.skip && !lists.get(rowKey(u.row)).files.length);
    if (bad) throw new UserError(`Bài ${bad.row.sku} chưa đăng được: ${lists.get(rowKey(bad.row)).error || "folder trống"}. Sửa folder hoặc bỏ bài này.`);
    const renders = updates.flatMap((u) => u.renders);
    if ((await store.present(drive, renders)).size < new Set(renders).size) throw new UserError("Bot thiếu vài ảnh đã đổi nền. Bấm Lên lịch lại lần nữa.", 409);
    await Promise.all(renders.map((id) => store.touch(id)));
    // Tick có thể đang chạy: bài vừa bỏ thì chặn luôn trong RAM, bài lấy lại thì gỡ chặn
    for (const u of updates) { if (u.skip) cancelledRowNums.add(u.row.rowNum); else cancelledRowNums.delete(u.row.rowNum); }
    await updateRows(sheets, { queueSheetId, rows: updates.map((u) => ({ rowNum: u.row.rowNum, patch: u.patch })) });
    console.log(`[SORTER] batch=${batchId} lưu ${updates.length} bài, ${renders.length} ảnh đổi nền`);
    // Từ đây lịch ĐÃ ghi xong — báo Discord hỏng cũng không được trả lỗi (người dùng sẽ tưởng chưa lưu)
    const notified = await onSaved(batchId).then(() => true, (e) => { console.error(`[SORTER] báo Discord hỏng: ${e.message}`); return false; });
    json(res, { ok: true, kept: updates.filter((u) => !u.skip).length, skipped: updates.filter((u) => u.skip).length, notified });
  }

  async function api(name, arg, batchId, req, res, query) {
    const route = `${req.method} ${name}`;
    if (route === "GET batch") return apiBatch(batchId, res);
    if (route === "POST save") return apiSave(batchId, req, res);
    if (route === "POST missing") {
      const { ids } = await readJson(req);
      const ask = (Array.isArray(ids) ? ids : []).filter(store.isRenderId);
      const ok = await store.present(drive, ask);
      return json(res, { missing: ask.filter((id) => !ok.has(id)) });
    }
    if (route === "PUT render") {
      if (!store.isRenderId(arg || "")) throw new UserError("Mã ảnh không hợp lệ.");
      const b = await readBody(req, MAX_RENDER_BYTES);
      const n = b.length;
      if (n < 1000 || b[0] !== 0xff || b[1] !== 0xd8 || b[n - 2] !== 0xff || b[n - 1] !== 0xd9) throw new UserError("Ảnh gửi lên không phải JPG còn nguyên vẹn.");
      await store.saveRender(drive, arg, b, query.get("sku"));
      return json(res, { ok: true });
    }
    if (route === "GET render") { // bài đã đăng / đang khoá: xem lại đúng bản đã đăng
      const b = store.isRenderId(arg || "") ? await store.readRender(drive, arg) : null;
      if (!b) throw new UserError("Ảnh này không còn nữa.", 404);
      res.statusCode = 200; res.setHeader("Content-Type", "image/jpeg"); cacheable(res);
      return res.end(b);
    }
    if (["GET thumb", "GET photo", "GET video", "GET cut"].includes(route)) {
      await checkFile(batchId, arg);
      if (name === "thumb") return apiThumb(arg, res);
      if (name === "cut") {
        const c = await posterCut.getCut(arg);
        res.statusCode = 200; res.setHeader("Content-Type", c.type); cacheable(res);
        return res.end(c.body);
      }
      return stream(arg, name === "video" ? req.headers.range : null, res);
    }
    throw new UserError("Không có đường này.", 404);
  }

  function serveFile(rel, res) {
    const f = path.join(DIST, rel);
    if (!f.startsWith(DIST + path.sep) || !fs.existsSync(f) || !fs.statSync(f).isFile()) { res.statusCode = 404; return res.end("not found"); }
    const ext = path.extname(f);
    res.statusCode = 200;
    res.setHeader("Content-Type", TYPES[ext] || "application/octet-stream");
    res.setHeader("X-Content-Type-Options", "nosniff");
    res.setHeader("Referrer-Policy", "no-referrer"); // link có chữ ký: đừng để lộ sang trang khác
    res.setHeader("X-Frame-Options", "DENY");
    res.setHeader("Cache-Control", rel.startsWith("assets/") ? "public, max-age=31536000, immutable" : "no-cache");
    fs.createReadStream(f).pipe(res);
  }

  async function handle(req, res, url) {
    const rel = decodeURIComponent(url.pathname.slice(PREFIX.length));
    if (!rel) { res.statusCode = 302; res.setHeader("Location", `${PREFIX}/${url.search}`); return res.end(); }
    const m = /^\/api\/([a-z]+)(?:\/([A-Za-z0-9_-]+))?$/.exec(rel);
    if (!m) return req.method === "GET" ? serveFile(rel === "/" ? "index.html" : rel.slice(1), res) : ((res.statusCode = 405), res.end());
    try {
      const batchId = url.searchParams.get("batch") || "";
      if (!signedOk(batchId, url.searchParams.get("k"))) throw new UserError("Link không đúng. Hãy mở lại link trong Discord.", 403);
      await api(m[1], m[2], batchId, req, res, url.searchParams);
    } catch (e) {
      if (!(e instanceof UserError)) console.error(`[SORTER] ${req.method} ${url.pathname}: ${e.message}`);
      if (res.headersSent) return res.destroy();
      json(res, { error: e instanceof UserError ? e.message : `Bot gặp lỗi: ${String(e.message).slice(0, 200)}` }, e.status && e instanceof UserError ? e.status : 500);
    }
  }

  return { handle };
}

module.exports = { createSorter, sorterUrl, sign, PREFIX };
