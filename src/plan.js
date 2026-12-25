/**
 * plan — KẾ HOẠCH ẢNH của một bài: slide nào đứng đầu (ảnh bìa), thứ tự slide, ảnh nào đăng bằng bản đã đổi nền.
 * Trang sắp xếp (src/sorter.js) ghi, tick đọc lúc đăng. Nằm ở cột R (media_plan) của sheet QUEUE, dạng JSON.
 * File này THUẦN: không gọi mạng, không đọc đĩa.
 */

const { DateTime } = require("luxon");

const RENDER_ID = /^nen-[a-f0-9]{32}$/; // mã ảnh đã đổi nền, xem src/render-store.js
const FILE_ID = /^[A-Za-z0-9_-]{1,128}$/;

function isVideoName(name) { return /\.mp4$/i.test(name || ""); }

/**
 * Thứ tự mặc định khi chưa ai xếp tay: ẢNH đầu tiên làm bìa (ảnh bìa là ảnh được đổi nền), VIDEO đứng thứ hai,
 * rồi tới các ảnh còn lại. Folder chỉ có ảnh hoặc chỉ có video thì giữ nguyên thứ tự tên file.
 */
function defaultOrder(mediaFiles) {
  const videos = mediaFiles.filter((f) => isVideoName(f.name));
  const [cover, ...images] = mediaFiles.filter((f) => !isVideoName(f.name));
  return videos.length && cover ? [cover, ...videos, ...images] : mediaFiles;
}

/** Ô trống, chữ gõ tay, JSON hỏng ⇒ null = đăng theo thứ tự mặc định. */
function parsePlan(cell) {
  if (!cell || String(cell)[0] !== "{") return null;
  let p;
  try { p = JSON.parse(cell); } catch { return null; }
  if (!p || p.v !== 1 || !Array.isArray(p.order)) return null;
  const renders = {};
  for (const [id, r] of Object.entries(p.renders || {})) if (FILE_ID.test(id) && RENDER_ID.test(r)) renders[id] = r;
  const drive = {}; // mã ảnh đổi nền → file của nó trên Drive
  for (const [r, id] of Object.entries(p.drive || {})) if (RENDER_ID.test(r) && FILE_ID.test(id)) drive[r] = id;
  return { v: 1, order: p.order.filter((id) => FILE_ID.test(id)), renders, drive, ui: p.ui && typeof p.ui === "object" ? p.ui : {} };
}

/**
 * Thứ tự ĐĂNG THẬT. Folder Drive có thể đổi sau khi lưu kế hoạch: file đã xoá thì bỏ, file mới thì xếp cuối.
 * Mỗi phần tử có `mediaId` = thứ gửi cho Instagram (bản đổi nền nếu có, không thì file gốc).
 */
function orderedMedia(mediaFiles, plan) {
  const base = defaultOrder(mediaFiles);
  let list = base;
  if (plan) {
    const byId = new Map(base.map((f) => [f.id, f]));
    list = [];
    for (const id of plan.order) { const f = byId.get(id); if (f) { list.push(f); byId.delete(id); } }
    list.push(...byId.values());
  }
  return list.map((f) => ({ ...f, mediaId: (plan && !isVideoName(f.name) && plan.renders[f.id]) || f.id }));
}

/** Trạng thái còn sửa được. PENDING sắp tới giờ thì khoá: tick có thể đã cầm bài đó trên tay. */
const LOCK_BEFORE_MS = 2 * 60 * 1000;
const ZONE = "Asia/Ho_Chi_Minh";
const timeOf = (iso) => { const t = DateTime.fromISO(String(iso || "").trim(), { zone: ZONE }); return t.isValid ? t.toMillis() : 0; };
const SKIP_MARK = "Bỏ trong trình sắp xếp";
function isEditable(row, nowMs) {
  if (row.status === "DRAFT" || row.status === "GIVE_UP") return true;
  if (row.status === "CANCELLED") return row.last_error === SKIP_MARK;
  if (row.status === "PENDING") return timeOf(row.scheduled_time) - nowMs > LOCK_BEFORE_MS;
  return false;
}

/**
 * Chỉnh ảnh lâu quá thì giờ hẹn có thể đã qua. Để nguyên thì tick đăng dồn cả loạt trong một phút ⇒ dời khung đã qua
 * lên "2 phút nữa", các khung sau giữ nguyên nếu còn kịp, không thì cách nhau như cũ (tối đa 5 phút).
 */
const START_IN_MS = 2 * 60 * 1000, GAP_MS = 5 * 60 * 1000;
function liveSlots(slots, nowMs) {
  let prev = null;
  return slots.map((s, i) => {
    const t = prev === null ? (s > nowMs ? s : nowMs + START_IN_MS) : Math.max(s, prev + Math.min(s - slots[i - 1], GAP_MS));
    prev = t;
    return t;
  });
}

/**
 * Tính các ô cần ghi khi bấm "Lên lịch". Giờ đăng là các KHUNG có sẵn của batch: bài giữ lại nhận khung sớm nhất trước,
 * theo đúng thứ tự người dùng xếp. Bài khoá (đang đăng / đã đăng) không đụng tới.
 * @param rows   dòng của batch, vừa đọc lại từ sheet
 * @param posts  [{ key, skip, order, renders, ui }] theo thứ tự đăng
 * @param mediaOf (row) => danh sách file thật của bài
 * @param driveOf (mã ảnh đổi nền) => id file trên Drive, nếu cất ở Drive
 */
function buildSave({ rows, posts, mediaOf, nowMs, driveOf = () => undefined }) {
  const byKey = new Map(rows.map((r) => [rowKey(r), r]));
  const seen = new Set();
  const picked = [];
  for (const p of posts) {
    const row = byKey.get(p.key);
    if (!row || seen.has(p.key)) throw new UserError("Danh sách bài đã thay đổi. Tải lại trang rồi thử lại.", 409);
    seen.add(p.key);
    if (p.locked) continue; // lúc mở trang bài này đã khoá ⇒ người dùng không sửa gì, kể cả khi giờ nó vừa hỏng
    if (!isEditable(row, nowMs)) {
      throw new UserError(`Bài ${row.sku} đang hoặc đã đăng nên không sửa được nữa. Tải lại trang rồi thử lại.`, 409);
    }
    picked.push({ p, row });
  }
  const missed = rows.filter((r) => isEditable(r, nowMs) && !seen.has(rowKey(r)));
  if (missed.length) throw new UserError("Danh sách bài đã thay đổi. Tải lại trang rồi thử lại.", 409);

  const original = picked.map((x) => x.row.scheduled_time).sort((a, b) => timeOf(a) - timeOf(b));
  const kept = picked.filter((x) => !x.p.skip);
  const skipped = picked.filter((x) => x.p.skip);
  if (!kept.length && !skipped.length) throw new UserError("Không còn bài nào để lên lịch.", 409);

  const live = liveSlots(original.slice(0, kept.length).map(timeOf), nowMs);
  const slots = original.map((iso, i) => (i >= live.length || live[i] === timeOf(iso) ? iso : DateTime.fromMillis(live[i], { zone: ZONE }).toISO()));

  const updates = [];
  kept.forEach(({ p, row }, i) => {
    const media = mediaOf(row);
    const plan = cleanPlan(p, media, row.sku, driveOf);
    updates.push({ row, skip: false, renders: Object.values(plan.renders), patch: {
      scheduled_time: slots[i], status: "PENDING", attempts: 0, last_error: "",
      first_media_id: orderedMedia(media, plan)[0]?.id || "", media_plan: JSON.stringify(plan),
    } });
  });
  skipped.forEach(({ row }, i) => {
    updates.push({ row, skip: true, renders: [], patch: { scheduled_time: slots[kept.length + i], status: "CANCELLED", last_error: SKIP_MARK } });
  });
  return updates;
}

function cleanPlan(p, media, sku, driveOf) {
  const ids = new Set(media.map((f) => f.id));
  const order = Array.isArray(p.order) ? p.order.filter((id) => ids.has(id)) : [];
  if (new Set(order).size !== order.length) throw new UserError(`Thứ tự ảnh của ${sku} bị lặp.`);
  const renders = {};
  for (const [id, r] of Object.entries(p.renders || {})) {
    if (!ids.has(id)) continue;
    if (!RENDER_ID.test(r)) throw new UserError(`Mã ảnh đổi nền của ${sku} không hợp lệ.`);
    renders[id] = r;
  }
  const drive = Object.fromEntries(Object.values(renders).map((r) => [r, driveOf(r)]).filter(([, id]) => id));
  const ui = p.ui && typeof p.ui === "object" ? p.ui : {};
  // nét sửa đường cắt nằm trong ui; cả ô Google Sheet chỉ chứa được 50 000 ký tự
  if (JSON.stringify(ui).length > 20000) throw new UserError(`Lựa chọn của ${sku} quá dài.`);
  return { v: 1, order: orderedMedia(media, { order, renders: {} }).map((f) => f.id), renders, ...(Object.keys(drive).length && { drive }), ui };
}

/** Nhận diện dòng kể cả khi sheet bị chèn / xoá hàng: giờ tạo (tới mili giây) + folder. */
const rowKey = (row) => `${row.created_at}|${row.folder_id}`;

/** Lỗi có lời giải thích cho người dùng (khác với lỗi kỹ thuật). */
class UserError extends Error { constructor(msg, status = 400) { super(msg); this.status = status; } }

module.exports = { RENDER_ID, FILE_ID, SKIP_MARK, isVideoName, defaultOrder, parsePlan, orderedMedia, isEditable, timeOf, liveSlots, buildSave, rowKey, UserError };
