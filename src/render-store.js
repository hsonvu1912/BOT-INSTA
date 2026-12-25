/**
 * render-store — cất hai thứ: ảnh ĐÃ ĐỔI NỀN chờ tới giờ đăng ("render"), và đường cắt nền để khỏi nhờ cắt lại ("cut").
 *
 * Đĩa của Railway mất sạch mỗi lần bot khởi động lại, nên ảnh đổi nền được cất vào folder riêng trên Drive
 * (src/drive-save.js, biến DRIVE_SAVE_URL); đĩa chỉ là bản gần tay. Chưa nối Drive thì nằm trên đĩa: RENDER_DIR hoặc Volume
 * của Railway là bền; không có gì thì vẫn chạy nhưng `persistent()` = false để trang sắp xếp nhắc người dùng.
 */
const fs = require("fs");
const fsp = require("fs/promises");
const os = require("os");
const path = require("path");
const { RENDER_ID, FILE_ID } = require("./plan");
const driveSave = require("./drive-save");

const KEEP_MS = 45 * 24 * 60 * 60 * 1000;
const env = (k) => (process.env[k] || "").trim();

const persistent = () => !!(driveSave.enabled() || env("RENDER_DIR") || env("RAILWAY_VOLUME_MOUNT_PATH"));
function root() {
  if (env("RENDER_DIR")) return env("RENDER_DIR");
  if (env("RAILWAY_VOLUME_MOUNT_PATH")) return path.join(env("RAILWAY_VOLUME_MOUNT_PATH"), "sap-xep");
  return path.join(os.tmpdir(), "bot-insta-sap-xep");
}

const isRenderId = (id) => RENDER_ID.test(id);
function fileOf(kind, id) {
  if (kind === "render" ? !RENDER_ID.test(id) : !FILE_ID.test(id)) throw new Error("mã file không hợp lệ");
  return path.join(root(), kind, id);
}

/** Ghi ra file tạm rồi đổi tên: bot tắt giữa chừng không để lại file cụt. */
async function write(kind, id, buf) {
  const f = fileOf(kind, id);
  await fsp.mkdir(path.dirname(f), { recursive: true });
  const tmp = `${f}.${process.pid}.${Date.now()}.tmp`;
  await fsp.writeFile(tmp, buf);
  await fsp.rename(tmp, f);
}
async function read(kind, id) {
  try { return await fsp.readFile(fileOf(kind, id)); }
  catch (e) { if (e.code === "ENOENT") return null; throw e; }
}
const has = (kind, id) => fs.existsSync(fileOf(kind, id));

// ===== Ảnh đã đổi nền =====
const onDrive = new Map(); // mã ảnh → id file trên Drive. Nằm trong kế hoạch của từng bài ở sheet nên bot khởi động lại vẫn biết.
const learn = (plan) => { for (const [id, f] of Object.entries(plan?.drive || {})) onDrive.set(id, f); };
const driveId = (id) => onDrive.get(id);

async function saveRender(drive, id, buf, sku) {
  if (!driveSave.enabled()) return write("render", id, buf);
  const tag = String(sku || "").replace(/[^\p{L}\p{N}_-]/gu, "").slice(0, 40);
  onDrive.set(id, await driveSave.save(drive, `${tag ? `${tag} ` : ""}${id}.jpg`, buf));
  await write("render", id, buf).catch(() => {});
}
/** null = không còn */
async function readRender(drive, id) {
  const hit = await read("render", id).catch(() => null);
  if (hit || !onDrive.has(id)) return hit;
  return driveSave.load(drive, onDrive.get(id));
}
/** Những mã nào còn dùng được tới giờ đăng. Đã nối Drive thì phải CÒN TRÊN DRIVE, bản trên đĩa không tính. */
async function present(drive, ids) {
  const ok = await Promise.all(ids.map((id) => (onDrive.has(id) ? driveSave.alive(drive, onDrive.get(id)) : !driveSave.enabled() && has("render", id))));
  return new Set(ids.filter((_, i) => ok[i]));
}

/** Bài vừa lên lịch dùng lại ảnh cũ ⇒ tính tuổi lại từ hôm nay, kẻo bị dọn trước giờ đăng. */
async function touch(id) { const t = new Date(); await fsp.utimes(fileOf("render", id), t, t).catch(() => {}); }

async function cleanup(now = Date.now()) {
  let n = 0;
  for (const kind of ["render", "cut"]) {
    const dir = path.join(root(), kind);
    for (const name of await fsp.readdir(dir).catch(() => [])) {
      const f = path.join(dir, name);
      const st = await fsp.stat(f).catch(() => null);
      if (st && now - st.mtimeMs > KEEP_MS) { await fsp.unlink(f).catch(() => {}); n++; }
    }
  }
  if (n) console.log(`[SORTER] Dọn ${n} file ảnh cũ`);
}

module.exports = { persistent, root, isRenderId, write, read, has, touch, cleanup, learn, driveId, saveRender, readRender, present };
