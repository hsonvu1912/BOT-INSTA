/**
 * render-store — cất trên đĩa hai thứ: ảnh ĐÃ ĐỔI NỀN chờ tới giờ đăng, và đường cắt nền (khỏi nhờ cắt lại).
 *
 * Đĩa thường của Railway mất sạch mỗi lần bot khởi động lại ⇒ phải gắn Volume. Railway tự đặt biến
 * RAILWAY_VOLUME_MOUNT_PATH khi có Volume; chạy chỗ khác thì đặt RENDER_DIR.
 * Không có ổ bền thì vẫn chạy (thư mục tạm) nhưng `persistent()` = false để trang sắp xếp nhắc người dùng.
 */
const fs = require("fs");
const fsp = require("fs/promises");
const os = require("os");
const path = require("path");
const { RENDER_ID, FILE_ID } = require("./plan");

const KEEP_MS = 45 * 24 * 60 * 60 * 1000;
const env = (k) => (process.env[k] || "").trim();

const persistent = () => !!(env("RENDER_DIR") || env("RAILWAY_VOLUME_MOUNT_PATH"));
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

module.exports = { persistent, root, isRenderId, write, read, has, touch, cleanup };
