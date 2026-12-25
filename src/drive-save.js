/**
 * drive-save — cất ảnh ĐÃ ĐỔI NỀN vào một folder riêng trên Drive của chủ shop.
 *
 * Tài khoản dịch vụ của bot không có dung lượng Drive nên không tự tạo file trong Drive cá nhân được. TẠO file thì nhờ
 * Apps Script chạy bằng tài khoản chủ Drive (apps-script/luu-anh-drive.gs, link ở biến DRIVE_SAVE_URL); script tự chia sẻ
 * folder cho bot, nên lúc ĐĂNG bot đọc thẳng qua Drive API như mọi ảnh khác, không phụ thuộc script nữa.
 */
const axios = require("axios");
const { botEmail } = require("./google");
const { FILE_ID, UserError } = require("./plan");

const url = () => (process.env.DRIVE_SAVE_URL || "").trim();
const enabled = () => !!url();
const wait = (ms) => new Promise((ok) => setTimeout(ok, ms));

/** @returns id file trên Drive. Gửi lại cùng tên là an toàn: script trả về file đã có. */
async function save(drive, name, buf) {
  let why = "";
  for (let i = 0; i < 3; i++) {
    if (i) await wait(1500);
    // validateStatus: không để axios ném lỗi mang theo link (link là chìa khoá)
    const r = await axios.post(url(), JSON.stringify({ name, bot: botEmail(), data: buf.toString("base64") }), {
      headers: { "Content-Type": "application/json" }, timeout: 60000, maxBodyLength: Infinity, validateStatus: () => true,
    }).catch((e) => ({ error: e.code || "mạng" }));
    if (r.data && typeof r.data === "object") {
      if (FILE_ID.test(r.data.id || "")) { await mustRead(drive, r.data.id); return r.data.id; }
      why = r.data.error || "trả lời lạ"; continue;
    }
    why = r.error || `mã ${r.status}, không phải trả lời của script. Kiểm tra lại link và mục "Who has access: Anyone"`;
  }
  throw new UserError(`Chưa lưu được ảnh lên Drive (${String(why).slice(0, 200)}).`, 502);
}

/** Lộ ra ngay lúc lên lịch, đừng đợi tới giờ đăng mới biết bot không đọc được. */
async function mustRead(drive, id) {
  for (let i = 0; i < 4; i++) {
    if (i) await wait(1000 * i); // vừa chia sẻ folder, Google cần vài giây
    if (await alive(drive, id)) return;
  }
  throw new UserError(`Bot không đọc được folder ảnh đổi nền trên Drive. Hãy chia sẻ folder đó cho ${botEmail() || "email của bot"} (quyền Người xem).`, 502);
}

// không có quyền xem thì Drive cũng trả 404; 403 là quá tần suất, đừng tưởng nhầm là mất file
const gone = (e) => Number(e?.response?.status || e?.code || e?.status) === 404;
async function alive(drive, id) {
  try { return !(await drive.files.get({ fileId: id, fields: "id,trashed", supportsAllDrives: true })).data.trashed; }
  catch (e) { if (gone(e)) return false; throw e; }
}
/** null = file đã bị xoá */
async function load(drive, id) {
  if (!(await alive(drive, id))) return null;
  const b = Buffer.from((await drive.files.get({ fileId: id, alt: "media", supportsAllDrives: true }, { responseType: "arraybuffer" })).data);
  if (b[0] !== 0xff || b[1] !== 0xd8) throw new Error("ảnh đổi nền trên Drive bị hỏng");
  return b;
}

module.exports = { enabled, save, alive, load };
