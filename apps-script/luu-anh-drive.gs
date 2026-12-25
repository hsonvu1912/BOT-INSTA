/**
 * Cất ảnh bìa đã đổi nền của bot insta vào một folder riêng trên Drive của bạn.
 * Bot đăng nhập bằng tài khoản dịch vụ, Google không cho loại đó tạo file trong Drive cá nhân ⇒ script này tạo hộ.
 *
 * Cài: script.google.com → New project → dán cả file này → Deploy → New deployment → Web app
 *      → Execute as: Me, Who has access: Anyone → Deploy → chép link /exec vào biến DRIVE_SAVE_URL của bot trên Railway.
 * Ai có link chỉ THÊM được ảnh JPG đúng dạng tên vào folder này; script không đọc, không sửa, không xoá gì khác.
 * Coi link như mật khẩu, đừng gửi cho người khác.
 */
const TEN_FOLDER = 'Ảnh bìa đổi nền (bot insta)';

function doGet() {
  return ContentService.createTextOutput('OK. Script đang chạy. Dán link này vào biến DRIVE_SAVE_URL trên Railway.');
}

function doPost(e) {
  try {
    const d = JSON.parse(e.postData.contents);
    if (!/^[^\/\\<>:"|?*]{0,60}nen-[a-f0-9]{32}\.jpg$/.test(d.name)) throw new Error('Tên ảnh không hợp lệ');
    const bytes = Utilities.base64Decode(d.data);
    if ((bytes[0] & 255) !== 0xff || (bytes[1] & 255) !== 0xd8) throw new Error('Không phải ảnh JPG');
    const folder = layFolder(d.bot);
    // bot gửi lại vì rớt mạng thì dùng bản đã có, không tạo trùng
    const cu = folder.getFilesByName(d.name);
    while (cu.hasNext()) { const f = cu.next(); if (!f.isTrashed()) return tra({ id: f.getId() }); }
    return tra({ id: folder.createFile(Utilities.newBlob(bytes, 'image/jpeg', d.name)).getId() });
  } catch (err) {
    return tra({ error: String((err && err.message) || err) });
  }
}

/** Folder nhớ theo id: bạn đổi tên hay dời chỗ đều được. Xoá folder thì lần sau script tạo cái mới. */
function layFolder(bot) {
  const khoa = LockService.getScriptLock();
  khoa.waitLock(30000);
  try {
    const nho = PropertiesService.getScriptProperties();
    const id = nho.getProperty('FOLDER');
    if (id) { try { const f = DriveApp.getFolderById(id); if (!f.isTrashed()) return f; } catch (err) { /* đã xoá hẳn */ } }
    // cho bot xem folder; chỉ nhận tài khoản dịch vụ, và nhớ tài khoản đầu tiên
    const email = nho.getProperty('BOT') || (/^[^@\s]+@[^@\s]+\.iam\.gserviceaccount\.com$/.test(bot) ? bot : '');
    const f = DriveApp.createFolder(TEN_FOLDER);
    if (email) { f.addViewer(email); nho.setProperty('BOT', email); }
    nho.setProperty('FOLDER', f.getId());
    return f;
  } finally {
    khoa.releaseLock();
  }
}

function tra(o) {
  return ContentService.createTextOutput(JSON.stringify(o)).setMimeType(ContentService.MimeType.JSON);
}
