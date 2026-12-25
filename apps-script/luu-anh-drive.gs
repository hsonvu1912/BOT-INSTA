/**
 * Cất ảnh bìa đã đổi nền của bot insta vào một folder riêng trên Drive của bạn.
 * Bot đăng nhập bằng tài khoản dịch vụ, Google không cho loại đó tạo file trong Drive cá nhân ⇒ script này tạo hộ.
 *
 * Cài BẰNG TÀI KHOẢN CHỦ FOLDER (folder cha ghi ở CHA bên dưới): script.google.com → New project → dán cả file này → Deploy → New deployment → Web app
 *      → Execute as: Me, Who has access: Anyone → Deploy → chép link /exec vào biến DRIVE_SAVE_URL của bot trên Railway.
 * Ai có link chỉ THÊM được ảnh JPG đúng dạng tên vào folder này; script không đọc, không sửa, không xoá gì khác.
 * Coi link như mật khẩu, đừng gửi cho người khác.
 */
const CHA = ['1. Ảnh', 'NỘI THẤT']; // folder cha, đúng tên trên Drive
const TEN_FOLDER = 'ảnh thay nền';

function doGet() {
  // mở link bằng trình duyệt để tự kiểm tra ngay sau khi cài: tạo folder thật, nên sai tài khoản là lộ ra liền
  let s;
  try { layFolder(''); s = 'OK. Ảnh sẽ được lưu vào: ' + CHA.concat(TEN_FOLDER).join(' / ') + '. Dán link này vào biến DRIVE_SAVE_URL trên Railway.'; }
  catch (err) { s = 'CHƯA ĐƯỢC. ' + err.message; }
  return ContentService.createTextOutput(s);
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

/** Folder cha theo đường dẫn CHA, tìm theo tên. Không thấy thì báo lỗi, không tự đặt ảnh ra chỗ khác. */
function layCha() {
  const giong = (x, y) => x.normalize('NFC').trim().toLowerCase() === y.normalize('NFC').trim().toLowerCase();
  const ten = CHA[CHA.length - 1];
  const ds = [];
  // tên gõ trên máy Mac có thể lưu dấu tiếng Việt kiểu tách rời (NFD): tìm cả hai kiểu
  for (const t of new Set([ten.normalize('NFC'), ten.normalize('NFD')])) for (const i = DriveApp.getFoldersByName(t); i.hasNext(); ) ds.push(i.next());
  for (const f of ds) {
    let o = f, dung = !f.isTrashed();
    for (let i = CHA.length - 2; dung && i >= 0; i--) {
      const p = o.getParents();
      dung = p.hasNext() && giong((o = p.next()).getName(), CHA[i]);
    }
    if (dung) return f;
  }
  throw new Error('Không thấy folder ' + CHA.join(' / ') + ' trong Drive này. Script phải chạy bằng tài khoản chủ folder đó.');
}

/** Folder nhớ theo id nên đổi tên hay dời chỗ đều được. Có sẵn folder trùng tên thì dùng luôn; xoá rồi thì tạo lại. */
function layFolder(bot) {
  const khoa = LockService.getScriptLock();
  khoa.waitLock(30000);
  try {
    const nho = PropertiesService.getScriptProperties();
    const id = nho.getProperty('FOLDER');
    let f = null;
    if (id) { try { const x = DriveApp.getFolderById(id); if (!x.isTrashed()) f = x; } catch (err) { /* đã xoá hẳn */ } }
    if (!f) {
      const cha = layCha();
      const san = cha.getFoldersByName(TEN_FOLDER);
      while (!f && san.hasNext()) { const x = san.next(); if (!x.isTrashed()) f = x; }
      if (!f) {
        try { f = cha.createFolder(TEN_FOLDER); }
        catch (err) { throw new Error('Tài khoản cài script không có quyền thêm vào ' + CHA.join(' / ') + '. Hãy cài lại bằng tài khoản chủ folder đó. (' + err.message + ')'); }
      }
      nho.setProperty('FOLDER', f.getId());
    }
    // cho bot xem folder; chỉ nhận tài khoản dịch vụ, và nhớ tài khoản đầu tiên
    const email = nho.getProperty('BOT') || (/^[^@\s]+@[^@\s]+\.iam\.gserviceaccount\.com$/.test(bot) ? bot : '');
    if (email && nho.getProperty('DA_CHIA_SE') !== f.getId()) {
      f.addViewer(email);
      nho.setProperty('BOT', email);
      nho.setProperty('DA_CHIA_SE', f.getId());
    }
    return f;
  } finally {
    khoa.releaseLock();
  }
}

function tra(o) {
  return ContentService.createTextOutput(JSON.stringify(o)).setMimeType(ContentService.MimeType.JSON);
}
