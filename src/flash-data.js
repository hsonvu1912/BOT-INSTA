/**
 * flash-data — phần ĐỌC và SOẠN CHỮ của flash sale 24h: đề xuất trong báo cáo 11h, kho, ảnh bìa trên Drive, thông tin món.
 * Không đăng gì, không ghi gì. Luồng chính ở src/flash-sale.js.
 */
const { naturalSortByName, isJpeg } = require("./utils");

const nfc = (s) => String(s ?? "").normalize("NFC");
const tidy = (s) => nfc(s).replace(/\s+/g, " ").trim();
const money = (s) => Number(String(s ?? "").replace(/\D/g, "")) || 0;
const vnd = (n) => `${String(n).replace(/\B(?=(\d{3})+$)/g, ".")}đ`;
const skuKey = (s) => tidy(s).toUpperCase();

const MAX_ITEMS = 3; // số món trong một story
const MAX_OPTIONS = 3; // số phương án mỗi kỳ
const SKU = /^[\p{L}\p{M}\p{N}\u200e '._*()\/+-]{1,60}$/u; // mã món trong kho; chữ lạ (@, <, >, `…) thì bỏ

/**
 * Mỗi món trong báo cáo là một khối, cách nhau bằng dòng trống:
 *   **<tên>**[ (Burger)] ⏎ ~~<giá cũ>~~ → **<giá flash>** (…) ⏎ <ghi chú>[ · <MÃ>]
 * Món không có tên thì chính tên là mã. Món Burger bỏ qua (chưa làm cho Burger).
 */
function parseProposal(text) {
  const out = [];
  for (const block of nfc(text).split(/\n{2,}/)) {
    const m = /^\*\*(.+?)\*\*(.*)\n~~([\d.]+)đ~~ → \*\*([\d.]+)đ\*\*[^\n]*(?:\n(.*))?$/.exec(block.trim());
    if (!m || /\(Burger\)/.test(m[2])) continue;
    const note = m[5] || "", cut = note.lastIndexOf(" · ");
    const item = { sku: tidy(cut >= 0 ? note.slice(cut + 3) : m[1]), was: money(m[3]), sale: money(m[4]) };
    if (SKU.test(item.sku) && item.sale > 0 && item.sale < item.was) out.push(item);
  }
  return out.slice(0, MAX_ITEMS);
}

/* ===== Kho Màu Mè: cột giống scripts/fetch-data.mjs của website ===== */
const MONTH_TAB = /^TH[AÁ]NG\s+\d{1,2}(\s*\/\s*\d{4})?$/i;
const IN_STOCK = "Còn hàng";

function parseTab(rows) {
  const isNew = (rows[0] || []).some((h) => /THƯƠNG HIỆU|TÊN SẢN PHẨM/.test(nfc(h)));
  return rows.slice(1).map((r) => {
    const base = { sku: tidy(r[11]), stock: tidy(r[2]), price: money(r[23]), salePrice: money(r[24]) };
    if (isNew) return { ...base, brand: tidy(r[5]), name: tidy(r[6]), size: nfc(r[7]), category: tidy(r[8]), condition: tidy(r[9]), material: tidy(r[10]) };
    const lines = nfc(r[4]).split("\n").map((l) => l.trim()).filter(Boolean);
    const field = (re) => { const l = lines.find((x) => re.test(x)); return l ? l.slice(l.indexOf(":") + 1).trim() : ""; };
    return { ...base, brand: "", name: tidy(lines[0]), size: field(/^Kích thước:/i), category: field(/^Phân loại:/i), condition: field(/^Tình trạng:/i), material: field(/^Chất liệu:/i) };
  }).filter((x) => x.sku && x.name);
}

async function loadStock(sheets, spreadsheetId) {
  const meta = await sheets.spreadsheets.get({ spreadsheetId, fields: "sheets(properties(title))" });
  const tabs = (meta.data.sheets || []).map((s) => s.properties?.title).filter((t) => t && MONTH_TAB.test(nfc(t).trim()));
  if (!tabs.length) throw new Error("không thấy tab tháng nào trong kho");
  const r = await sheets.spreadsheets.values.batchGet({ spreadsheetId, ranges: tabs.map((t) => `'${t.replace(/'/g, "''")}'!A:Y`), majorDimension: "ROWS" });
  return (r.data.valueRanges || []).flatMap((v) => parseTab(v.values || []));
}

/** Ghép đề xuất với kho. Trả món còn bán được + lý do của món bị bỏ. Cùng mẫu còn cái khác thì vẫn bán được. */
function matchStock(items, stock) {
  const ok = [], dropped = [];
  for (const it of items) {
    const same = stock.filter((x) => skuKey(x.sku) === skuKey(it.sku));
    const row = same.find((x) => x.stock === IN_STOCK) || same[0];
    if (!row) { dropped.push({ sku: it.sku, why: "không thấy trong kho" }); continue; }
    const model = (x) => `${x.brand} ${x.name}`.trim().toLowerCase();
    const left = stock.filter((x) => x.stock === IN_STOCK && (skuKey(x.sku) === skuKey(it.sku) || (model(row).length > 5 && model(x) === model(row))));
    if (!left.length) { dropped.push({ sku: it.sku, title: titleOf(row), why: "đã hết hàng" }); continue; }
    // Giá đang bán = giá sale (cột Y) nếu có. Nhân viên điền sẵn đúng giá flash thì vẫn tính là chưa sale.
    const now = row.salePrice >= 1000 && row.salePrice !== it.sale ? row.salePrice : row.price;
    if (now && now <= it.sale) { dropped.push({ sku: it.sku, title: titleOf(row), why: "giá trong kho đã bằng hoặc thấp hơn giá flash" }); continue; }
    ok.push({ ...row, ...it, was: now ? Math.min(now, it.was) : it.was, sku: row.sku, skus: [...new Set([row.sku, ...left.map((x) => x.sku)])].filter((s) => left.some((x) => x.sku === s)) });
  }
  return { ok, dropped };
}

/* ===== Ảnh bìa ===== */
const q = (s) => s.replace(/\\/g, "\\\\").replace(/'/g, "\\'");
async function listAll(drive, params) {
  const files = []; let pageToken;
  do {
    const r = await drive.files.list({ pageSize: 200, supportsAllDrives: true, includeItemsFromAllDrives: true, ...params, pageToken });
    files.push(...(r.data.files || [])); pageToken = r.data.nextPageToken;
  } while (pageToken);
  return files;
}
/** Mọi ảnh JPG, theo thứ tự tên (tấm đầu là ảnh bìa), trong folder tên = mã món. Drive phân biệt chữ có dấu dựng sẵn / dấu rời nên hỏi cả hai. */
async function findPhotos(drive, skus) {
  for (const sku of skus) {
    const names = [...new Set([sku.normalize("NFC"), sku.normalize("NFD")])].map((n) => `name='${q(n)}'`).join(" or ");
    const folders = await listAll(drive, { q: `mimeType='application/vnd.google-apps.folder' and trashed=false and (${names})`, fields: "nextPageToken, files(id,name)" });
    for (const f of folders) {
      const photos = (await listAll(drive, { q: `'${f.id}' in parents and trashed=false`, fields: "nextPageToken, files(id,name,md5Checksum)" })).filter((x) => isJpeg(x.name)).sort(naturalSortByName);
      if (photos.length) return photos;
    }
  }
  return [];
}
async function download(drive, id) {
  return Buffer.from((await drive.files.get({ fileId: id, alt: "media", supportsAllDrives: true }, { responseType: "arraybuffer" })).data);
}

/* ===== Chữ ===== */
const titleOf = (x) => `${x.brand} ${x.name}`.trim();
const lowerFirst = (s) => (/^\p{Lu}\p{Ll}/u.test(s) ? s[0].toLowerCase() + s.slice(1) : s);
/** "Kim loại, Thủy tinh" → "kim loại, thủy tinh"; giữ nguyên chữ viết tắt như ABS, MDF */
const lowerWords = (s) => String(s || "").split(" ").map(lowerFirst).join(" ");
const upperFirst = (s) => (s ? s[0].toUpperCase() + s.slice(1) : s);

function sizeText(size) {
  return nfc(size).split("\n").map((l) => l.trim()).filter((l) => l && !/:$/.test(l))
    .map((l) => l.replace(/^([^:\d]{1,16}):\s*/, (_, a) => `${lowerFirst(a.trim())} `).replace(/^d\s*(?=\d)/i, "đường kính ")).join(", ");
}
function describe(x) {
  const what = [lowerWords(x.category), lowerWords(x.material)].filter(Boolean).join(" ");
  const first = [what, sizeText(x.size)].filter(Boolean).join(", ");
  const rest = x.condition.replace(/^như ảnh[\s,.;]*/i, "").replace(/(?<!\d),(?=\S)/g, ", ").trim();
  const cond = !rest ? "" : /^như ảnh/i.test(x.condition) ? upperFirst(rest) : `Tình trạng: ${lowerFirst(rest)}`;
  return [first && upperFirst(first), cond].filter(Boolean).map((s) => s.replace(/\.*$/, ".")).join(" ");
}
const untilText = (until) => `đến ${until.toFormat("HH:mm")} ngày ${until.toFormat("d/M")}`;

/** Tên, giá, kích thước, tình trạng từng món: hiện ở bản xem trước để người duyệt soát và trả lời khách */
function infoOf(items) {
  return items.map((x) => `${titleOf(x)}: ${vnd(x.sale)} (${x.price && x.price !== x.was ? "giá đang bán" : "giá gốc"} ${vnd(x.was)})\n${describe(x)}`.trim()).join("\n\n");
}

/** Báo cáo chia món thành các phương án, mỗi phương án mở đầu bằng khối "**Phương án N**". Không chia thì là một phương án. */
function parseOptions(text) {
  const parts = nfc(text).split(/^\*\*Phương án \d+\*\*$/m);
  return (parts.length > 1 ? parts.slice(1) : parts).map(parseProposal).filter((x) => x.length).slice(0, MAX_OPTIONS);
}
/** Một dòng cho mỗi món, để so các phương án với nhau */
const briefOf = (items) => items.map((x) => `${titleOf(x)}: ${vnd(x.sale)} (từ ${vnd(x.was)})`).join("\n");

module.exports = { parseProposal, parseOptions, briefOf, parseTab, loadStock, matchStock, findPhotos, download, infoOf, describe, sizeText, titleOf, untilText, vnd, IN_STOCK };
