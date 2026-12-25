const { DateTime } = require("luxon");
const { mustEnv } = require("./utils");

const QUEUE_TAB = process.env.SHEET_TAB_QUEUE || "QUEUE";

function nowVn() {
  return DateTime.now().setZone("Asia/Ho_Chi_Minh");
}

function parseVnDatetime(input) {
  // expects "YYYY-MM-DD HH:mm"
  const dt = DateTime.fromFormat(String(input).trim(), "yyyy-MM-dd HH:mm", { zone: "Asia/Ho_Chi_Minh" });
  if (!dt.isValid) throw new Error("Giờ đăng sai format. Dùng: YYYY-MM-DD HH:mm (giờ VN)");
  return dt;
}

async function appendJob(sheets, { queueSheetId, job }) {
  // Columns A-O unchanged (existing schema). P=batch_id, Q=first_media_id added for the
  // folder-schedule sorter web app. Single-shot /ig_schedule leaves them empty and keeps
  // default status=PENDING; /ig_folder_schedule passes status=DRAFT + batch info so the
  // sorter can pick the rows up and convert them to PENDING after user confirms.
  const values = [[
    job.created_at,
    job.requester_id,
    job.requester_tag,
    job.shop,
    job.scheduled_time,
    job.folder_url,
    job.folder_id,
    job.sku,
    job.channel_id,
    job.status || "PENDING",
    "0",
    "",
    "",
    "",
    "",
    job.batch_id || "",
    job.first_media_id || ""
  ]];

  await sheets.spreadsheets.values.append({
    spreadsheetId: queueSheetId,
    range: `${QUEUE_TAB}!A:Q`,
    valueInputOption: "RAW",
    requestBody: { values }
  });
}

// Cột R (media_plan) thêm sau. Sheet nào chưa có đủ 18 cột thì Google báo lỗi khi đọc A:R ⇒ lùi về A:Q, bot vẫn đăng
// như cũ; trang sắp xếp sẽ tự thêm cột ở lần lưu đầu tiên (ensurePlanColumn).
let readRange = "A:R";
async function readQueue(sheets, queueSheetId) {
  try {
    return await sheets.spreadsheets.values.get({ spreadsheetId: queueSheetId, range: `${QUEUE_TAB}!${readRange}` });
  } catch (e) {
    if (readRange !== "A:R" || !/exceeds grid limits/i.test(e.message || "")) throw e;
    readRange = "A:Q";
    return sheets.spreadsheets.values.get({ spreadsheetId: queueSheetId, range: `${QUEUE_TAB}!${readRange}` });
  }
}

async function ensurePlanColumn(sheets, { queueSheetId }) {
  const cell = { spreadsheetId: queueSheetId, range: `${QUEUE_TAB}!R1` };
  let r;
  try { r = await sheets.spreadsheets.values.get(cell); }
  catch (e) {
    if (!/exceeds grid limits/i.test(e.message || "")) throw e;
    const meta = await sheets.spreadsheets.get({ spreadsheetId: queueSheetId, fields: "sheets(properties(sheetId,title,gridProperties(columnCount)))" });
    const p = (meta.data.sheets || []).map((s) => s.properties).find((x) => x.title === QUEUE_TAB);
    if (!p) throw e;
    await sheets.spreadsheets.batchUpdate({ spreadsheetId: queueSheetId, requestBody: { requests: [
      { appendDimension: { sheetId: p.sheetId, dimension: "COLUMNS", length: 18 - p.gridProperties.columnCount } }
    ] } });
  }
  const title = String(r?.data?.values?.[0]?.[0] ?? "").trim();
  if (title && title !== "media_plan") throw new Error(`Cột R của sheet ${QUEUE_TAB} đang dùng cho "${title}". Hãy dời cột đó đi: bot cần cột R để nhớ ảnh bìa và nền.`);
  if (!title) await sheets.spreadsheets.values.update({ ...cell, valueInputOption: "RAW", requestBody: { values: [["media_plan"]] } });
  readRange = "A:R";
}

async function fetchAllJobs(sheets, { queueSheetId }) {
  const r = await readQueue(sheets, queueSheetId);
  const rows = r.data.values || [];
  if (rows.length <= 1) return { header: rows[0] || [], items: [] };

  const header = rows[0];
  const items = rows.slice(1).map((row, idx) => {
    const rowNum = idx + 2;
    const get = (i) => (row[i] ?? "").toString();
    return {
      rowNum,
      created_at: get(0),
      requester_id: get(1),
      requester_tag: get(2),
      shop: get(3),
      scheduled_time: get(4),
      folder_url: get(5),
      folder_id: get(6),
      sku: get(7),
      channel_id: get(8),
      status: get(9),
      attempts: Number(get(10) || 0),
      last_error: get(11),
      ig_media_id: get(12),
      ig_permalink: get(13),
      published_at: get(14),
      batch_id: get(15),
      first_media_id: get(16),
      media_plan: get(17)
    };
  });

  return { header, items };
}

// Columns: J=status, K=attempts, L=last_error, M=ig_media_id, N=ig_permalink, O=published_at
// E, Q, R chỉ trang sắp xếp ghi: giờ đăng, ảnh bìa, kế hoạch ảnh (src/plan.js)
const PATCH_COLS = {
  scheduled_time: "E",
  status: "J",
  attempts: "K",
  last_error: "L",
  ig_media_id: "M",
  ig_permalink: "N",
  published_at: "O",
  first_media_id: "Q",
  media_plan: "R"
};

function patchCells(rowNum, patch) {
  // v8: CHỈ ghi các field có mặt trong patch. Bản cũ ghi nguyên khối J:O nên
  // patch thiếu field nào là field đó bị xoá trắng (mất attempts/permalink âm thầm).
  const data = [];
  for (const [key, col] of Object.entries(PATCH_COLS)) {
    if (!Object.prototype.hasOwnProperty.call(patch, key)) continue;
    const v = patch[key];
    data.push({
      range: `${QUEUE_TAB}!${col}${rowNum}`,
      values: [[key === "attempts" ? String(v ?? "") : (v ?? "")]]
    });
  }
  return data;
}

async function updateRow(sheets, { queueSheetId, rowNum, patch }) {
  return updateRows(sheets, { queueSheetId, rows: [{ rowNum, patch }] });
}

/** Ghi nhiều dòng trong MỘT lệnh: hoặc vào hết, hoặc không vào gì. */
async function updateRows(sheets, { queueSheetId, rows }) {
  const data = rows.flatMap(({ rowNum, patch }) => patchCells(rowNum, patch));
  if (!data.length) return;

  await sheets.spreadsheets.values.batchUpdate({
    spreadsheetId: queueSheetId,
    requestBody: { valueInputOption: "RAW", data }
  });
}

// v8: đọc created_at (cột A) của 1 row để verify rowNum còn trỏ đúng job trước khi ghi.
async function readRowCreatedAt(sheets, { queueSheetId, rowNum }) {
  const r = await sheets.spreadsheets.values.get({
    spreadsheetId: queueSheetId,
    range: `${QUEUE_TAB}!A${rowNum}`
  });
  return (r.data.values?.[0]?.[0] ?? "").toString();
}

module.exports = { nowVn, parseVnDatetime, appendJob, fetchAllJobs, updateRow, updateRows, ensurePlanColumn, readRowCreatedAt };
