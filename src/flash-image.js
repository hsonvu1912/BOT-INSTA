/**
 * flash-image — vẽ ảnh flash sale nền xám: bài đăng 4:5 và story 9:16. Thiết kế duyệt 26/12/2026.
 *
 * Ảnh món để NGUYÊN trong khung, không tách nền: đồ trắng hay mẻ viền, đồ thuỷ tinh ám màu cái khay. Đường cắt nền chỉ
 * dùng để biết món nằm từ đâu tới đâu, cho khung xén phần phông trống mà không phạm vào món. Không biết thì không xén.
 *
 * Phông chữ tải từ maume.asia lúc chạy, KHÔNG cất vào kho mã này (kho công khai). Thiếu phông thì báo lỗi, không vẽ bằng
 * phông khác.
 */
const axios = require("axios");
const { createCanvas, loadImage, GlobalFonts } = require("@napi-rs/canvas");
const { vnd, untilText } = require("./flash-data");

const BG = "#e9ebee", RED = "#f74c25", INK = "#1f1f1f", GREY = "#6d737a";
const ASCENT = 0.835; // mép trên khung dòng → chân chữ khi giãn dòng = 1
const PAD = 12; // khoảng thở trên và dưới món trong khung

const FONTS = { R: "Regular", M: "Medium", B: "Bold" };
let fontsReady = null;
function loadFonts() {
  fontsReady ||= (async () => {
    const base = (process.env.FLASH_SALE_FONT_URL || "https://maume.asia/fonts").replace(/\/$/, "");
    for (const [k, w] of Object.entries(FONTS)) {
      const r = await axios.get(`${base}/SVN-CabinetGrotesk-${w}.woff2`, { responseType: "arraybuffer", timeout: 20000 });
      if (!GlobalFonts.register(Buffer.from(r.data), `mm${k}`)) throw new Error(`phông ${w} hỏng`);
    }
  })().catch((e) => { fontsReady = null; throw new Error(`không tải được phông chữ (${e.message})`); });
  return fontsReady;
}

/** Món nằm từ đâu tới đâu theo chiều dọc (0..1), đọc từ kênh trong suốt của đường cắt nền. */
async function spanOf(cut) {
  const im = await loadImage(cut), w = 120, h = Math.round((120 * im.height) / im.width);
  const c = createCanvas(w, h).getContext("2d"); c.drawImage(im, 0, 0, w, h);
  const px = c.getImageData(0, 0, w, h).data, rows = [];
  for (let y = 0; y < h; y++) { let n = 0; for (let x = 0; x < w; x++) if (px[(y * w + x) * 4 + 3] > 60) n++; if (n >= 2) rows.push(y); }
  return rows.length > h * 0.03 ? [rows[0] / h, (rows[rows.length - 1] + 1) / h] : [0, 1];
}

/** @param photo Buffer ảnh gốc  @param cut Buffer đường cắt hoặc null */
async function prepare(photo, cut) {
  const im = await loadImage(photo), w = Math.min(im.width, 1500), h = Math.round((w * im.height) / im.width);
  const small = createCanvas(w, h); small.getContext("2d").drawImage(im, 0, 0, w, h);
  return { im: small, ratio: h / w, span: cut ? await spanOf(cut).catch(() => [0, 1]) : [0, 1] };
}

/* ===== Bút vẽ ===== */
function text(c, s, x, base, size, { font = "R", color = INK, spacing = 0, align = "left" } = {}) {
  c.font = `${size}px mm${font}`; c.letterSpacing = `${spacing * size}px`; c.fillStyle = color; c.textAlign = align; c.textBaseline = "alphabetic";
  c.fillText(s, x, base);
  return c.measureText(s).width;
}
const widthOf = (c, s, size, font = "R", spacing = 0) => { c.font = `${size}px mm${font}`; c.letterSpacing = `${spacing * size}px`; return c.measureText(s).width; };

function header(c, y, side) {
  text(c, "màumè", 40 - 0.059 * 308, y + 205.1, 308, { font: "B", color: RED, spacing: -0.0168 });
  c.save(); c.translate(1026, y - 2); c.rotate(Math.PI / 2); text(c, side, 0, 10.7, 32, { font: "M", color: RED }); c.restore();
}
/** Giá cũ gạch ngang */
function was(c, s, x, base, size) {
  const w = text(c, s, x, base, size, { color: GREY });
  c.fillStyle = GREY; c.fillRect(x, base - size * 0.29, w, 2);
}
function clip(c, s, max, size, font) {
  if (widthOf(c, s, size, font) <= max) return s;
  while (s && widthOf(c, `${s.trimEnd()}…`, size, font) > max) s = s.slice(0, -1);
  return `${s.trimEnd()}…`;
}
/** Ngắt dòng theo từ, dòng cuối dài quá thì cắt … */
function wrap(c, s, max, size, font, lines) {
  const out = []; let cur = "";
  for (const w of s.split(" ")) { const t = cur ? `${cur} ${w}` : w; if (cur && widthOf(c, t, size, font) > max) { out.push(cur); cur = w; } else cur = t; }
  if (cur) out.push(cur);
  if (out.length > lines) out.splice(lines - 1, out.length, out.slice(lines - 1).join(" "));
  return out.map((l) => clip(c, l, max, size, font));
}
/**
 * Tên trên bài đăng: hãng (đậm) + tên trên một dòng, chật thì thu chữ tới 26px, vẫn chật thì xuống hai dòng.
 * Trả về từng dòng là các đoạn [chữ, phông] và cỡ chữ.
 */
function nameLines(c, it, max) {
  const one = [...(it.brand ? [[`${it.brand} `, "B"]] : []), [it.name, it.brand ? "R" : "B"]];
  for (let size = 29; size >= 26; size--) if (one.reduce((n, [s, f]) => n + widthOf(c, s, size, f), 0) <= max) return { size, lines: [one] };
  if (!it.brand) return { size: 29, lines: wrap(c, it.name, max, 29, "B", 2).map((s) => [[s, "B"]]) };
  return { size: 29, lines: [[[clip(c, it.brand, max, 29, "B"), "B"]], [[clip(c, it.name, max, 29, "R"), "R"]]] };
}
const extra = (c, it, max) => (nameLines(c, it, max).lines.length - 1) * 34;

/* ===== Khung ảnh ===== */
/** Chiều cao cần có để thấy trọn món khi ảnh rộng w */
const need = (p, w) => Math.min((p.span[1] - p.span[0]) * w * p.ratio + 2 * PAD, w * p.ratio);
/**
 * Đặt ảnh vào khung w×h, chỉ xén trên / dưới, món nằm giữa. Khung quá lùn cho món thì thu cả ảnh lẫn bề ngang khung lại,
 * không bao giờ xén vào món. Trả về chiều cao thật và bề ngang thật.
 */
function frame(c, p, x, y, w, h, side = "left") {
  const k = Math.min(1, h / need(p, w)), fw = w * k, full = fw * p.ratio, fh = Math.min(h, full);
  const mid = ((p.span[0] + p.span[1]) / 2) * full, top = Math.min(Math.max(mid - fh / 2, 0), full - fh), sy = p.im.height / full;
  c.drawImage(p.im, 0, top * sy, p.im.width, fh * sy, side === "right" ? x + w - fw : x, y, fw, fh);
  return { w: fw, h: fh };
}

function label(c, it, x, y, max) {
  const { size, lines } = nameLines(c, it, max);
  for (const line of lines) { let at = x; for (const [s, f] of line) at += text(c, s, at, y + 2.5 + ASCENT * 29, size, { font: f }); y += 34; }
  const base = y + 8 + ASCENT * 58, w = text(c, vnd(it.sale), x, base, 58, { font: "B", color: RED, spacing: -0.02 });
  was(c, vnd(it.was), x + w + 10, base, 30);
}
function big24(c, x, y, size) { text(c, "24h", x, y + (0.8 - 1) * size * 0.5 + ASCENT * size, size, { font: "B", color: RED, spacing: -0.03 }); }
function deadline(c, x, y, until) {
  const s = untilText(until);
  text(c, s[0].toUpperCase() + s.slice(1), x, y + 4.5 + ASCENT * 29, 29, { font: "B" });
  text(c, "Nhắn tin để mua", x, y + 42.5 + ASCENT * 29, 29);
}

function start(w, h, scale) {
  const cv = createCanvas(w * scale, h * scale), c = cv.getContext("2d");
  c.scale(scale, scale); c.imageSmoothingEnabled = true; c.imageSmoothingQuality = "high";
  c.fillStyle = BG; c.fillRect(0, 0, w, h);
  return { cv, c };
}
const jpeg = (cv) => cv.encode("jpeg", 93);

/** 1080×1350, xuất 1440×1800 (bề ngang lớn nhất Instagram nhận). items: 1–3 món { brand, name, sale, was, photo } */
async function renderPost(items, until, scale = 4 / 3) {
  await loadFonts();
  const { cv, c } = start(1080, 1350, scale), top = 286, col = 490, x2 = 550;
  header(c, 48, "flash sale");
  let list = [...items];
  if (list.length === 1) {
    const f = frame(c, list[0].photo, 40, top, 1000, 610);
    label(c, list[0], 40, top + f.h + 14, 1000);
  } else {
    const room = () => 791 - list.slice(1).reduce((n, x) => n + extra(c, x, col), 0); // tổng chiều cao hai ảnh cột phải
    if (list.length === 3 && need(list[1].photo, col) + need(list[2].photo, col) > room()) {
      const t = list.reduce((a, b) => (need(b.photo, col) > need(a.photo, col) ? b : a)); // món cao nhất sang khung lớn
      list = [t, ...list.filter((x) => x !== t)];
    }
    const a = frame(c, list[0].photo, 40, top, col, 612 - extra(c, list[0], col));
    label(c, list[0], 40, top + a.h + 14, col);
    const n = list.slice(1).map((x) => need(x.photo, col)), sum = n.reduce((p, x) => p + x, 0), RIGHT = room();
    let y = top;
    list.slice(1).forEach((it, i) => {
      const h = list.length === 2 ? 612 - extra(c, it, col) : sum > RIGHT ? (n[i] * RIGHT) / sum : n[i] + (RIGHT - sum) / 2;
      const f = frame(c, it.photo, x2, y, col, h);
      label(c, it, x2, y + f.h + 14, col);
      y += f.h + 134 + extra(c, it, col);
    });
  }
  big24(c, 28, 1052, 236);
  if (list.length === 3) deadline(c, 40, 1248, until); else deadline(c, x2, 1172, until);
  return jpeg(cv);
}

function storyLabel(c, it, x, y, h, max) {
  const L = [...(it.brand ? wrap(c, it.brand, max, 36, "B", 2).map((s) => [s, "B"]) : []), ...wrap(c, it.name, max, 36, it.brand ? "R" : "B", 2).map((s) => [s, it.brand ? "R" : "B"])];
  let t = y + (h - (L.length * 42 + 24 + 36 + 8 + 92)) / 2;
  for (const [s, f] of L) { text(c, s, x, t + 3 + ASCENT * 36, 36, { font: f }); t += 42; }
  t += 24; was(c, vnd(it.was), x, t + ASCENT * 36, 36); t += 44;
  text(c, vnd(it.sale), x, t + ASCENT * 92, 92, { font: "B", color: RED, spacing: -0.02 });
}

/** 1080×1920. Chừa 250px trên và 170px dưới cho thanh tên và ô trả lời của Instagram. */
async function renderStory(items, until, scale = 1) {
  await loadFonts();
  const { cv, c } = start(1080, 1920, scale), top = 500, bottom = 1628, gap = 24;
  header(c, 250, "flash sale 24h");
  if (items.length === 1) {
    const f = frame(c, items[0].photo, 40, top, 1000, 800);
    storyLabel(c, items[0], 40, top + f.h + 20, bottom - top - f.h - 20, 1000);
  } else {
    const h = (bottom - top - gap * (items.length - 1)) / items.length, w = items.length === 2 ? 480 : 420;
    items.forEach((it, i) => {
      const y = top + i * (h + gap), right = i % 2 === 1, p = it.photo;
      const fh = Math.min(h, w * p.ratio);
      frame(c, p, right ? 1040 - w : 40, y + (h - fh) / 2, w, fh, right ? "right" : "left");
      storyLabel(c, it, right ? 40 : w + 120, y, h, right ? 960 - w : 920 - w);
    });
  }
  c.fillStyle = INK; c.fillRect(40, 1660, 1000, 2);
  const s = untilText(until), base = 1683 + ASCENT * 36;
  text(c, s[0].toUpperCase() + s.slice(1), 40, base, 36, { font: "B" });
  text(c, "Nhắn tin để mua", 1040, base, 36, { align: "right" });
  return jpeg(cv);
}

module.exports = { prepare, renderPost, renderStory, loadFonts, spanOf };
