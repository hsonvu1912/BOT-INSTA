/**
 * flash-image — vẽ story flash sale 9:16, nền xám. Thiết kế duyệt 26/12/2026.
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

function start(w, h, scale) {
  const cv = createCanvas(w * scale, h * scale), c = cv.getContext("2d");
  c.scale(scale, scale); c.imageSmoothingEnabled = true; c.imageSmoothingQuality = "high";
  c.fillStyle = BG; c.fillRect(0, 0, w, h);
  return { cv, c };
}
const jpeg = (cv) => cv.encode("jpeg", 93);

function storyLabel(c, it, x, y, h, max) {
  const L = [...(it.brand ? wrap(c, it.brand, max, 36, "B", 2).map((s) => [s, "B"]) : []), ...wrap(c, it.name, max, 36, it.brand ? "R" : "B", 2).map((s) => [s, it.brand ? "R" : "B"])];
  let t = y + (h - (L.length * 42 + 24 + 36 + 8 + 92)) / 2;
  for (const [s, f] of L) { text(c, s, x, t + 3 + ASCENT * 36, 36, { font: f }); t += 42; }
  t += 24; was(c, vnd(it.was), x, t + ASCENT * 36, 36); t += 44;
  text(c, vnd(it.sale), x, t + ASCENT * 92, 92, { font: "B", color: RED, spacing: -0.02 });
}

function footer(c, until) {
  c.fillStyle = INK; c.fillRect(40, 1660, 1000, 2);
  const s = untilText(until), base = 1683 + ASCENT * 36;
  text(c, s[0].toUpperCase() + s.slice(1), 40, base, 36, { font: "B" });
  text(c, "Nhắn tin để mua", 1040, base, 36, { align: "right" });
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
  footer(c, until);
  return jpeg(cv);
}

/**
 * Một khung hình của video từng món, 1080×1920 (kiểu 1, chọn 1/1/2027): chữ flash sale hết bề ngang, ảnh rộng hết khung,
 * tên shop nhỏ ở góc ảnh. Ảnh 4:5 chỉ mất chút phông ở mép trên và dưới; tỉ lệ khác mà phải xén nhiều thì để nguyên cả tấm.
 * @param photo Buffer ảnh gốc
 */
async function renderSlide(it, photo, until) {
  await loadFonts();
  const { cv, c } = start(1080, 1920, 1), im = await loadImage(photo), title = "flash sale 24h";
  const size = (100 * 1000) / widthOf(c, title, 100, "B", -0.03), base = 250 + size * 0.74;
  text(c, title, 40 - size * 0.03, base, size, { font: "B", color: RED, spacing: -0.03 });
  const top = Math.round(base + 36), bottom = 1484, bw = 1000, bh = bottom - top, full = (bw * im.height) / im.width;
  if (full >= bh && bh / full > 0.85) { const sh = (im.height * bh) / full; c.drawImage(im, 0, (im.height - sh) / 2, im.width, sh, 40, top, bw, bh); }
  else { const k = Math.min(bw / im.width, bh / im.height), w = im.width * k, h = im.height * k; c.drawImage(im, 40 + (bw - w) / 2, top + (bh - h) / 2, w, h); }
  text(c, "màumè", 72, bottom - 36, 64, { font: "B", color: RED, spacing: -0.0168 });

  const pw = Math.max(widthOf(c, vnd(it.sale), 92, "B", -0.02), widthOf(c, vnd(it.was), 36)), max = 1000 - pw - 40;
  const brand = it.brand ? wrap(c, it.brand, max, 36, "B", 2) : [], f2 = it.brand ? "R" : "B"; // cả tên tối đa 3 dòng
  const L = [...brand.map((s) => [s, "B"]), ...wrap(c, it.name, max, 36, f2, 3 - brand.length).map((s) => [s, f2])];
  L.forEach(([s, f], i) => text(c, s, 40, 1506 + i * 42 + ASCENT * 36, 36, { font: f }));
  const ox = 1040 - widthOf(c, vnd(it.was), 36); was(c, vnd(it.was), ox, 1506 + ASCENT * 36, 36);
  text(c, vnd(it.sale), 1040, 1550 + ASCENT * 92, 92, { font: "B", color: RED, spacing: -0.02, align: "right" });
  footer(c, until);
  return jpeg(cv);
}

/** Ảnh xem trước: các story đứng cạnh nhau, có số phương án ở trên. Chỉ để chọn, không đăng ảnh này. */
async function renderSheet(list) {
  await loadFonts();
  const w = 720, h = 1280, gap = 40, head = 110;
  const cv = createCanvas(gap + list.length * (w + gap), head + h + gap), c = cv.getContext("2d");
  c.imageSmoothingEnabled = true; c.imageSmoothingQuality = "high";
  c.fillStyle = "#ffffff"; c.fillRect(0, 0, cv.width, cv.height);
  for (const [i, { no, story }] of list.entries()) {
    const x = gap + i * (w + gap);
    text(c, `Phương án ${no}`, x, 76, 52, { font: "B" });
    c.drawImage(await loadImage(story), x, head, w, h);
  }
  return jpeg(cv);
}

module.exports = { prepare, renderStory, renderSlide, renderSheet, loadFonts, spanOf };
