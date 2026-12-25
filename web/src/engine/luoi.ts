// Phép toán trên lưới (ảnh nhỏ, mảng Float32 hàng-trước) — THUẦN, chạy được trong Node lẫn worker.

/** sRGB 0–255 → tuyến tính 0–1. */
export const TUYEN_TINH = (() => {
  const t = new Float32Array(256);
  for (let i = 0; i < 256; i++) {
    const s = i / 255;
    t[i] = s <= 0.04045 ? s / 12.92 : Math.pow((s + 0.055) / 1.055, 2.4);
  }
  return t;
})();

export const doSang = (r: number, g: number, b: number) => 0.2126 * r + 0.7152 * g + 0.0722 * b;

const kep = (v: number, a: number, b: number) => (v < a ? a : v > b ? b : v);

/** Bước mượt 0→1 giữa a và b. */
export function muot(a: number, b: number, v: number): number {
  const t = kep((v - a) / (b - a), 0, 1);
  return t * t * (3 - 2 * t);
}

/** Làm mờ hộp 1 chiều cho mọi hàng rồi đổi chỗ hàng–cột (gọi 2 lần = đủ hai chiều, về lại hướng cũ). */
function hopDoiCho(src: Float32Array, dst: Float32Array, w: number, h: number, r: number): void {
  const n = 2 * r + 1;
  for (let y = 0; y < h; y++) {
    const o = y * w;
    let s = src[o] * (r + 1);
    for (let i = 1; i <= r; i++) s += src[o + Math.min(i, w - 1)];
    for (let x = 0; x < w; x++) {
      dst[x * h + y] = s / n;
      s += src[o + Math.min(x + r + 1, w - 1)] - src[o + Math.max(x - r, 0)];
    }
  }
}

/** Làm mờ gần Gauss (3 lượt hộp). `sigma` theo pixel lưới. */
export function lamMo(src: Float32Array, w: number, h: number, sigma: number): Float32Array {
  const r = Math.max(1, Math.round((Math.sqrt(4 * sigma * sigma + 1) - 1) / 2));
  let a = Float32Array.from(src);
  let b = new Float32Array(src.length);
  for (let i = 0; i < 3; i++) {
    hopDoiCho(a, b, w, h, r);
    hopDoiCho(b, a, h, w, r);
  }
  return a;
}

/** Làm mờ CHỈ trong vùng có trọng số (vùng trống không kéo giá trị lệch). */
export function lamMoCoTrong(src: Float32Array, trong: Float32Array, w: number, h: number, sigma: number): Float32Array {
  const n = src.length;
  const tich = new Float32Array(n);
  for (let i = 0; i < n; i++) tich[i] = src[i] * trong[i];
  const a = lamMo(tich, w, h, sigma);
  const b = lamMo(trong, w, h, sigma);
  for (let i = 0; i < n; i++) a[i] = b[i] > 1e-4 ? a[i] / b[i] : src[i];
  return a;
}

/**
 * Lấp chỗ trống (trọng số 0) bằng giá trị quanh nó — tháp "kéo – đẩy": thu nhỏ dần cho tới khi hết lỗ rồi phóng lên.
 * Chỗ có trọng số 1 giữ nguyên.
 */
export function lapLo(src: Float32Array, trong: Float32Array, w: number, h: number): Float32Array {
  if (w <= 1 && h <= 1) return Float32Array.from(src);
  const w2 = Math.max(1, (w + 1) >> 1);
  const h2 = Math.max(1, (h + 1) >> 1);
  const s2 = new Float32Array(w2 * h2);
  const t2 = new Float32Array(w2 * h2);
  for (let y = 0; y < h; y++)
    for (let x = 0; x < w; x++) {
      const i = y * w + x;
      const j = (y >> 1) * w2 + (x >> 1);
      s2[j] += src[i] * trong[i];
      t2[j] += trong[i];
    }
  let conLo = false;
  for (let j = 0; j < s2.length; j++) {
    if (t2[j] > 1e-6) {
      s2[j] /= t2[j];
      t2[j] = Math.min(1, t2[j]);
    } else conLo = true;
  }
  const nho = conLo || w2 > 1 || h2 > 1 ? lapLo(s2, t2, w2, h2) : s2;
  const ra = new Float32Array(src.length);
  for (let y = 0; y < h; y++) {
    const fy = kep((y - 0.5) / 2, 0, h2 - 1);
    const y0 = Math.floor(fy);
    const y1 = Math.min(h2 - 1, y0 + 1);
    const ty = fy - y0;
    for (let x = 0; x < w; x++) {
      const i = y * w + x;
      const t = trong[i];
      if (t >= 1) {
        ra[i] = src[i];
        continue;
      }
      const fx = kep((x - 0.5) / 2, 0, w2 - 1);
      const x0 = Math.floor(fx);
      const x1 = Math.min(w2 - 1, x0 + 1);
      const tx = fx - x0;
      const v =
        (nho[y0 * w2 + x0] * (1 - tx) + nho[y0 * w2 + x1] * tx) * (1 - ty) +
        (nho[y1 * w2 + x0] * (1 - tx) + nho[y1 * w2 + x1] * tx) * ty;
      ra[i] = src[i] * t + v * (1 - t);
    }
  }
  return ra;
}

/** Khoảng cách (pixel lưới, xấp xỉ) tới điểm gần nhất có `co[i]` khác 0. */
export function khoangCach(co: Uint8Array, w: number, h: number): Float32Array {
  const d = new Float32Array(w * h).fill(1e9);
  for (let i = 0; i < d.length; i++) if (co[i]) d[i] = 0;
  const C = Math.SQRT2;
  const thu = (i: number, j: number, c: number) => {
    if (d[j] + c < d[i]) d[i] = d[j] + c;
  };
  for (let y = 0; y < h; y++)
    for (let x = 0; x < w; x++) {
      const i = y * w + x;
      if (x) thu(i, i - 1, 1);
      if (y) {
        thu(i, i - w, 1);
        if (x) thu(i, i - w - 1, C);
        if (x < w - 1) thu(i, i - w + 1, C);
      }
    }
  for (let y = h - 1; y >= 0; y--)
    for (let x = w - 1; x >= 0; x--) {
      const i = y * w + x;
      if (x < w - 1) thu(i, i + 1, 1);
      if (y < h - 1) {
        thu(i, i + w, 1);
        if (x) thu(i, i + w - 1, C);
        if (x < w - 1) thu(i, i + w + 1, C);
      }
    }
  return d;
}

/** Cực trị trượt (max hoặc min) cửa sổ vuông bán kính r. */
function cucTri(src: Float32Array, w: number, h: number, r: number, lonNhat: boolean): Float32Array {
  const a = new Float32Array(src.length);
  const b = new Float32Array(src.length);
  const chon = lonNhat ? Math.max : Math.min;
  for (let y = 0; y < h; y++)
    for (let x = 0; x < w; x++) {
      let v = src[y * w + x];
      for (let k = Math.max(0, x - r); k <= Math.min(w - 1, x + r); k++) v = chon(v, src[y * w + k]);
      a[y * w + x] = v;
    }
  for (let y = 0; y < h; y++)
    for (let x = 0; x < w; x++) {
      let v = a[y * w + x];
      for (let k = Math.max(0, y - r); k <= Math.min(h - 1, y + r); k++) v = chon(v, a[k * w + x]);
      b[y * w + x] = v;
    }
  return b;
}

/** Phép "đóng": xoá vệt TỐI mảnh hơn 2r+1 pixel (vết xước, hạt bụi) mà không đụng mảng tối lớn (bóng đổ). */
export const xoaVetToi = (src: Float32Array, w: number, h: number, r: number): Float32Array =>
  cucTri(cucTri(src, w, h, r, true), w, h, r, false);

/** Giải hệ đối xứng xác định dương A·x = b (Cholesky; A n×n hàng-trước). */
export function giaiHe(A: Float64Array, b: Float64Array, n: number): Float64Array {
  const L = new Float64Array(n * n);
  for (let i = 0; i < n; i++)
    for (let j = 0; j <= i; j++) {
      let s = A[i * n + j];
      for (let k = 0; k < j; k++) s -= L[i * n + k] * L[j * n + k];
      L[i * n + j] = i === j ? Math.sqrt(Math.max(s, 1e-12)) : s / L[j * n + j];
    }
  const y = new Float64Array(n);
  for (let i = 0; i < n; i++) {
    let s = b[i];
    for (let k = 0; k < i; k++) s -= L[i * n + k] * y[k];
    y[i] = s / L[i * n + i];
  }
  const x = new Float64Array(n);
  for (let i = n - 1; i >= 0; i--) {
    let s = y[i];
    for (let k = i + 1; k < n; k++) s -= L[k * n + i] * x[k];
    x[i] = s / L[i * n + i];
  }
  return x;
}
