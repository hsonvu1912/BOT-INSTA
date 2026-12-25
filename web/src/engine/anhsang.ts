// Đọc ánh sáng trong kính có màu. THUẦN (chạy được trong Node để kiểm).
//
// Mỗi điểm trên món kính gồm hai phần ánh sáng: phần từ MẶT BÀN lọt lên (đổi nền thì đổi theo) và phần từ ĐÈN chạy vòng trong
// khối kính rồi ló ra (đổi nền vẫn y nguyên). Biết tỉ lệ `g` của phần thứ hai thì dựng được món đồ trên nền bất kỳ:
//     ảnh mới = ảnh gốc × (1 − g) × nền mới / phông cũ + ảnh gốc × g
// Một tấm ảnh không cho biết g. Ước lượng: chỗ kính DÀY giữ nhiều ánh đèn, mà chỗ dày thì đậm màu hơn chỗ mỏng ⇒ g đi theo độ đậm
// màu so với chính món đó. Mức sáng (G_DAY) chọn theo mắt, không phải số đo.

/** món đồ chiếm khung vuông này, chừa mỗi bên một ít */
const LE = 0.04;
const CANH_MAX = 640;
/** tỉ lệ ánh đèn ở chỗ mỏng nhất / dày nhất */
const G_MONG = 0.03;
const G_DAY = 0.55;
/** độ đậm (so với chỗ đậm của món đồ) bắt đầu / hết tăng */
const DAM_TU = 0.3;
const DAM_DEN = 1.2;

export interface AnhSang { du: Uint8Array; canh: number; /** x, y, rộng, cao trên ảnh gốc (0–1) */ khung: [number, number, number, number] }

const tuyenTinh = Float32Array.from({ length: 256 }, (_, i) => (i / 255 <= 0.04045 ? i / 255 / 12.92 : ((i / 255 + 0.055) / 1.055) ** 2.4));

/** Làm mờ ba lượt hộp ≈ Gauss, tại chỗ. */
function mo(a: Float32Array, n: number, sigma: number): Float32Array {
  const r = Math.max(1, Math.round(sigma));
  let v = a;
  for (let luot = 0; luot < 3; luot++)
    for (const [b, d] of [[1, n], [n, 1]]) {
      const y = new Float32Array(n * n);
      for (let i = 0; i < n; i++) {
        const q = i * d;
        let t = 0;
        for (let j = -r; j <= r; j++) t += v[q + Math.min(n - 1, Math.max(0, j)) * b];
        for (let j = 0; j < n; j++) {
          y[q + j * b] = t / (2 * r + 1);
          t += v[q + Math.min(n - 1, j + r + 1) * b] - v[q + Math.max(0, j - r) * b];
        }
      }
      v = y;
    }
  return v;
}

export function docAnhSang(
  anh: { w: number; h: number; du: Uint8ClampedArray },
  phong: { w: number; h: number; du: Uint8Array },
  duc: { w: number; h: number; du: Uint8Array },
  hop: { x0: number; y0: number; x1: number; y1: number },
): AnhSang {
  const { w, h, du } = anh;
  const rong = Math.max((hop.x1 - hop.x0) * w, (hop.y1 - hop.y0) * h) * (1 + 2 * LE);
  const gx = ((hop.x0 + hop.x1) / 2) * w - rong / 2;
  const gy = ((hop.y0 + hop.y1) / 2) * h - rong / 2;
  const n = Math.max(16, Math.min(CANH_MAX, Math.round(rong)));
  const o = rong / n;
  const kep = (v: number, t: number) => (v < 0 ? 0 : v >= t ? t - 1 : v | 0);

  // độ truyền sáng T = ảnh / phông sạch, nhân sẵn với độ phủ để mép không lẫn màu nền trắng bên ngoài
  const phu = new Float32Array(n * n);
  const T = [0, 1, 2].map(() => new Float32Array(n * n));
  for (let i = 0; i < n; i++)
    for (let j = 0; j < n; j++) {
      const fx = gx + (j + 0.5) * o;
      const fy = gy + (i + 0.5) * o;
      if (fx < 0 || fy < 0 || fx >= w || fy >= h) continue;
      const p = (kep(fy, h) * w + kep(fx, w)) * 4;
      const a = du[p + 3] / 255;
      if (a < 0.02) continue;
      const pp = (kep((fy / h) * phong.h, phong.h) * phong.w + kep((fx / w) * phong.w, phong.w)) * 4;
      const s = Math.max(0.1, duc.du[(kep((fy / h) * duc.h, duc.h) * duc.w + kep((fx / w) * duc.w, duc.w)) * 4 + 2] / 255);
      phu[i * n + j] = a;
      for (let k = 0; k < 3; k++) T[k][i * n + j] = (a * tuyenTinh[du[p + k]] * s) / Math.max(0.02, tuyenTinh[phong.du[pp + k]]);
    }

  // độ đậm màu: kênh bị kính hút nhiều nhất so với kênh ít nhất; trộn một bản mịn (đỡ hạt) với một bản nét
  const dam = new Float32Array(n * n);
  for (const [sigma, phan] of [[n * 0.004, 0.25], [1, 0.75]]) {
    const pm = mo(phu, n, sigma);
    const tm = T.map((t) => mo(t, n, sigma));
    for (let i = 0; i < n * n; i++) {
      if (phu[i] < 0.02) continue;
      const l = tm.map((t) => -Math.log(Math.min(1, Math.max(0.03, t[i] / Math.max(0.02, pm[i])))));
      dam[i] += phan * (Math.max(l[0], l[1], l[2]) - Math.min(l[0], l[1], l[2]));
    }
  }
  // cả vùng quanh đều rất đậm (thân đục) thì đốm nhạt màu ở giữa là đèn soi vào, không phải lỗ trong suốt
  const pm = mo(phu, n, n * 0.06);
  const vung = mo(dam.map((v, i) => v * phu[i]), n, n * 0.06).map((v, i) => Math.min(1, Math.max(0, 1.5 * (v / Math.max(0.02, pm[i]) - 1.3))));

  const trong = dam.filter((_, i) => phu[i] > 0.9).sort();
  // chặn trên: kính rất đậm hoặc đục thì cả món coi như dày, kẻo vệt đèn trên thân bị hiểu nhầm là chỗ mỏng
  const moc = Math.min(1.3, Math.max(0.15, trong.length ? trong[Math.floor(trong.length * 0.85)] : 1));

  const ra = new Uint8Array(n * n * 4);
  for (let i = 0; i < n * n; i++) {
    const x = Math.max(vung[i], Math.min(1, Math.max(0, (dam[i] / moc - DAM_TU) / (DAM_DEN - DAM_TU))));
    ra.fill(Math.round((G_MONG + (G_DAY - G_MONG) * x * x * (3 - 2 * x)) * 255), i * 4, i * 4 + 3);
    ra[i * 4 + 3] = 255;
  }
  return { du: ra, canh: n, khung: [gx / w, gy / h, rong / w, rong / h] };
}
