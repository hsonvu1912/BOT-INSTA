// Gói kết quả phân tích từ số thực sang 8 bit để giữ được cả trăm ảnh trong bộ nhớ (~26 MB → ~3,7 MB mỗi ảnh). THUẦN.
import type { PhanTich } from './phantich';

export interface PhanTichGon extends Omit<PhanTich, 'phong' | 'mauGan' | 'quanh' | 'duc' | 'bu' | 'bongTho' | 'tiep'> {
  /** w·h·4: phông cũ (sRGB 8 bit) + hệ số bóng (tuyến tính 8 bit, có rung nhiễu để không vằn) */
  phong: Uint8Array;
  /** nửa cỡ */
  gan: { w: number; h: number; du: Uint8Array };
  /** nửa cỡ, 4 kênh: vùng đục / trong, vùng đường cắt bỏ sót, bóng thô sau món đồ, bóng tiếp xúc */
  duc: { w: number; h: number; du: Uint8Array };
  /** một phần tư cỡ */
  quanh: { w: number; h: number; du: Uint8Array };
}

const sRGB = (v: number) => {
  const k = v < 0 ? 0 : v > 1 ? 1 : v;
  return 255 * (k <= 0.0031308 ? k * 12.92 : 1.055 * Math.pow(k, 1 / 2.4) - 0.055);
};

/** Thu nhỏ `k` lần bằng trung bình ô. */
function thu(src: Float32Array, w: number, h: number, kenh: number, k: number): { w: number; h: number; du: Float32Array } {
  const w2 = Math.max(1, Math.ceil(w / k));
  const h2 = Math.max(1, Math.ceil(h / k));
  const du = new Float32Array(w2 * h2 * kenh);
  for (let y = 0; y < h2; y++)
    for (let x = 0; x < w2; x++)
      for (let c = 0; c < kenh; c++) {
        let t = 0;
        let n = 0;
        for (let yy = y * k; yy < Math.min(h, (y + 1) * k); yy++)
          for (let xx = x * k; xx < Math.min(w, (x + 1) * k); xx++) {
            t += src[(yy * w + xx) * kenh + c];
            n++;
          }
        du[(y * w2 + x) * kenh + c] = t / n;
      }
  return { w: w2, h: h2, du };
}

export function goiGon(pt: PhanTich): PhanTichGon {
  const { phong, mauGan, quanh, duc, bu, bongTho, tiep, ...con } = pt;
  const n = pt.w * pt.h;
  const p8 = new Uint8Array(n * 4);
  let hat = 1;
  for (let i = 0; i < n; i++) {
    for (let c = 0; c < 3; c++) p8[i * 4 + c] = Math.round(sRGB(phong[i * 4 + c]));
    hat = (Math.imul(hat, 1103515245) + 12345) >>> 0;
    const s = phong[i * 4 + 3];
    // chỗ không có bóng giữ đúng 255, chỗ có bóng rung ±nửa nấc
    p8[i * 4 + 3] = s >= 0.9995 ? 255 : Math.max(0, Math.min(255, Math.floor(s * 255 + (hat >>> 16) / 65536)));
  }
  const g = thu(mauGan, pt.w, pt.h, 4, 2);
  const g8 = new Uint8Array(g.du.length);
  for (let i = 0; i < g8.length; i++) g8[i] = i % 4 === 3 ? Math.round(g.du[i] * 255) : Math.round(sRGB(g.du[i]));
  const q = thu(quanh, pt.w, pt.h, 1, 4);
  const byte = (v: number) => Math.round(Math.min(1, Math.max(0, v)) * 255);
  const bon = new Float32Array(n * 4);
  [duc, bu, bongTho, tiep].forEach((k, c) => {
    for (let i = 0; i < n; i++) bon[i * 4 + c] = k[i];
  });
  const d = thu(bon, pt.w, pt.h, 4, 2);
  return {
    ...con,
    phong: p8,
    gan: { w: g.w, h: g.h, du: g8 },
    quanh: { w: q.w, h: q.h, du: Uint8Array.from(q.du, byte) },
    duc: { w: d.w, h: d.h, du: Uint8Array.from(d.du, byte) },
  };
}
