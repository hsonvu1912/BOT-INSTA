// Phối cảnh mặt nền: máy ảnh nhìn chếch xuống sàn ⇒ vân ở xa nhỏ lại và dẹt đi. THUẦN.
import { muot } from './luoi';

export interface PhoiCanh {
  /** cao / rộng ảnh ra */
  ti: number;
  /** y chân món đồ (đơn vị = bề rộng ảnh ra) */
  yDay: number;
  /** y chân tường / mép bàn (cùng đơn vị); < 0 = không thấy tường */
  yChan: number;
  /** góc máy chúc xuống, độ (90 = chụp thẳng từ trên) */
  goc: number;
  /** phóng của khung nhìn so với ảnh gốc: khung hẹp lại ⇒ vân to lên tương ứng */
  phong: number;
}

const TIEU_CU = 1.7; // tiêu cự / bề rộng cảm biến, cỡ ống kính 2× điện thoại

/** Bảng theo hàng (từ trên xuống): [độ xa, quãng đường trên mặt nền, là-tường, co giãn dọc]. */
export function bangPhoiCanh(pc: PhoiCanh, n = 1024): Float32Array {
  const ra = new Float32Array(n * 4);
  const dy = pc.ti / (n - 1);
  const phang = pc.goc >= 80;
  const th = (Math.min(pc.goc, 80) * Math.PI) / 180;
  const k = 1 / Math.sin(th);
  const H = TIEU_CU * pc.phong * Math.tan(th);
  const yv = pc.yDay - H; // đường chân trời của mặt sàn
  const yj = Math.max(pc.yChan, yv + H * 0.12);
  const xaTuong = H / (yj - yv);
  const cong = 0.1; // bán kính chỗ phông cong từ sàn lên tường
  const doXa = (y: number) => {
    if (phang) return 1;
    const f = y - yv > 1e-3 ? H / (y - yv) : 1e3;
    return Math.pow(Math.pow(f, -7) + Math.pow(xaTuong * 1.02, -7), -1 / 7);
  };
  const tuong = (y: number) => (phang ? 0 : 1 - muot(yj - cong, yj + cong, y));
  const doc = (y: number) => {
    if (phang) return 1;
    const d = doXa(y);
    const t = tuong(y);
    return k * d * d * (1 - t) + d * t;
  };
  const hang = Math.round(pc.yDay / dy);
  const S = new Float64Array(n);
  for (let i = hang + 1; i < n; i++) S[i] = (S[i - 1] ?? 0) + doc((i - 0.5) * dy) * dy;
  for (let i = Math.min(hang, n) - 1; i >= 0; i--) S[i] = (S[i + 1] ?? 0) - doc((i + 0.5) * dy) * dy;
  for (let i = 0; i < n; i++) {
    const y = i * dy;
    ra[i * 4] = doXa(y) / pc.phong;
    ra[i * 4 + 1] = S[i] / pc.phong;
    ra[i * 4 + 2] = tuong(y);
    ra[i * 4 + 3] = doc(y) / pc.phong;
  }
  return ra;
}
