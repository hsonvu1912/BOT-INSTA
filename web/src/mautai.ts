// Lấy màu tại một chỗ trên ảnh. THUẦN.
import { hexTuyenTinh, veHex } from './engine/chatlieu';

const TUYEN_TINH = Array.from({ length: 256 }, (_, i) => hexTuyenTinh('#' + i.toString(16).padStart(2, '0').repeat(3))[0]);

/** Màu trung bình của ô vuông cạnh 2r+1 quanh (x, y): hạt ảnh và vân vải không làm lệch màu. Trung bình theo ánh sáng thật. */
export function mauTai(anh: { data: Uint8ClampedArray; width: number; height: number }, x: number, y: number, r: number): string {
  const { data, width, height } = anh;
  const kep = (v: number, t: number) => Math.min(t - 1, Math.max(0, Math.round(v)));
  const [cx, cy] = [kep(x, width), kep(y, height)];
  const t: [number, number, number] = [0, 0, 0];
  let n = 0;
  for (let j = Math.max(0, cy - r); j <= Math.min(height - 1, cy + r); j++)
    for (let i = Math.max(0, cx - r); i <= Math.min(width - 1, cx + r); i++, n++) for (let k = 0; k < 3; k++) t[k] += TUYEN_TINH[data[(j * width + i) * 4 + k]];
  return veHex([t[0] / n, t[1] / n, t[2] / n]);
}
