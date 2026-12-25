// TỰ PHỐI MÀU: nhìn màu món đồ rồi chọn màu phông trong bảng của Màu Mè sao cho món nổi lên mà vẫn êm. THUẦN.
import { GIAY, hexTuyenTinh, type ChatLieu } from './chatlieu';

/** OKLab từ RGB tuyến tính. */
export function oklab([r, g, b]: readonly number[]): [number, number, number] {
  const l = Math.cbrt(0.4122214708 * r + 0.5363325363 * g + 0.0514459929 * b);
  const m = Math.cbrt(0.2119034982 * r + 0.6806995451 * g + 0.1073969566 * b);
  const s = Math.cbrt(0.0883024619 * r + 0.2817188376 * g + 0.6299787005 * b);
  return [
    0.2104542553 * l + 0.793617785 * m - 0.0040720468 * s,
    1.9779984951 * l - 2.428592205 * m + 0.4505937099 * s,
    0.0259040371 * l + 0.7827717662 * m - 0.8086757660 * s,
  ];
}

/** Chênh góc màu, 0–180 độ. */
const gocLech = (a: number, b: number) => {
  const d = Math.abs(((a - b) * 180) / Math.PI) % 360;
  return d > 180 ? 360 - d : d;
};

/** Điểm hợp giữa món đồ và một màu phông; cao hơn = hợp hơn. */
export function diemHop(mauDo: readonly number[], mauNhan: readonly number[], doRuc: number, nen: readonly number[]): number {
  const d = oklab(mauDo);
  const n = oklab(mauNhan);
  const p = oklab(nen);
  const sacNen = Math.hypot(p[1], p[2]);
  const sacDo = Math.hypot(n[1], n[2]) * doRuc;
  // 1. món phải tách khỏi phông
  const tach = Math.min(1, Math.hypot((d[0] - p[0]) * 1.1, d[1] - p[1], d[2] - p[2]) / 0.2);
  let diem = tach * 1.6;
  // 2. món rực màu: phông trung tính luôn an toàn, phông màu chỉ đẹp khi gần đối màu hoặc cùng tông
  if (sacDo > 0.03 && sacNen > 0.025) {
    const lech = gocLech(Math.atan2(n[2], n[1]), Math.atan2(p[2], p[1]));
    const hop = lech > 120 ? 1 : lech < 28 ? 0.35 : -0.7;
    diem += hop * Math.min(1, sacNen / 0.08) * Math.min(1, sacDo / 0.08);
    if (Math.hypot(n[0] - p[0], n[1] - p[1], n[2] - p[2]) < 0.12) diem -= 1.2;
  } else if (sacNen > 0.025) diem += 0.75; // món trắng/đen/kính: phông màu làm nó nổi hẳn lên
  // 3. phông quá tối hoặc trắng tinh để dành cho lúc người dùng cố ý chọn
  if (p[0] < 0.4) diem -= 0.8;
  if (p[0] > 0.93 && sacNen < 0.02) diem -= 0.25;
  return diem;
}

/** Chọn phông hợp nhất. `khoa` (thường là mã SKU) để các món cùng tông không ra y hệt một màu. */
export function phoiMau(mauDo: readonly number[], mauNhan: readonly number[], doRuc: number, khoa = ''): ChatLieu {
  let bam = 7;
  for (const c of khoa) bam = (bam * 31 + c.charCodeAt(0)) >>> 0;
  const xep = GIAY.map((c, i) => ({
    c,
    d: diemHop(mauDo, mauNhan, doRuc, hexTuyenTinh(c.mau)) + (((bam >>> (i * 2)) % 7) / 6) * 0.35,
  })).sort((a, b) => b.d - a.d);
  return xep[0].c;
}

// Kính trong gần như không có màu riêng nên điểm hợp màu vô nghĩa. Bốn phông này làm viền kính và đốm sáng nổi rõ nhất;
// phông trắng thì ly chìm, phông xanh ô-liu / be đậm thì trông đục.
const PHONG_KINH = ['giay-suong', 'giay-hong', 'giay-gach', 'giay-kem'];

/** Chọn phông cho đồ thuỷ tinh trong. */
export function phoiKinh(khoa = ''): ChatLieu {
  let bam = 7;
  for (const c of khoa) bam = (bam * 31 + c.charCodeAt(0)) >>> 0;
  return GIAY.find((c) => c.id === PHONG_KINH[(bam >>> 3) % PHONG_KINH.length])!;
}
