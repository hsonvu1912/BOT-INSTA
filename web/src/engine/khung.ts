// Căn khung: đưa món đồ về giữa, cùng một cỡ trên mọi ảnh. THUẦN.
import type { PhanTich } from './phantich';

export interface Cua {
  /** khung nhìn trên ảnh gốc, tỉ lệ 0–1 của ảnh gốc; được phép tràn ra ngoài (nền vẽ thêm, không cần ảnh gốc) */
  x: number;
  y: number;
  w: number;
  h: number;
}

export type TiLe = 'goc' | '4:5' | '1:1' | '3:4' | '16:9';
export const TI_LE: Record<Exclude<TiLe, 'goc'>, number> = { '4:5': 5 / 4, '1:1': 1, '3:4': 4 / 3, '16:9': 9 / 16 };

const kep = (v: number, a: number, b: number) => Math.min(b, Math.max(a, v));

/**
 * @param tiGoc cao / rộng của ảnh gốc (px)
 * @param doDay phần khung mà món đồ chiếm (0–1); null = giữ bố cục gốc
 */
export function tinhKhung(pt: Pick<PhanTich, 'hop' | 'cham'>, tiGoc: number, ti: TiLe, doDay: number | null): Cua {
  const tiRa = ti === 'goc' ? tiGoc : TI_LE[ti];
  const { hop, cham } = pt;
  const cx = (hop.x0 + hop.x1) / 2;
  if (doDay === null) {
    // giữ bố cục: cắt bớt đúng phần thừa, ưu tiên không cắt vào món đồ
    if (Math.abs(tiRa - tiGoc) < 1e-4) return { x: 0, y: 0, w: 1, h: 1 };
    if (tiRa < tiGoc) {
      const h = tiRa / tiGoc;
      const cy = (hop.y0 + hop.y1) / 2;
      return { x: 0, y: kep(cy - h * 0.53, 0, 1 - h), w: 1, h };
    }
    const w = tiGoc / tiRa;
    return { x: kep(cx - w / 2, 0, 1 - w), y: 0, w, h: 1 };
  }
  // cỡ món đồ, đơn vị = bề rộng ảnh gốc
  const dw = hop.x1 - hop.x0;
  const dh = (hop.y1 - hop.y0) * tiGoc;
  // món dẹt tính theo ngang (cho phép rộng hơn một chút để không bị lọt thỏm), món cao tính theo dọc
  let w = Math.max(dw / Math.min(0.92, doDay * 1.18), dh / (doDay * tiRa));
  // không phóng quá đà (vỡ ảnh) và không lùi quá xa
  w = kep(w, 0.42, 1.5);
  // món đồ bị khung ảnh gốc cắt ngang: mép cắt phải nằm đúng mép ảnh mới, không được lơ lửng
  if (cham.trai && cham.phai) w = Math.min(w, 1);
  if (cham.tren && cham.duoi) w = Math.min(w, tiGoc / tiRa);
  const h = (w * tiRa) / tiGoc;
  let x = cx - w / 2;
  // chân món đồ nằm ở khoảng 3/4 khung khi món cao; món dẹt thì thấp hơn giữa một chút
  const cao = (hop.y1 - hop.y0) / h;
  let y = hop.y0 - h * Math.max(0.06, (1 - cao) * 0.54);
  if (cham.trai && !cham.phai) x = Math.max(x, 0);
  if (cham.phai && !cham.trai) x = Math.min(x, 1 - w);
  if (cham.trai && cham.phai) x = kep(x, 0, 1 - w);
  if (cham.tren && !cham.duoi) y = Math.max(y, 0);
  if (cham.duoi && !cham.tren) y = Math.min(y, 1 - h);
  if (cham.tren && cham.duoi) y = kep(y, 0, 1 - h);
  return { x, y, w, h };
}
