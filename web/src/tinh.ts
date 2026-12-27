// Từ lựa chọn của người dùng + kết quả tách nền → ảnh bìa từng bài vẽ thế nào. THUẦN.
import { anhCanDoi, baiDang, chatCua, doanKinh, giuGoc, khoaNen, kieuVe, mauCua, type Bai, type Chung, type Mau } from './bai';
import type { Kho } from './kho';
import type { KieuVe } from './engine/ve';

export interface Tinh {
  mau: Mau;
  /** ảnh bìa cần đổi nền; null = không đổi gì */
  id: string | null;
  kinh: boolean;
  /** ảnh đổi nền làm từ lần lên lịch trước vẫn đúng ý, dùng lại được */
  san: boolean;
  /** null = giữ nền gốc hoặc chưa tách xong */
  kieu: KieuVe | null;
  /** đường cắt có vấn đề, cần người xem */
  canXem: boolean;
}

export function tinhHet(bai: Bai[], chung: Chung, kho: Kho): Map<string, Tinh> {
  const ra = new Map<string, Tinh>();
  baiDang(bai).forEach((b, i) => {
    const mau = mauCua(chung, b, i);
    const id = anhCanDoi(b, mau);
    const tt = id ? kho.tt.get(id) : undefined;
    const kinh = b.kinh ?? doanKinh(b.sku, tt);
    ra.set(b.key, {
      mau, id, kinh,
      san: !!b.daLam && b.daLam === khoaNen(b, mau, chung),
      kieu: tt ? kieuVe(chatCua(mau, tt, b.sku, kinh), chung, b.sku, kinh, b.giuMau) : null,
      canXem: !!id && (kho.loi.has(id) || (!!tt?.nhac.length && !b.net[id])),
    });
  });
  return ra;
}

/** Mã ảnh đổi nền có sẵn trên bot để hiện ngay, không cần tách lại. */
export const maCoSan = (b: Bai, t: Tinh | undefined, id: string) => (b.khoa || t?.san ? b.renders[id] : undefined);

export const kieuCuaAnh = (b: Bai, t: Tinh | undefined, kho: Kho, id: string) => (t?.kieu && t.id === id && !giuGoc(b, id, kho.tt.get(id)) ? t.kieu : null);
