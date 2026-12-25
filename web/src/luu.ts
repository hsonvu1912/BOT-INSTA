// Bấm "Lên lịch": làm ảnh đổi nền còn thiếu → gửi lên bot → ghi lịch.
import { api } from './api';
import { baiDang, coXuat, giuGoc, TRON, type Bai, type Chung, type LuuBai } from './bai';
import { docKho, xuatAnh } from './kho';
import type { KieuVe } from './engine/ve';
import type { Tinh } from './tinh';

/** Đổi cách vẽ (shader, phân tích) thì tăng số này: mã ảnh đổi theo nên bot không dùng lại ảnh kiểu cũ. */
const DOI_MAY_VE = 1;

async function maAnh(id: string, kieu: KieuVe, rong: number, cao: number) {
  const b = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(JSON.stringify([DOI_MAY_VE, id, kieu, rong, cao])));
  return 'nen-' + [...new Uint8Array(b).slice(0, 16)].map((v) => v.toString(16).padStart(2, '0')).join('');
}

export async function lenLich(bai: Bai[], chung: Chung, tinh: Map<string, Tinh>, tien: (xong: number, tong: number) => void) {
  const { tt } = docKho();
  const viec = new Map<string, { id: string; sku: string; kieu: KieuVe; rong: number; cao: number }>();
  const renders = new Map<string, Record<string, string>>();
  for (const b of bai) {
    const k = tinh.get(b.key);
    renders.set(b.key, k?.san ? b.renders : {});
    const t = k?.id ? tt.get(k.id) : undefined;
    if (!k?.id || !k.kieu || k.san || !t || giuGoc(b, k.id, t)) continue;
    const { rong, cao } = coXuat(t);
    const ma = await maAnh(k.id, k.kieu, rong, cao);
    viec.set(ma, { id: k.id, sku: b.sku, kieu: k.kieu, rong, cao });
    renders.set(b.key, { [k.id]: ma });
  }
  const hang = viec.size ? await api.thieu([...viec.keys()]) : [];
  const tong = hang.length;
  let xong = 0;
  tien(0, tong);
  // thợ nền vẽ lần lượt; bốn luồng vì cất lên Drive mỗi ảnh mất vài giây
  await Promise.all(
    [0, 1, 2, 3].map(async () => {
      for (let ma = hang.shift(); ma; ma = hang.shift()) {
        const v = viec.get(ma)!;
        await api.gui(ma, await xuatAnh(v.id, v.kieu, TRON, v.rong, v.cao), v.sku);
        tien(++xong, tong);
      }
    }),
  );
  const theoThuTu = [...baiDang(bai), ...bai.filter((b) => b.bo)];
  return api.luu(
    theoThuTu.map((b): LuuBai =>
      b.khoa ? { key: b.key, locked: true } : b.bo ? { key: b.key, skip: true } : { key: b.key, order: b.media.map((m) => m.id), renders: renders.get(b.key)!, ui: { nen: b.nen, kinh: b.kinh, giu: b.giu, chung } },
    ),
  );
}
