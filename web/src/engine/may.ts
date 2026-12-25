// Đầu dây phía giao diện của các thợ nền: một thợ vẽ (giữ card đồ hoạ) và vài thợ phân tích.
import type { Cua } from './khung';
import type { TomTat, Viec } from './may.worker';
import type { KetQua } from './phantich.worker';
import type { KieuVe } from './ve';

export type { TomTat };

/** Gọi một worker như gọi hàm. */
function day(w: Worker) {
  const cho = new Map<number, { xong: (v: never) => void; hong: (e: Error) => void }>();
  let so = 0;
  w.onmessage = (e: MessageEvent<{ so: number; kq?: unknown; loi?: string }>) => {
    const c = cho.get(e.data.so);
    cho.delete(e.data.so);
    if (!c) return;
    if (e.data.loi !== undefined) c.hong(new Error(e.data.loi));
    else c.xong(e.data.kq as never);
  };
  w.onerror = (e) => {
    for (const c of cho.values()) c.hong(new Error(e.message || 'Bộ xử lý ảnh bị dừng'));
    cho.clear();
  };
  return {
    dangCho: () => cho.size,
    goi: <T>(than: object, chuyen: Transferable[] = []) =>
      new Promise<T>((xong, hong) => {
        cho.set(++so, { xong, hong });
        w.postMessage({ so, ...than }, chuyen);
      }),
  };
}

const ve = day(new Worker(new URL('./may.worker.ts', import.meta.url), { type: 'module' }));
const goi = <T>(viec: Viec, chuyen?: Transferable[]) => ve.goi<T>({ viec }, chuyen);

const SO_THO = Math.min(3, Math.max(1, (navigator.hardwareConcurrency || 4) >> 1));
const tho: ReturnType<typeof day>[] = [];
/** Thợ phân tích đang rảnh nhất; chỉ mở thêm khi thật sự cần. */
function thoRanh() {
  const r = tho.find((t) => !t.dangCho());
  if (r) return r;
  if (tho.length < SO_THO) {
    const t = day(new Worker(new URL('./phantich.worker.ts', import.meta.url), { type: 'module' }));
    tho.push(t);
    return t;
  }
  return tho.reduce((a, b) => (b.dangCho() < a.dangCho() ? b : a));
}

export const may = {
  nap: async (id: string, anh: Blob, cat: Blob, net: string): Promise<TomTat> => {
    const { pt, rongGoc, caoGoc } = await thoRanh().goi<KetQua>({ anh, cat, net });
    const { phong, gan, quanh, duc, ...nhe } = pt;
    await goi<null>({ loai: 'nap', id, anh, cat, net, pt }, [phong.buffer, gan.du.buffer, quanh.du.buffer, duc.du.buffer]);
    return { ...nhe, rongGoc, caoGoc, net };
  },
  ve: (id: string, kieu: KieuVe, cua: Cua, rong: number, cao: number, goc = false) => goi<ImageBitmap>({ loai: 've', id, kieu, cua, rong, cao, goc }),
  xuat: (id: string, kieu: KieuVe, cua: Cua, rong: number, cao: number, dinh: 'image/jpeg' | 'image/png') =>
    goi<Blob>({ loai: 'xuat', id, kieu, cua, rong, cao, dinh }),
  mau: (kieu: KieuVe, rong: number, cao: number) => goi<ImageBitmap>({ loai: 'mau', kieu, rong, cao }),
  bo: (id: string) => goi<null>({ loai: 'bo', id }),
};
