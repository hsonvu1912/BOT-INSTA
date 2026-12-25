// Kho ảnh đã tách nền: tải ảnh gốc + đường cắt, đưa cho thợ nền phân tích, nhớ kết quả.
// Bộ nhớ chỉ giữ phần nặng của một số ảnh dùng gần nhất; ảnh khác nạp lại khi cần (file đã nằm trong cache trình duyệt).
import { useSyncExternalStore } from 'react';
import { api } from './api';
import type { Cua } from './engine/khung';
import { may, type TomTat } from './engine/may';
import type { KieuVe } from './engine/ve';

const GIU = ((navigator as { deviceMemory?: number }).deviceMemory ?? 4) >= 8 ? 90 : 28;
const LUONG = 6;

export interface Kho { tt: Map<string, TomTat>; loi: Map<string, string> }
let anh: Kho = { tt: new Map(), loi: new Map() };
const nghe = new Set<() => void>();
const bao = (moi: Partial<Kho>) => {
  anh = { ...anh, ...moi };
  for (const f of nghe) f();
};
export const useKho = () => useSyncExternalStore((f) => (nghe.add(f), () => nghe.delete(f)), () => anh);
export const docKho = () => anh;

/** nét người dùng sửa đường cắt, theo ảnh; đổi nét thì phải phân tích lại ảnh đó */
let nets: Record<string, string> = {};
const netCua = (id: string) => nets[id] ?? '';

/** ảnh đang nằm trong thợ nền (kèm nét sửa lúc nạp), cũ nhất đứng đầu */
const trong = new Map<string, string>();
const dangNap = new Map<string, Promise<void>>();

/** File của vài ảnh vừa dùng: đang sửa đường cắt thì mỗi nét khỏi tải lại */
const tep = new Map<string, [Blob, Blob]>();
async function layTep(id: string): Promise<[Blob, Blob]> {
  const f = tep.get(id) ?? (await Promise.all([api.tai('photo', id), api.tai('cut', id)]));
  tep.delete(id);
  tep.set(id, f);
  if (tep.size > 3) tep.delete(tep.keys().next().value!);
  return f;
}

function nap(id: string): Promise<void> {
  const net = netCua(id);
  if (trong.get(id) === net) return trong.delete(id), trong.set(id, net), Promise.resolve();
  let p = dangNap.get(id);
  if (!p) {
    p = (async () => {
      const [goc, cat] = await layTep(id);
      const tt = await may.nap(id, goc, cat, net);
      trong.set(id, net);
      if (trong.size > GIU) {
        const cu = trong.keys().next().value!;
        trong.delete(cu);
        void may.bo(cu);
      }
      if (anh.tt.get(id)?.net !== net) bao({ tt: new Map(anh.tt).set(id, tt) });
      if (anh.loi.has(id)) thuLai([id]);
    })().finally(() => dangNap.delete(id));
    dangNap.set(id, p);
  }
  return p;
}

async function voi<T>(id: string, lam: () => Promise<T>): Promise<T> {
  for (let i = 0; ; i++) {
    do await nap(id);
    while (trong.has(id) && trong.get(id) !== netCua(id)); // vừa sửa thêm nét trong lúc đang nạp
    try {
      return await lam();
    } catch (e) {
      // vừa bị nhường chỗ cho ảnh khác ngay trước lúc vẽ
      if (i > 2 || (e as Error).message !== 'Ảnh chưa nạp') throw e;
      trong.delete(id);
    }
  }
}
export const veAnh = (id: string, kieu: KieuVe, cua: Cua, rong: number, cao: number, goc?: boolean) => voi(id, () => may.ve(id, kieu, cua, rong, cao, goc));
export const xuatAnh = (id: string, kieu: KieuVe, cua: Cua, rong: number, cao: number) => voi(id, () => may.xuat(id, kieu, cua, rong, cao, 'image/jpeg'));

// ---- hàng đợi tách nền ----
let hang: string[] = [];
let chay = 0;
const xongHang = new Set<() => void>();
const canLam = (id: string) => !anh.loi.has(id) && anh.tt.get(id)?.net !== netCua(id);
function bom() {
  while (chay < LUONG && hang.length) {
    const id = hang.shift()!;
    if (!canLam(id)) continue;
    chay++;
    nap(id)
      .catch((e) => bao({ loi: new Map(anh.loi).set(id, (e as Error).message) }))
      .finally(() => {
        chay--;
        if (canLam(id)) hang.unshift(id);
        bom();
      });
  }
  if (!chay && !hang.length) {
    for (const f of xongHang) f();
    xongHang.clear();
  }
}
/** Danh sách ảnh cần tách, gấp nhất đứng đầu. Gọi lại thì thay hàng cũ. */
export function canTach(ids: string[]) {
  hang = ids.filter(canLam);
  bom();
}
/** Nét sửa đường cắt của mọi ảnh. Ảnh nào đã tách mà nét vừa đổi thì phân tích lại ngay. */
export function datNet(moi: Record<string, string>) {
  nets = moi;
  const doi = [...anh.tt.keys()].filter(canLam);
  if (!doi.length) return;
  hang = [...new Set([...doi, ...hang])];
  bom();
}
/** Chờ hàng đợi hiện tại chạy hết. */
export const choTach = () => new Promise<void>((ok) => (!chay && !hang.length ? ok() : void xongHang.add(ok)));
export const thuLai = (ids: string[]) => bao({ loi: new Map([...anh.loi].filter(([id]) => !ids.includes(id))) });
