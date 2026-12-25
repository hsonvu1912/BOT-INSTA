// Thợ vẽ: dựng nền mới bằng card đồ hoạ, ngoài luồng giao diện. Nói chuyện qua `may.ts`.
import { docAnhSang, type AnhSang } from './anhsang';
import type { Van } from './chatlieu';
import type { Cua } from './khung';
import { tronAnh } from './phantich-anh';
import type { PhanTichGon } from './goigon';
import { MayVe, type Goi, type KieuVe } from './ve';

/** Phần kết quả phân tích mà giao diện cần (không có các mảng nặng). */
export type TomTat = Omit<PhanTichGon, 'phong' | 'gan' | 'quanh' | 'duc'> & { rongGoc: number; caoGoc: number; /** nét sửa đường cắt đã tính vào */ net: string };

export type Viec =
  | { loai: 'nap'; id: string; anh: Blob; cat: Blob; net: string; pt: PhanTichGon }
  | { loai: 've'; id: string; kieu: KieuVe; cua: Cua; rong: number; cao: number; goc?: boolean }
  | { loai: 'xuat'; id: string; kieu: KieuVe; cua: Cua; rong: number; cao: number; dinh: 'image/jpeg' | 'image/png' }
  | { loai: 'mau'; kieu: KieuVe; rong: number; cao: number }
  | { loai: 'bo'; id: string };

const canvas = new OffscreenCanvas(16, 16);
let may: MayVe | null = null;
const layMay = () => (may ??= new MayVe(canvas));

interface Muc {
  anh: Blob;
  cat: Blob;
  /** nét người dùng sửa đường cắt */
  net: string;
  pt: PhanTichGon;
  /** bản nhỏ đang nằm trong card đồ hoạ */
  nho: Goi | null;
  /** ánh sáng đèn trong kính, tính lần đầu khi món này được đánh dấu thuỷ tinh */
  sang?: AnhSang;
}
const kho = new Map<string, Muc>();
const RONG_XEM = 1000;
// Card đồ hoạ chỉ giữ một số bản nhỏ dùng gần nhất (~7 MB / ảnh); phần còn lại nạp lại từ file khi cần.
const SO_GIU = ((navigator as { deviceMemory?: number }).deviceMemory ?? 8) >= 8 ? 80 : 24;

const giaiMa = (b: Blob) => createImageBitmap(b, { premultiplyAlpha: 'none', imageOrientation: 'from-image' });

async function haiAnh(m: { anh: Blob; cat: Blob }) {
  return Promise.all([giaiMa(m.anh), giaiMa(m.cat)]);
}

async function layNho(id: string): Promise<Goi> {
  const m = kho.get(id);
  if (!m) throw new Error('Ảnh chưa nạp');
  if (!m.nho) {
    const [a, c] = await haiAnh(m);
    m.nho = layMay().nap(tronAnh(a, c, RONG_XEM, m.net), m.pt);
    a.close();
    c.close();
  }
  // vừa dùng ⇒ đưa về cuối hàng; dư thì bỏ cái lâu không dùng nhất
  kho.delete(id);
  kho.set(id, m);
  let dem = 0;
  for (const [, k] of [...kho].reverse()) if (k.nho && ++dem > SO_GIU) (layMay().xa(k.nho), (k.nho = null));
  return m.nho;
}

/** Kính có màu thì đọc bản đồ ánh sáng rồi đưa vào card đồ hoạ; món khác bỏ qua. */
async function napSang(m: Muc, g: Goi, kieu: KieuVe): Promise<void> {
  if (g.sang || !kieu.thuyTinh || Math.hypot(...m.pt.sacKinh) < 0.2) return;
  if (!m.sang) {
    const [a, c] = await haiAnh(m);
    const { phong, duc, hop, w, h } = m.pt;
    m.sang = docAnhSang(tronAnh(a, c, RONG_XEM, m.net), { w, h, du: phong }, duc, hop);
    a.close();
    c.close();
  }
  layMay().napSang(g, m.sang);
}

async function napVan(van: Van | undefined) {
  if (!van || !van.url || layMay().coVan(van.url)) return;
  const r = await fetch(van.url);
  if (!r.ok) throw new Error('Không tải được ảnh chất liệu');
  const b = await createImageBitmap(await r.blob());
  layMay().napVan(van.url, b);
  b.close();
}

let trong: Goi | null = null;
/** Gói rỗng (không có món đồ) để vẽ ô mẫu chất liệu. */
function goiTrong(): Goi {
  const pt: PhanTichGon = {
    w: 1,
    h: 1,
    phong: new Uint8Array([200, 200, 200, 255]),
    gan: { w: 1, h: 1, du: new Uint8Array(4) },
    quanh: { w: 1, h: 1, du: new Uint8Array(1) },
    duc: { w: 1, h: 1, du: new Uint8Array([0, 0, 255, 0]) },
    tiTrong: 0,
    netKinh: 0,
    sacKinh: [0, 0, 0],
    hop: { x0: 0.3, y0: 0.3, x1: 0.7, y1: 0.72 },
    cham: { trai: false, phai: false, tren: false, duoi: false },
    huongDen: 1,
    mauPhong: [0.7, 0.7, 0.7],
    mauDo: [0.5, 0.5, 0.5],
    mauNhan: [0.5, 0.5, 0.5],
    doRuc: 0,
    bongThat: false,
    nhac: [],
  };
  return (trong ??= layMay().nap({ w: 1, h: 1, du: new Uint8ClampedArray(4) }, pt));
}

async function lam(v: Viec): Promise<unknown> {
  switch (v.loai) {
    case 'nap': {
      const cu = kho.get(v.id);
      if (cu?.nho) layMay().xa(cu.nho);
      kho.set(v.id, { anh: v.anh, cat: v.cat, net: v.net, pt: v.pt, nho: null });
      return null;
    }
    case 've': {
      await napVan(v.kieu.van);
      const g = await layNho(v.id);
      await napSang(kho.get(v.id)!, g, v.kieu);
      layMay().ve(g, v.kieu, v.cua, v.rong, v.cao, v.goc);
      return canvas.transferToImageBitmap();
    }
    case 'xuat': {
      const m = kho.get(v.id);
      if (!m) throw new Error('Ảnh chưa nạp');
      await napVan(v.kieu.van);
      const [a, c] = await haiAnh(m);
      const g = layMay().nap(tronAnh(a, c, layMay().coMax, m.net), m.pt);
      a.close();
      c.close();
      try {
        await napSang(m, g, v.kieu);
        layMay().ve(g, v.kieu, v.cua, v.rong, v.cao);
        return await canvas.convertToBlob({ type: v.dinh, quality: 0.93 });
      } finally {
        layMay().xa(g);
      }
    }
    case 'mau':
      await napVan(v.kieu.van);
      layMay().ve(goiTrong(), v.kieu, { x: 0, y: 0, w: 1, h: 1 }, v.rong, v.cao);
      return canvas.transferToImageBitmap();
    case 'bo': {
      const m = kho.get(v.id);
      if (m?.nho) layMay().xa(m.nho);
      kho.delete(v.id);
      return null;
    }
  }
}

// Làm từng việc một: các việc dùng chung một canvas nên không được chen nhau.
let hang: Promise<unknown> = Promise.resolve();
self.onmessage = (e: MessageEvent<{ so: number; viec: Viec }>) => {
  const { so, viec } = e.data;
  hang = hang.then(async () => {
    try {
      const kq = await lam(viec);
      (self as unknown as Worker).postMessage({ so, kq }, kq instanceof ImageBitmap ? [kq] : []);
    } catch (loi) {
      (self as unknown as Worker).postMessage({ so, loi: (loi as Error).message || String(loi) });
    }
  });
};
