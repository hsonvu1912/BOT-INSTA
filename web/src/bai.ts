// Trạng thái của trang: thứ tự bài, ảnh bìa, nền từng bài. THUẦN — không mạng, không DOM.
import { hexTuyenTinh, timChat, veHex, type ChatLieu } from './engine/chatlieu';
import type { Cua } from './engine/khung';
import type { TomTat } from './engine/may.worker';
import { phoiKinh, phoiMau } from './engine/phoimau';
import type { KieuVe } from './engine/ve';
import type { BaiMay, DotMay, SlideMay } from './api';

/** 'goc' = giữ nền gốc · 'tu-dong' = máy tự phối theo món · '#rrggbb' = màu tự chọn · còn lại = mã trong bảng chất liệu */
export type Mau = string;

export interface Chung {
  kieu: 'goc' | 'cung' | 'sole';
  cung: Mau;
  soLe: Mau[];
  canh: 'lien' | 'ban';
  bong: number;
}
export const CHUNG_DAU: Chung = { kieu: 'goc', cung: 'giay-kem', soLe: ['giay-kem', 'giay-gach'], canh: 'lien', bong: 1 };

/** Đổi cách vẽ (shader, phân tích) thì tăng số này: ảnh làm bằng máy cũ sẽ được làm lại, bot không dùng lại nhầm. */
export const DOI_MAY = 3;
/** Đời 3 chỉ đổi cách dựng kính có màu, mà kính có màu luôn do người dùng tự tick ⇒ ảnh đời 2 khác thì vẫn dùng được. */
const conDung = (ui: ChonBai | null | undefined) => ui?.may === DOI_MAY || (ui?.may === 2 && ui.kinh !== true);

/** Mức rõ màu mặc định của kính có màu. */
export const GIU_MAU = 0.5;
export const kinhCoMau = (tt: TomTat | undefined) => !!tt && Math.hypot(...tt.sacKinh) >= 0.2;

/** Phần người dùng chọn cho một bài, cất cùng lịch đăng để mở lại còn nguyên. */
export interface ChonBai {
  /** null = theo mẫu chung */
  nen: Mau | null;
  /** null = máy tự đoán */
  kinh: boolean | null;
  /** ảnh nào giữ nền gốc khi làm bìa; không có trong bảng = máy tự quyết theo chất lượng đường cắt */
  giu: Record<string, boolean>;
  /** nét cọ sửa đường cắt, theo ảnh (xem engine/net.ts) */
  net: Record<string, string>;
  /** kính có màu: 0 = nhìn xuyên hết ra nền, 1 = màu kính rõ nhất */
  giuMau: number;
  chung?: Chung;
  /** DOI_MAY lúc làm ảnh */
  may?: number;
}
export interface Bai extends Omit<BaiMay, 'ui' | 'skipped' | 'locked'>, Omit<ChonBai, 'chung' | 'may'> {
  khoa: boolean;
  bo: boolean;
  /** khoaNen lúc lên lịch lần trước; còn khớp thì dùng lại ảnh đã làm, khỏi tách nền lại */
  daLam: string;
}
export type LuuBai = { key: string; locked?: true; skip?: boolean; order?: string[]; renders?: Record<string, string>; ui?: ChonBai };

export function tuMayChu(d: DotMay): { bai: Bai[]; chung: Chung } {
  const bai = d.posts.map(({ ui, skipped, locked, ...b }): Bai => ({ ...b, daLam: '', khoa: locked, bo: skipped, nen: ui?.nen ?? null, kinh: ui?.kinh ?? null, giu: ui?.giu ?? {}, net: ui?.net ?? {}, giuMau: ui?.giuMau ?? GIU_MAU }));
  const mayMoi = new Set(d.posts.flatMap((p) => (conDung(p.ui) ? [p.key] : [])));
  const co = d.posts.find((p) => !p.skipped && p.ui?.chung)?.ui?.chung;
  const chung = { ...CHUNG_DAU, ...co };
  baiDang(bai).forEach((b, i) => {
    if (mayMoi.has(b.key) && Object.keys(b.renders).length && !b.lost) b.daLam = khoaNen(b, mauCua(chung, b, i), chung);
  });
  return { bai, chung };
}

/** Mọi thứ quyết định ảnh bìa đổi nền trông ra sao. */
export const khoaNen = (b: Bai, mau: Mau, c: Chung) => JSON.stringify([mau, c.canh, c.bong, b.media[0]?.id, b.kinh, b.giu[b.media[0]?.id], b.net[b.media[0]?.id], b.giuMau]);

/** Bài đã lên lịch với ảnh làm bằng máy vẽ đời cũ: bấm Cập nhật lịch là có ảnh mới. */
export const anhDoiCu = (b: Bai) => !b.khoa && !b.bo && !b.lost && !b.daLam && Object.keys(b.renders).length > 0;

export const doiBia = (media: SlideMay[], id: string) => [...media.filter((m) => m.id === id), ...media.filter((m) => m.id !== id)];

/** Bài sẽ lên Instagram, theo thứ tự đăng: bài đã khoá đứng trước. */
export const baiDang = (bai: Bai[]) => [...bai.filter((b) => b.khoa && !b.bo), ...bai.filter((b) => !b.khoa && !b.bo)];

/** Nền của bài đứng thứ `i`. So le tính theo thứ tự đăng: lưới Instagram 3 cột nên 2 màu tự thành bàn cờ. */
export function mauCua(chung: Chung, b: Pick<Bai, 'nen'>, i: number): Mau {
  if (b.nen !== null) return b.nen;
  if (chung.kieu === 'goc') return 'goc';
  return chung.kieu === 'cung' ? chung.cung : chung.soLe[i % chung.soLe.length];
}

/** Đường cắt hỏng hoặc có thể mất một phần món đồ ⇒ mặc định không đổi nền ảnh đó. */
export const catLoi = (tt: TomTat | undefined) => !!tt?.nhac.some((n) => n === 'cat-hong' || n === 'cat-thieu');

/** Người dùng chưa chọn thì theo chất lượng đường cắt; đã tự tay sửa đường cắt tức là muốn đổi nền. */
export const giuGoc = (b: Bai, id: string, tt: TomTat | undefined) => b.giu[id] ?? (!b.net[id] && catLoi(tt));

/** CHỈ ẢNH BÌA được đổi nền; các ảnh sau giữ nguyên. null = không có gì để đổi (giữ nền gốc, hoặc bìa là video). */
export function anhCanDoi(b: Bai, mau: Mau): string | null {
  const bia = b.media[0];
  return b.khoa || b.bo || mau === 'goc' || !bia || bia.video || b.giu[bia.id] === true ? null : bia.id;
}

/** 2 chữ hãng + LY = ly; phải khớp thêm vùng trong vì cốc sứ trắng trên phông trắng cũng "trong" gần bằng kính. */
export const doanKinh = (sku: string, tt: TomTat | undefined) => /^\p{L}{2}LY\d/iu.test(sku.normalize('NFC').trim()) && !!tt && tt.tiTrong > 0.35;

/** Chất liệu thật sự dùng. */
export function chatCua(mau: Mau, tt: TomTat | undefined, sku: string, kinh: boolean): ChatLieu {
  if (mau[0] === '#') return { id: mau, ten: 'Màu riêng', loai: 'giay', mau };
  if (mau === 'tu-dong') return kinh ? phoiKinh(sku) : tt ? phoiMau(tt.mauDo, tt.mauNhan, tt.doRuc, sku) : timChat('giay-kem')!;
  return timChat(mau) ?? timChat('giay-kem')!;
}

const pha = (hex: string) => {
  const c = hexTuyenTinh(hex);
  return veHex([c[0] * 0.45 + 0.473, c[1] * 0.45 + 0.4565, c[2] * 0.45 + 0.429]);
};

export function kieuVe(c: ChatLieu, chung: Pick<Chung, 'canh' | 'bong'>, sku: string, thuyTinh: boolean, giuMau = GIU_MAU): KieuVe {
  let hat = 0;
  for (const k of sku) hat = (hat * 33 + k.charCodeAt(0)) % 997;
  return {
    loai: c.loai, mau: c.mau, mau2: c.mau2 ?? c.mau, mau3: c.mau3 ?? c.mau, van: c.van,
    tuong: chung.canh === 'ban' ? (c.tuong ?? pha(c.mau)) : null,
    goc: 33, coVan: 1, bong: chung.bong, canTrang: 0.6, canSang: 1, thuyTinh, giuMau: thuyTinh ? giuMau : GIU_MAU,
    // mỗi món một khúc vân khác nhau
    hat: hat / 997,
  };
}

export const TRON: Cua = { x: 0, y: 0, w: 1, h: 1 };
const RONG_IG = 1440; // Instagram không giữ ảnh rộng hơn mức này
/** Giữ nguyên bố cục ảnh gốc, chỉ thay nền. */
export function coXuat(tt: Pick<TomTat, 'rongGoc' | 'caoGoc'>): { rong: number; cao: number } {
  const rong = Math.min(RONG_IG, tt.rongGoc);
  return { rong, cao: Math.round((rong * tt.caoGoc) / tt.rongGoc) };
}

/** Giờ đăng thật sau khi bấm Lên lịch; giống liveSlots() ở src/plan.js của bot. */
export function gioDang(khung: number[], now: number): number[] {
  let truoc: number | null = null;
  return khung.map((s, i) => {
    const t: number = truoc === null ? (s > now ? s : now + 120_000) : Math.max(s, truoc + Math.min(s - khung[i - 1], 300_000));
    truoc = t;
    return t;
  });
}
