// Nói chuyện với bot. Chữ ký của đợt đăng nằm trong link (?batch=…&k=…), gửi kèm mọi yêu cầu.
import type { ChonBai, LuuBai } from './bai';

const q = new URLSearchParams(location.search);
export const DOT = q.get('batch') ?? '';
const duoi = `?batch=${encodeURIComponent(DOT)}&k=${encodeURIComponent(q.get('k') ?? '')}`;
const duong = (loai: string, id?: string) => `${import.meta.env.BASE_URL}api/${loai}${id ? `/${id}` : ''}${duoi}`;

export interface SlideMay { id: string; name: string; video: boolean }
export interface BaiMay {
  key: string;
  sku: string;
  /** mốc giờ đăng (ms) */
  time: number;
  status: string;
  permalink: string;
  /** đang hoặc đã đăng: chỉ xem */
  locked: boolean;
  skipped: boolean;
  media: SlideMay[];
  ui: ChonBai | null;
  /** ảnh gốc → bản đã đổi nền đang chờ đăng */
  renders: Record<string, string>;
  /** bot đã mất ảnh đổi nền của bài này, phải làm lại */
  lost: boolean;
  error: string | null;
}
export interface DotMay { shop: string; posts: BaiMay[]; canCut: boolean; persistent: boolean }

async function goi(url: string, init?: RequestInit): Promise<Response> {
  let r: Response;
  try {
    r = await fetch(url, init);
  } catch {
    throw new Error('Không nối được tới bot. Kiểm tra mạng rồi thử lại.');
  }
  if (r.ok) return r;
  const loi = ((await r.json().catch(() => null)) as { error?: string } | null)?.error;
  throw new Error(loi ?? `Bot trả lỗi ${r.status}.`);
}
const gui = async <T,>(loai: string, than: unknown) => (await goi(duong(loai), { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(than) })).json() as Promise<T>;

export const api = {
  dot: async () => (await goi(duong('batch'))).json() as Promise<DotMay>,
  nho: (id: string) => duong('thumb', id),
  video: (id: string) => duong('video', id),
  anhNen: (ma: string) => duong('render', ma),
  anhGoc: (id: string) => duong('photo', id),
  tai: async (loai: 'photo' | 'cut', id: string) => (await goi(duong(loai, id))).blob(),
  thieu: async (ids: string[]) => (await gui<{ missing: string[] }>('missing', { ids })).missing,
  gui: (ma: string, b: Blob, sku: string) => goi(`${duong('render', ma)}&sku=${encodeURIComponent(sku)}`, { method: 'PUT', headers: { 'content-type': 'image/jpeg' }, body: b }),
  luu: (posts: LuuBai[]) => gui<{ kept: number; skipped: number; notified: boolean }>('save', { posts }),
};
