// Thợ phân tích: nhìn ảnh gốc + đường cắt để tìm phông, bóng, mép kính… Nặng (cỡ giây mỗi ảnh) nên đứng riêng khỏi
// thợ vẽ; mở vài thợ cùng lúc thì tách cả loạt ảnh mà đổi màu vẫn tức thì.
import type { PhanTichGon } from './goigon';
import { phanTichAnh } from './phantich-anh';

export interface KetQua { pt: PhanTichGon; rongGoc: number; caoGoc: number }

self.onmessage = async (e: MessageEvent<{ so: number; anh: Blob; cat: Blob; net: string }>) => {
  const { so, anh, cat, net } = e.data;
  const gui = (m: object, chuyen: Transferable[] = []) => (self as unknown as Worker).postMessage({ so, ...m }, chuyen);
  try {
    const [a, c] = await Promise.all([anh, cat].map((b) => createImageBitmap(b, { premultiplyAlpha: 'none', imageOrientation: 'from-image' })));
    const pt = phanTichAnh(a, c, net);
    const kq: KetQua = { pt, rongGoc: a.width, caoGoc: a.height };
    a.close();
    c.close();
    gui({ kq }, [pt.phong.buffer, pt.gan.du.buffer, pt.quanh.du.buffer, pt.duc.du.buffer]);
  } catch (loi) {
    gui({ loi: (loi as Error).message || String(loi) });
  }
};
