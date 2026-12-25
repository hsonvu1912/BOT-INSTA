// Cầu nối trình duyệt → bộ phân tích thuần, và trộn ảnh + đường cắt thành một khối pixel cho máy vẽ.
import { goiGon, type PhanTichGon } from './goigon';
import { CANH_LUOI, phanTich } from './phantich';

function pixel(nguon: ImageBitmap, w: number, h: number): Uint8ClampedArray {
  const c = new OffscreenCanvas(w, h);
  const x = c.getContext('2d', { willReadFrequently: true })!;
  x.imageSmoothingEnabled = true;
  x.imageSmoothingQuality = 'high';
  x.drawImage(nguon, 0, 0, w, h);
  return x.getImageData(0, 0, w, h).data;
}

/** RGB của ảnh gốc + A của đường cắt (không nhân sẵn alpha), thu về bề rộng tối đa `rongMax`. */
export function tronAnh(anh: ImageBitmap, cat: ImageBitmap, rongMax: number): { w: number; h: number; du: Uint8ClampedArray } {
  const k = Math.min(1, rongMax / anh.width);
  const w = Math.max(8, Math.round(anh.width * k));
  const h = Math.max(8, Math.round(anh.height * k));
  const du = pixel(anh, w, h);
  const c = pixel(cat, w, h);
  for (let i = 3; i < du.length; i += 4) du[i] = c[i];
  return { w, h, du };
}

export function phanTichAnh(anh: ImageBitmap, cat: ImageBitmap): PhanTichGon {
  const { w, h, du } = tronAnh(anh, cat, Math.round((CANH_LUOI * anh.width) / Math.max(anh.width, anh.height)));
  const a = new Uint8ClampedArray(w * h);
  for (let i = 0; i < a.length; i++) a[i] = du[i * 4 + 3];
  return goiGon(phanTich({ w, h, mau: du, cat: a }));
}
