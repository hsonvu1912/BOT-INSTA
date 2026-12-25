// KHUNG HÌNH ĐẦU của video = thứ Instagram lấy làm ảnh bìa khi không chỉ định gì. Ảnh nhỏ của Drive thường là một
// khung hình khác nên không dùng thay được.
import { api } from './api';

const nho = new Map<string, Promise<string>>();
let dang = 0;
const cho: (() => void)[] = [];

async function lay(id: string): Promise<string> {
  if (dang >= 2) await new Promise<void>((ok) => cho.push(ok));
  dang++;
  const v = document.createElement('video');
  try {
    v.muted = v.playsInline = true;
    v.preload = 'auto';
    await new Promise<void>((ok, hong) => {
      const het = setTimeout(() => hong(new Error('quá lâu')), 25_000);
      const xong = () => (clearTimeout(het), ok());
      v.onerror = () => (clearTimeout(het), hong(new Error('trình duyệt không đọc được video')));
      v.onseeked = xong;
      // Safari trên iPhone chỉ chịu dựng hình khi có lệnh tua
      v.onloadedmetadata = () => (v.currentTime = 0.001);
      v.src = api.video(id);
      v.load();
    });
    const c = document.createElement('canvas');
    const k = Math.min(1, 900 / v.videoWidth);
    c.width = Math.round(v.videoWidth * k);
    c.height = Math.round(v.videoHeight * k);
    c.getContext('2d')!.drawImage(v, 0, 0, c.width, c.height);
    const b = await new Promise<Blob | null>((ok) => c.toBlob(ok, 'image/jpeg', 0.88));
    if (!b) throw new Error('không chụp được khung hình');
    return URL.createObjectURL(b);
  } finally {
    v.removeAttribute('src');
    v.load();
    dang--;
    cho.shift()?.();
  }
}
export function khungDau(id: string): Promise<string> {
  let p = nho.get(id);
  if (!p) {
    p = lay(id);
    nho.set(id, p);
    p.catch(() => nho.delete(id));
  }
  return p;
}
