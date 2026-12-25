// Nét cọ sửa đường cắt: người dùng quẹt lên chỗ thừa để xoá, chỗ mất để lấy lại. THUẦN — chỉ mảng số.
//
// Cọ BÁM MÀU: chỉ ăn những điểm giống màu chỗ ĐẶT cọ xuống. Quẹt trên mảng bóng xám thì viền gỗ nâu nằm trong vòng cọ vẫn
// còn nguyên. Màu mốc trôi theo tâm cọ khi màu đổi từ từ (bóng loang), còn tâm cọ nhảy qua mép sang vật khác thì giữ mốc
// cũ — nên quẹt bằng ngón tay trên điện thoại, lỡ lướt hẳn qua món đồ cũng không ăn vào nó.
import { muot } from './luoi';

export interface Net {
  /** true = lấy lại phần bị mất, false = xoá phần thừa */
  them: boolean;
  /** bán kính cọ, theo tỉ lệ bề rộng ảnh */
  r: number;
  /** toạ độ theo tỉ lệ khung 0–1 */
  diem: [number, number][];
}

// Cất cùng lịch đăng trong một ô Google Sheet nên phải gọn: mỗi số 2 ký tự, mỗi điểm 4 ký tự.
const CHU = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';
const so2 = (v: number) => {
  const k = Math.max(0, Math.min(4095, Math.round(v * 4095)));
  return CHU[k >> 6] + CHU[k & 63];
};
const doc2 = (s: string, i: number) => (CHU.indexOf(s[i]) * 64 + CHU.indexOf(s[i + 1])) / 4095;

/** Nối thêm một nét vào chuỗi; bỏ bớt điểm thừa (cọ to thì không cần dày điểm). `ti` = cao / rộng của ảnh. */
export function noiNet(cu: string, n: Net, ti: number): string {
  const giu: [number, number][] = [];
  n.diem.forEach((p, i) => {
    const t = giu.at(-1);
    if (!t || i === n.diem.length - 1 || Math.hypot(p[0] - t[0], (p[1] - t[1]) * ti) > n.r * 0.35) giu.push(p);
  });
  const moi = (n.them ? 't' : 'x') + so2(n.r) + giu.map(([x, y]) => so2(x) + so2(y)).join('');
  return cu ? `${cu}.${moi}` : moi;
}
/** Bỏ nét cuối. */
export const luiNet = (s: string) => s.slice(0, Math.max(0, s.lastIndexOf('.')));

export const docNet = (s: string): Net[] =>
  (/^[tx][\w-]{6,}(\.[tx][\w-]{6,})*$/.test(s) ? s.split('.') : []).map((k) => {
    const diem: [number, number][] = [];
    for (let i = 3; i + 3 < k.length; i += 4) diem.push([doc2(k, i), doc2(k, i + 2)]);
    return { them: k[0] === 't', r: doc2(k, 1), diem };
  });

/**
 * Áp các nét lên đường cắt (kênh A của `du`, RGB là ảnh gốc). Trả về w·h: chỗ người dùng bảo KHÔNG phải món đồ, 0–255
 * — để bộ phân tích đừng tự bù lại; null nếu không có nét nào.
 */
export function apNet(du: Uint8ClampedArray, w: number, h: number, net: string): Uint8Array | null {
  const cac = docNet(net);
  if (!cac.length) return null;
  const xoa = new Uint8Array(w * h);
  const an = new Uint8Array(w * h);
  for (const { them, r, diem } of cac) {
    const R = Math.max(1.5, r * w);
    const px = diem.map(([x, y]) => [x * w, y * h]);
    let [x0, y0, x1, y1] = [w, h, -1, -1];
    let moc: [number, number, number] | null = null; // sáng, sắc đỏ, sắc xanh
    const cham = (cx: number, cy: number) => {
      // màu dưới tâm cọ: trung bình một chấm nhỏ cho khỏi nhiễu
      const o = Math.max(1, R * 0.12);
      let [r0, g0, b0, n] = [0, 0, 0, 0];
      let lien = true; // cả chấm còn cùng màu với mốc, chưa chạm mép vật khác
      for (let j = -1; j <= 1; j++)
        for (let i = -1; i <= 1; i++) {
          const x = Math.round(cx + i * o);
          const y = Math.round(cy + j * o);
          if (x < 0 || y < 0 || x >= w || y >= h) continue;
          const k = (y * w + x) * 4;
          r0 += du[k];
          g0 += du[k + 1];
          b0 += du[k + 2];
          n++;
          const l = (2 * du[k] + 5 * du[k + 1] + du[k + 2]) / 8;
          if (moc && (Math.abs(l - moc[0]) > 30 || Math.hypot(du[k] - l - moc[1], du[k + 2] - l - moc[2]) > 12)) lien = false;
        }
      if (!n) return;
      const sang = (2 * r0 + 5 * g0 + b0) / (8 * n);
      if (!moc || lien) moc = [sang, r0 / n - sang, b0 / n - sang];
      const [l0, cr, cb] = moc;
      const xa = Math.max(0, Math.floor(cx - R));
      const xb = Math.min(w - 1, Math.ceil(cx + R));
      const ya = Math.max(0, Math.floor(cy - R));
      const yb = Math.min(h - 1, Math.ceil(cy + R));
      x0 = Math.min(x0, xa);
      x1 = Math.max(x1, xb);
      y0 = Math.min(y0, ya);
      y1 = Math.max(y1, yb);
      for (let y = ya; y <= yb; y++)
        for (let x = xa; x <= xb; x++) {
          const i = y * w + x;
          if (an[i] === 255) continue;
          const xaTam = Math.hypot(x - cx, y - cy) / R;
          if (xaTam >= 1) continue;
          const k = i * 4;
          const l = (2 * du[k] + 5 * du[k + 1] + du[k + 2]) / 8;
          // cùng sắc mà đậm nhạt khác nhau (bóng loang) thì vẫn ăn; khác sắc thì dừng
          const lech = Math.max(Math.abs(l - l0) / 56, Math.hypot(du[k] - l - cr, du[k + 2] - l - cb) / 24);
          if (lech >= 1) continue;
          const v = 255 * (1 - muot(0.6, 1, lech)) * (1 - muot(0.86, 1, xaTam));
          if (v > an[i]) an[i] = v;
        }
    };
    const buoc = R * 0.3;
    px.forEach(([x, y], i) => {
      if (!i) return cham(x, y);
      const [u, v] = px[i - 1];
      const n = Math.max(1, Math.ceil(Math.hypot(x - u, y - v) / buoc));
      for (let k = 1; k <= n; k++) cham(u + ((x - u) * k) / n, v + ((y - v) * k) / n);
    });
    for (let y = y0; y <= y1; y++)
      for (let i = y * w + x0; i <= y * w + x1; i++) {
        const v = an[i];
        if (!v) continue;
        an[i] = 0;
        const a = i * 4 + 3;
        if (them) {
          du[a] = Math.max(du[a], v);
          xoa[i] = Math.min(xoa[i], 255 - v);
        } else {
          du[a] = Math.min(du[a], 255 - v);
          xoa[i] = Math.max(xoa[i], v);
        }
      }
  }
  return xoa;
}
