import { expect, it } from 'vitest';
import { docAnhSang } from './anhsang';

const W = 200;
/** Món kính hồng 100×100 giữa phông trắng; `dam(x)` = màu tại cột x (0–1 trong món). */
function dung(mau: (x: number, y: number) => [number, number, number]) {
  const du = new Uint8ClampedArray(W * W * 4);
  const phong = new Uint8Array(W * W * 4).fill(230);
  const duc = new Uint8Array(100 * 100 * 4).fill(255);
  for (let y = 0; y < W; y++)
    for (let x = 0; x < W; x++) {
      const trong = x >= 50 && x < 150 && y >= 50 && y < 150;
      du.set(trong ? [...mau((x - 50) / 100, (y - 50) / 100), 255] : [230, 230, 230, 0], (y * W + x) * 4);
    }
  const r = docAnhSang({ w: W, h: W, du }, { w: W, h: W, du: phong }, { w: 100, h: 100, du: duc }, { x0: 0.25, y0: 0.25, x1: 0.75, y1: 0.75 });
  /** tỉ lệ ánh đèn tại một điểm của món đồ */
  const g = (x: number, y: number) => {
    const [kx, ky, kw, kh] = r.khung;
    const j = Math.floor(((0.25 + x / 2 - kx) / kw) * r.canh);
    const i = Math.floor(((0.25 + y / 2 - ky) / kh) * r.canh);
    return r.du[(i * r.canh + j) * 4] / 255;
  };
  return g;
}

it('chỗ kính dày (đậm màu) giữ ánh đèn, chỗ mỏng thì để nền xuyên qua', () => {
  const g = dung((x) => (x < 0.5 ? [225, 220, 218] : [225, 130, 110]));
  expect(g(0.2, 0.5)).toBeLessThan(0.06);
  expect(g(0.8, 0.5)).toBeGreaterThan(0.35);
});

it('mép món đồ không bị nền trắng bên ngoài làm nhạt đi', () => {
  const g = dung(() => [225, 130, 110]);
  expect(Math.abs(g(0.02, 0.5) - g(0.5, 0.5))).toBeLessThan(0.03);
});

it('thân đục: đốm đèn nhạt màu trên thân không thành lỗ đen', () => {
  const g = dung((x, y) => (Math.hypot(x - 0.5, y - 0.5) < 0.04 ? [200, 205, 215] : [20, 60, 190]));
  expect(g(0.5, 0.5)).toBeGreaterThan(0.35);
});
