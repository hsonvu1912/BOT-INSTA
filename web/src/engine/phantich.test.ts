// Cảnh dựng bằng số: phông trắng sáng lệch, bóng đổ, món đồ — biết trước đáp án nên soi được engine đo đúng hay sai.
import { describe, expect, it } from 'vitest';
import { goiGon } from './goigon';
import { muot } from './luoi';
import { phanTich, type AnhNho } from './phantich';

const W = 320;
const H = 400;
type Mau = [number, number, number];
const srgb = (v: number) => 255 * (v <= 0.0031308 ? v * 12.92 : 1.055 * Math.pow(v, 1 / 2.4) - 0.055);
const phongSach = (x: number, y: number): Mau => {
  const l = 0.66 + 0.08 * (x / W) + 0.05 * (y / H);
  return [l * 0.98, l, l * 1.03];
};
/** bóng thật: vệt mềm bên trái chân món đồ, tối nhất 35% */
const bongThat = (x: number, y: number) => 1 - 0.35 * Math.exp(-(((x - 95) / 38) ** 2) - ((y - 285) / 16) ** 2);
const trongHop = (x: number, y: number) => x >= 120 && x < 200 && y >= 150 && y < 300;

/** `ve(x, y, nen)` trả màu tuyến tính của điểm và có nằm trong đường cắt không. */
function canh(ve: (x: number, y: number, nen: Mau) => { mau: Mau; cat: boolean } | null): AnhNho {
  const mau = new Uint8ClampedArray(W * H * 4);
  const cat = new Uint8ClampedArray(W * H);
  for (let y = 0; y < H; y++)
    for (let x = 0; x < W; x++) {
      const i = y * W + x;
      const b = bongThat(x, y);
      const nen = phongSach(x, y).map((v) => v * b) as Mau;
      const v = ve(x, y, nen);
      (v?.mau ?? nen).forEach((k, c) => (mau[i * 4 + c] = srgb(k)));
      mau[i * 4 + 3] = 255;
      cat[i] = v?.cat ? 255 : 0;
    }
  return { w: W, h: H, mau, cat };
}
const hopDo = canh((x, y) => (trongHop(x, y) ? { mau: [0.5, 0.05, 0.04], cat: true } : null));

describe('phanTich', () => {
  const pt = phanTich(hopDo);
  const bong = (x: number, y: number) => pt.phong[(y * W + x) * 4 + 3];

  it('đo đúng hộp ôm, màu phông và hướng đèn', () => {
    expect(pt.hop.x0).toBeCloseTo(120 / W, 2);
    expect(pt.hop.y1).toBeCloseTo(300 / H, 2);
    expect(pt.bongThat).toBe(true);
    expect(pt.mauPhong[2]).toBeGreaterThan(pt.mauPhong[0]);
    expect(pt.huongDen).toBeGreaterThan(0.3); // bóng đổ bên trái ⇒ đèn bên phải
    expect(pt.nhac).toEqual([]);
  });

  it('lấy lại được bóng thật, còn phông loang sáng tối thì không bị coi là bóng', () => {
    for (const [x, y] of [[95, 285], [80, 285], [105, 275]]) expect(Math.abs(bong(x, y) - bongThat(x, y))).toBeLessThan(0.06);
    for (const [x, y] of [[20, 30], [300, 30], [300, 380], [260, 200]]) expect(bong(x, y)).toBeGreaterThan(0.985);
  });

  it('gói 8 bit giữ đúng cỡ và giá trị', () => {
    const g = goiGon(pt);
    expect(g.phong.length).toBe(W * H * 4);
    expect(g.duc.du.length).toBe(g.duc.w * g.duc.h * 4);
    expect(g.phong[(285 * W + 95) * 4 + 3] / 255).toBeCloseTo(bong(95, 285), 1);
  });
});

describe('phần đường cắt bỏ sót', () => {
  const tay = (x: number, y: number) => y >= 300 && Math.abs(x - 160 + (y - 300) * 0.5) < 28;
  const day = (x: number, y: number) => x >= 200 && Math.abs(y - 290 - 6 * Math.sin(x / 20)) < 1.5;

  it('tay đeo găng đen thò từ mép ảnh: giữ lại, không hiểu nhầm là bóng', () => {
    const pt = phanTich(canh((x, y) => (trongHop(x, y) ? { mau: [0.5, 0.05, 0.04], cat: true } : tay(x, y) ? { mau: [0.012, 0.012, 0.015], cat: false } : null)));
    expect(pt.nhac).toContain('da-bu');
    expect(pt.bu[340 * W + 140]).toBeGreaterThan(0.9);
    expect(pt.phong[(340 * W + 140) * 4 + 3]).toBeGreaterThan(0.7);
    expect(pt.cham.duoi).toBe(true);
    expect(pt.hop.y1).toBeCloseTo(300 / H, 2); // cỡ món đồ không tính cánh tay
  });

  it('dây điện xám mảnh chạy ra mép ảnh: bù lại', () => {
    const pt = phanTich(canh((x, y, nen) => (trongHop(x, y) ? { mau: [0.5, 0.05, 0.04], cat: true } : day(x, y) ? { mau: nen.map((v) => v * 0.55) as Mau, cat: false } : null)));
    expect(pt.nhac).toContain('da-bu');
    expect(pt.cham.phai).toBe(true);
  });

  it('bóng sâu trong hốc, tối tới 12% nhưng mép mềm: vẫn là bóng', () => {
    const hoc = (x: number, y: number) => 1 - 0.88 * Math.exp(-(((x - 92) / 26) ** 2) - ((y - 285) / 18) ** 2);
    const pt = phanTich(canh((x, y, nen) => (trongHop(x, y) ? { mau: [0.5, 0.05, 0.04], cat: true } : { mau: nen.map((v) => v * hoc(x, y)) as Mau, cat: false })));
    expect(pt.nhac).toEqual([]);
    expect(pt.bu.some((v) => v > 0)).toBe(false);
    expect(pt.phong[(285 * W + 92) * 4 + 3]).toBeLessThan(0.3);
  });

  it('người dùng đã xoá tay thì không tự bù lại, và cánh tay không để lại vệt đen', () => {
    const a = canh((x, y) => (trongHop(x, y) ? { mau: [0.5, 0.05, 0.04], cat: true } : tay(x, y) ? { mau: [0.012, 0.012, 0.015], cat: false } : null));
    a.xoa = new Uint8Array(W * H).map((_, i) => (tay(i % W, Math.floor(i / W)) ? 255 : 0));
    const pt = phanTich(a);
    expect(pt.nhac).not.toContain('da-bu');
    expect(pt.bu[340 * W + 140]).toBeLessThan(0.05);
    expect(pt.phong[(340 * W + 140) * 4 + 3]).toBeGreaterThan(0.8);
  });

  it('quầng màu hắt xuống sàn sát chân món đồ thì không bị coi là vật sót', () => {
    const pt = phanTich(
      canh((x, y, nen) => {
        if (trongHop(x, y)) return { mau: [0.5, 0.05, 0.04], cat: true };
        const q = x >= 120 && x < 200 && y >= 300 ? 0.6 * (1 - muot(0, 8, y - 300)) : 0;
        return { mau: [nen[0], nen[1] * (1 - q), nen[2] * (1 - q)], cat: false };
      }),
    );
    expect(pt.nhac).not.toContain('da-bu');
  });
});

describe('thuỷ tinh', () => {
  // bầu ly trong ở trên (viền hơi tối), chân kim loại vàng ở dưới
  const pt = phanTich(
    canh((x, y, nen) => {
      if (!trongHop(x, y)) return null;
      if (y >= 240) return { mau: [0.6, 0.45, 0.25], cat: true };
      const vien = x < 124 || x >= 196 ? 0.75 : 0.98;
      return { mau: nen.map((v) => v * vien) as Mau, cat: true };
    }),
  );
  it('phân biệt bầu ly trong và chân kim loại đục', () => {
    expect(pt.duc[190 * W + 160]).toBeLessThan(0.1);
    expect(pt.duc[270 * W + 160]).toBeGreaterThan(0.9);
    expect(pt.tiTrong).toBeGreaterThan(0.4);
    expect(Math.hypot(...pt.sacKinh)).toBeLessThan(0.1); // kính không màu
  });
  it('bóng sau món đồ và bóng tiếp xúc để riêng, không trộn sẵn vào bóng', () => {
    expect(pt.tiep.reduce((m, v) => Math.max(m, v), 0)).toBeGreaterThan(0.3);
    expect(pt.bongTho[270 * W + 122]).toBeLessThan(1);
  });
  it('hộp sơn đỏ không tự bị đoán là thuỷ tinh', () => {
    expect(phanTich(hopDo).tiTrong).toBeLessThan(0.02);
  });
  it('kính MÀU: chỗ mỏng chỗ dày đều trong, nắp kim loại vẫn đục', () => {
    const pt = phanTich(
      canh((x, y, nen) => {
        if (!trongHop(x, y)) return null;
        if (y < 180) return { mau: [0.09, 0.09, 0.1], cat: true };
        const day = 0.3 + 1.2 * Math.abs(Math.sin(x / 9));
        return { mau: [nen[0] * 0.95 ** day, nen[1] * 0.45 ** day, nen[2] * 0.38 ** day], cat: true };
      }),
    );
    expect(pt.duc[250 * W + 160]).toBeLessThan(0.1);
    expect(pt.duc[250 * W + 135]).toBeLessThan(0.1);
    expect(pt.duc[162 * W + 160]).toBeGreaterThan(0.9);
    expect(pt.tiTrong).toBeLessThan(0.02);
    // màu riêng của kính: hút lam nhiều nhất, rồi tới lục, đỏ lọt qua
    expect(pt.sacKinh[0]).toBeCloseTo(0, 1);
    expect(pt.sacKinh[1]).toBeGreaterThan(0.5);
    expect(pt.sacKinh[2]).toBeGreaterThan(pt.sacKinh[1]);
  });
});
