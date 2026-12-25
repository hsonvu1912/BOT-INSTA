import { describe, expect, it } from 'vitest';
import { apNet, docNet, luiNet, noiNet, type Net } from './net';

const W = 100;
const H = 125;
/** nửa trái bóng xám loang dần, nửa phải gỗ nâu; đường cắt phủ hết */
const anh = (cat: (x: number, y: number) => number) => {
  const du = new Uint8ClampedArray(W * H * 4);
  for (let y = 0; y < H; y++)
    for (let x = 0; x < W; x++) {
      const k = 150 - x;
      du.set(x < 50 ? [k, k, k + 3] : [85, 55, 48], (y * W + x) * 4);
      du[(y * W + x) * 4 + 3] = cat(x, y);
    }
  return du;
};
const A = (du: Uint8ClampedArray, x: number, y: number) => du[(y * W + x) * 4 + 3];
const xoa: Net = { them: false, r: 0.12, diem: [[0.44, 0.3], [0.44, 0.6]] };

describe('nét cọ sửa đường cắt', () => {
  it('ghi ra chuỗi rồi đọc lại vẫn đúng chỗ, và gọn', () => {
    const dai: Net = { them: true, r: 0.05, diem: Array.from({ length: 200 }, (_, i) => [0.1 + i * 0.004, 0.5]) };
    const s = noiNet(noiNet('', xoa, 1.25), dai, 1.25);
    const [a, b] = docNet(s);
    expect(a.them).toBe(false);
    expect(a.r).toBeCloseTo(0.12, 3);
    expect(a.diem[1][1]).toBeCloseTo(0.6, 3);
    expect(b.them).toBe(true);
    expect(b.diem.at(-1)![0]).toBeCloseTo(0.1 + 199 * 0.004, 3);
    expect(s.length).toBeLessThan(260);
    expect(docNet(luiNet(s))).toHaveLength(1);
    expect(luiNet(luiNet(s))).toBe('');
  });
  it('chuỗi hỏng thì coi như không có nét nào', () => {
    for (const s of ['', 'rác', 'x', 'xAA.', 'zAAAAAAA']) expect(docNet(s)).toEqual([]);
    expect(apNet(anh(() => 255), W, H, '')).toBe(null);
  });
  it('xoá bóng loang sát mép gỗ mà không phạm vào gỗ', () => {
    const du = anh(() => 255);
    const x = apNet(du, W, H, noiNet('', xoa, 1.25))!;
    expect(A(du, 44, 55)).toBeLessThan(5);
    expect(A(du, 49, 55)).toBeLessThan(5);
    expect(A(du, 52, 55)).toBe(255); // trong vòng cọ nhưng là gỗ
    expect(A(du, 20, 55)).toBe(255); // ngoài vòng cọ
    expect(x[55 * W + 44]).toBeGreaterThan(250);
    expect(x[55 * W + 52]).toBe(0);
  });
  it('tâm cọ lướt hẳn sang gỗ rồi quay về: gỗ vẫn nguyên', () => {
    const du = anh(() => 255);
    apNet(du, W, H, noiNet('', { them: false, r: 0.06, diem: [[0.3, 0.3], [0.7, 0.35], [0.3, 0.4]] }, 1.25));
    expect(A(du, 30, 37)).toBeLessThan(5);
    expect(A(du, 45, 40)).toBeLessThan(5);
    for (const x of [53, 60, 70]) expect(A(du, x, 44)).toBe(255);
  });
  it('lấy lại phần gỗ bị mất, rồi lại xoá được', () => {
    const du = anh(() => 0);
    const them = noiNet('', { them: true, r: 0.1, diem: [[0.6, 0.4]] }, 1.25);
    apNet(du, W, H, them);
    expect(A(du, 60, 50)).toBe(255);
    expect(A(du, 48, 50)).toBe(0);
    const du2 = anh(() => 0);
    const x = apNet(du2, W, H, noiNet(them, { them: false, r: 0.1, diem: [[0.6, 0.4]] }, 1.25))!;
    expect(A(du2, 60, 50)).toBe(0);
    expect(x[50 * W + 60]).toBe(255);
  });
});
