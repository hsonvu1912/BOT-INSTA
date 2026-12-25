import { describe, expect, it } from 'vitest';
import { tinhKhung } from './khung';

const khong = { trai: false, phai: false, tren: false, duoi: false };
const hop = { x0: 0.4, y0: 0.3, x1: 0.6, y1: 0.7 };

describe('tinhKhung', () => {
  it('đưa món đồ về giữa theo ngang, đúng cỡ và đúng tỉ lệ khung', () => {
    const c = tinhKhung({ hop: { x0: 0.1, y0: 0.3, x1: 0.3, y1: 0.7 }, cham: khong }, 1.25, '4:5', 0.6);
    expect(c.x + c.w / 2).toBeCloseTo(0.2, 5);
    expect((0.4 / c.h)).toBeCloseTo(0.6, 2);
    expect((c.h * 1.25) / c.w).toBeCloseTo(1.25, 5);
  });
  it('giữ bố cục gốc khi không căn', () => {
    expect(tinhKhung({ hop, cham: khong }, 1.25, '4:5', null)).toEqual({ x: 0, y: 0, w: 1, h: 1 });
  });
  it('món bị mép ảnh cắt thì mép cắt không được lơ lửng trong khung mới', () => {
    const p = tinhKhung({ hop: { ...hop, x1: 1 }, cham: { ...khong, phai: true } }, 1.25, '1:1', 0.5);
    expect(p.x + p.w).toBeLessThanOrEqual(1 + 1e-9);
    const d = tinhKhung({ hop: { ...hop, y1: 1 }, cham: { ...khong, duoi: true } }, 1.25, '16:9', 0.5);
    expect(d.y + d.h).toBeLessThanOrEqual(1 + 1e-9);
  });
});
