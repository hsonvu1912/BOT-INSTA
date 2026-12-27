import { expect, it } from 'vitest';
import { mauTai } from './mautai';

const anh = (mau: (x: number, y: number) => number[]) => {
  const data = new Uint8ClampedArray(20 * 10 * 4);
  for (let y = 0; y < 10; y++) for (let x = 0; x < 20; x++) data.set([...mau(x, y), 255], (y * 20 + x) * 4);
  return { data, width: 20, height: 10 };
};

it('ra đúng màu tại chỗ chạm, không lẫn vùng bên cạnh', () => {
  const a = anh((x) => (x < 10 ? [180, 99, 74] : [20, 40, 60]));
  expect(mauTai(a, 4, 5, 2)).toBe('#b4634a');
  expect(mauTai(a, 15, 5, 2)).toBe('#14283c');
});
it('chạm sát góc hoặc rê ra ngoài ảnh vẫn ra màu', () => {
  const a = anh(() => [125, 128, 89]);
  for (const [x, y] of [[0, 0], [19, 9], [-8, 40]]) expect(mauTai(a, x, y, 3)).toBe('#7d8059');
});
