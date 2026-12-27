import { describe, expect, it } from 'vitest';
import { anhCanDoi, anhDoiCu, chatCua, CHUNG_DAU, DOI_MAY, doiBia, gioDang, GIU_MAU, giuGoc, kieuVe, mauCua, tuMayChu, type Bai } from './bai';
import { tinhHet } from './tinh';

const slide = (id: string, video = false) => ({ id, name: `${id}.${video ? 'mp4' : 'jpg'}`, video });
const bai = (m: Partial<Bai> = {}): Bai => ({ key: 'k', sku: 'AAA1', time: 0, status: 'DRAFT', permalink: '', media: [slide('v', true), slide('a'), slide('b')], renders: {}, lost: false, error: null, khoa: false, bo: false, nen: null, kinh: null, giu: {}, net: {}, giuMau: 0.5, daLam: '', ...m });

describe('nền từng bài', () => {
  it('so le lần lượt; bài có màu riêng không làm lệch nhịp', () => {
    const c = { ...CHUNG_DAU, kieu: 'sole' as const, soLe: ['x', 'y'] };
    expect([0, 1, 2, 3].map((i) => mauCua(c, { nen: i === 1 ? 'z' : null }, i))).toEqual(['x', 'z', 'x', 'y']);
  });
  it('chỉ ảnh bìa được đổi; bìa là video hoặc giữ nền gốc thì không có gì để đổi', () => {
    expect(anhCanDoi(bai(), 'x')).toBe(null);
    const b = bai({ media: doiBia(bai().media, 'b') });
    expect(anhCanDoi(b, 'x')).toBe('b');
    expect(anhCanDoi(b, 'goc')).toBe(null);
    expect(anhCanDoi({ ...b, giu: { b: true } }, 'x')).toBe(null);
  });
  it('bài đã bỏ không tính vào nhịp so le', () => {
    const c = { ...CHUNG_DAU, kieu: 'sole' as const, soLe: ['x', 'y'] };
    const t = tinhHet([bai({ key: '1' }), bai({ key: '2', bo: true }), bai({ key: '3' })], c, { tt: new Map(), loi: new Map() });
    expect([...t].map(([k, v]) => k + v.mau)).toEqual(['1x', '3y']);
  });
});

it('mở lại đợt đã lên lịch: ảnh cũ dùng tiếp cho tới khi đổi màu', () => {
  const ui = { nen: null, kinh: null, giu: {}, net: {}, giuMau: 0.5, may: DOI_MAY, chung: { ...CHUNG_DAU, kieu: 'cung' as const, cung: 'giay-kem' } };
  const { khoa: _k, bo: _b, nen: _n, kinh: _i, giu: _g, net: _t, daLam: _d, ...p } = bai({ media: [slide('a'), slide('b')], renders: { a: 'nen-1' } });
  const { bai: ds, chung } = tuMayChu({ shop: '', canCut: true, persistent: true, posts: [{ ...p, ui, locked: false, skipped: false }] });
  const kho = { tt: new Map(), loi: new Map() };
  expect(tinhHet(ds, chung, kho).get('k')!.san).toBe(true);
  // đổi ảnh bìa ⇒ màu theo ảnh bìa mới, phải làm lại
  expect(tinhHet([{ ...ds[0], media: doiBia(ds[0].media, 'b') }], chung, kho).get('k')).toMatchObject({ san: false, id: 'b' });
  expect(tinhHet(ds, { ...chung, cung: 'giay-gach' }, kho).get('k')!.san).toBe(false);
});

describe('sửa đường cắt và đổi máy vẽ', () => {
  const chung = { ...CHUNG_DAU, kieu: 'cung' as const };
  const mo = (ui: object) => {
    const { khoa: _k, bo: _b, nen: _n, kinh: _i, giu: _g, net: _t, daLam: _d, ...p } = bai({ media: [slide('a')], renders: { a: 'nen-1' } });
    return tuMayChu({ shop: '', canCut: true, persistent: true, posts: [{ ...p, ui: { nen: null, kinh: null, giu: {}, chung, ...ui } as never, locked: false, skipped: false }] }).bai[0];
  };
  const tt = (nhac: string[]) => ({ nhac, net: '' }) as never;

  it('ảnh làm bằng máy đời cũ thì phải làm lại, kể cả lịch lưu từ trước khi có số đời máy', () => {
    expect(anhDoiCu(mo({ may: DOI_MAY }))).toBe(false);
    expect(anhDoiCu(mo({ may: 1 }))).toBe(true);
    expect(anhDoiCu(mo({}))).toBe(true);
    expect(mo({}).net).toEqual({});
  });
  it('đời 2 sang đời 3: chỉ bài đã tick thuỷ tinh mới phải làm lại', () => {
    expect(anhDoiCu(mo({ may: 2 }))).toBe(false);
    expect(anhDoiCu(mo({ may: 2, kinh: false }))).toBe(false);
    expect(anhDoiCu(mo({ may: 2, kinh: true }))).toBe(true);
    expect(anhDoiCu(mo({ may: DOI_MAY, kinh: true }))).toBe(false);
  });
  it('quẹt thêm nét thì không dùng lại ảnh cũ nữa', () => {
    const b = mo({ may: DOI_MAY, net: { a: 'xAAAAAA' } });
    const kho = { tt: new Map(), loi: new Map() };
    expect(tinhHet([b], chung, kho).get('k')!.san).toBe(true);
    expect(tinhHet([{ ...b, net: { a: 'xAAAAAA.tAAAAAA' } }], chung, kho).get('k')!.san).toBe(false);
  });
  it('lịch lưu trước khi có thanh độ trong thì về mức mặc định; kéo thanh thì làm lại ảnh, món không phải kính thì bỏ qua', () => {
    const kho = { tt: new Map(), loi: new Map() };
    const b = mo({ may: DOI_MAY, kinh: true });
    expect(b.giuMau).toBe(GIU_MAU);
    expect(tinhHet([{ ...b, giuMau: 0.8 }], chung, kho).get('k')!.san).toBe(false);
    const chat = chatCua('giay-than', undefined, 'A', false);
    expect(kieuVe(chat, chung, 'A', true, 0.8).giuMau).toBe(0.8);
    expect(kieuVe(chat, chung, 'A', false, 0.8)).toEqual(kieuVe(chat, chung, 'A', false));
  });
  it('đường cắt hỏng thì tự giữ nền gốc, sửa tay rồi thì đổi nền', () => {
    expect(giuGoc(bai(), 'a', tt(['cat-thieu']))).toBe(true);
    expect(giuGoc(bai({ net: { a: 'tAAAAAA' } }), 'a', tt(['cat-thieu']))).toBe(false);
    expect(giuGoc(bai({ net: { a: 'tAAAAAA' }, giu: { a: true } }), 'a', tt([]))).toBe(true);
  });
});

it('giờ đăng tính giống bot', () => {
  const m = 60_000;
  expect(gioDang([-60 * m, -55 * m, -50 * m], 0)).toEqual([2 * m, 7 * m, 12 * m]);
  expect(gioDang([-5 * m, 30 * m], 0)).toEqual([2 * m, 30 * m]);
});
