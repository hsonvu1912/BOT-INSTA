import { useEffect, useRef, useState, type ReactNode } from 'react';
import type { SlideMay } from './api';
import { chatCua, kieuVe, type Chung, type Mau } from './bai';
import { CHAT, GIAY, timChat, type ChatLieu } from './engine/chatlieu';
import { may } from './engine/may';
import { xepVe } from './hangve';
import { HopLayMau, NutLayMau } from './LayMau';

export const tenMau = (m: Mau) => (m === 'goc' ? 'Nền gốc' : m === 'tu-dong' ? 'Tự phối' : m[0] === '#' ? 'Màu riêng' : (timChat(m)?.ten ?? m));

/** Ô mẫu chất liệu do chính máy vẽ dựng ra nên thấy sao ra vậy. */
function OChat({ c }: { c: ChatLieu }) {
  const ref = useRef<HTMLCanvasElement>(null);
  useEffect(
    () =>
      xepVe(`mau:${c.id}`, async () => {
        const b = await may.mau({ ...kieuVe(c, { canh: 'lien', bong: 0 }, '', false), goc: 90, coVan: 0.8 }, 96, 96);
        const k = ref.current;
        if (!k) return b.close();
        k.width = k.height = 96;
        k.getContext('bitmaprenderer')!.transferFromImageBitmap(b);
      }),
    [c],
  );
  return <canvas ref={ref} />;
}

/** Bảng màu dùng chung cho mẫu chung và cho từng bài. */
export function BangMau({ gia, onChon }: { gia: Mau | null; onChon: (m: Mau) => void }) {
  const [rieng, setRieng] = useState(gia?.[0] === '#' ? gia : '#c9a27e');
  const laRieng = gia?.[0] === '#';
  return (
    <div className="mau">
      <button className="tuphoi" aria-label="Tự phối theo từng món" title="Tự phối theo từng món" aria-pressed={gia === 'tu-dong'} onClick={() => onChon('tu-dong')}>
        Tự
      </button>
      {[...GIAY, ...CHAT].map((c) => (
        <button key={c.id} aria-label={c.ten} title={c.ten} aria-pressed={gia === c.id} style={{ background: c.mau }} onClick={() => onChon(c.id)}>
          {c.loai !== 'giay' && <OChat c={c} />}
        </button>
      ))}
      <label className="rieng" title="Màu tự chọn" data-chon={laRieng || undefined} style={laRieng ? { background: gia! } : undefined}>
        <input type="color" aria-label="Màu tự chọn" value={laRieng ? gia! : rieng} onClick={() => laRieng || onChon(rieng)} onChange={(e) => (setRieng(e.target.value), onChon(e.target.value))} />
      </label>
    </div>
  );
}

export function Chon<T extends string>({ nhan, gia, cac, onDoi }: { nhan: string; gia: T; cac: readonly (readonly [T, string])[]; onDoi: (v: T) => void }) {
  return (
    <div className="chonhang" role="group" aria-label={nhan}>
      {cac.map(([v, ten]) => (
        <button key={v} aria-pressed={v === gia} onClick={() => onDoi(v)}>
          {ten}
        </button>
      ))}
    </div>
  );
}

export const mauHien = (m: Mau) => (m === 'tu-dong' ? undefined : chatCua(m, undefined, '', false).mau);

/** Mẫu nền áp cho mọi bài chưa chỉnh riêng. */
export function NenChung({ chung, dat, soRieng, onBoRieng, anh, xemThu }: { chung: Chung; dat: (m: Partial<Chung>) => void; soRieng: number; onBoRieng: () => void; anh: SlideMay[]; xemThu: (m: Mau) => ReactNode }) {
  const [o, setO] = useState(0);
  const [hut, setHut] = useState<{ nguon: string; cu: Mau } | null>(null); // đang lấy màu từ ảnh nào, màu trước đó để huỷ
  const { soLe } = chung;
  const oDang = Math.min(o, soLe.length - 1);
  const gia = chung.kieu === 'cung' ? chung.cung : soLe[oDang];
  const datMau = (m: Mau) => dat(chung.kieu === 'cung' ? { cung: m } : { soLe: soLe.map((c, i) => (i === oDang ? m : c)) });
  return (
    <>
      <Chon
        nhan="Nền ảnh bìa các bài"
        gia={chung.kieu}
        cac={[
          ['goc', 'Nền gốc'],
          ['cung', 'Cùng màu'],
          ['sole', 'So le'],
        ]}
        onDoi={(kieu) => dat({ kieu })}
      />
      {chung.kieu === 'sole' && (
        <div className="ole">
          {soLe.map((m, i) => (
            <button key={i} className={m === 'tu-dong' ? 'tuphoi' : ''} aria-pressed={i === oDang} style={{ background: mauHien(m) }} onClick={() => setO(i)} aria-label={`Màu ${i + 1}: ${tenMau(m)}`} />
          ))}
          {soLe.length < 4 && (
            <button className="them" aria-label="Thêm màu" onClick={() => (dat({ soLe: [...soLe, 'giay-suong'] }), setO(soLe.length))}>
              +
            </button>
          )}
          <span>{tenMau(soLe[oDang])}</span>
          {soLe.length > 2 && (
            <button className="chu" onClick={() => dat({ soLe: soLe.filter((_, i) => i !== oDang) })}>
              Bớt màu này
            </button>
          )}
        </div>
      )}
      {chung.kieu !== 'goc' && (
        <>
          <BangMau key={chung.kieu + oDang} gia={gia} onChon={datMau} />
          <NutLayMau nhanAnh="Ảnh các bài" dau={anh[0]?.id} onMo={(nguon) => setHut({ nguon, cu: gia })} />
          {hut && <HopLayMau cac={anh} dau={hut.nguon} xemThu={xemThu(gia)} onMau={datMau} onHuy={() => (datMau(hut.cu), setHut(null))} onDung={() => setHut(null)} />}
        </>
      )}
      {soRieng > 0 && (
        <button className="chu" onClick={onBoRieng}>
          {soRieng} bài đang có màu riêng. Đưa hết về mẫu chung
        </button>
      )}
      {(chung.kieu !== 'goc' || soRieng > 0) && (
        <details>
          <summary>Tinh chỉnh</summary>
          <Chon
            nhan="Kiểu cảnh"
            gia={chung.canh}
            cac={[
              ['lien', 'Phông liền'],
              ['ban', 'Mặt bàn và tường'],
            ]}
            onDoi={(canh) => dat({ canh })}
          />
          <label className="truot">
            Độ đậm bóng
            <input type="range" min={0} max={2} step={0.05} value={chung.bong} onChange={(e) => dat({ bong: +e.target.value })} />
          </label>
        </details>
      )}
    </>
  );
}
