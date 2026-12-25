import { useEffect, useRef, useState } from 'react';
import { api, type SlideMay } from './api';
import { coXuat, TRON } from './bai';
import type { TomTat } from './engine/may';
import type { KieuVe } from './engine/ve';
import { xepVe } from './hangve';
import { veAnh } from './kho';
import { khungDau } from './khungdau';

/** Ảnh vẽ nền mới: xin thợ nền vẽ lại mỗi khi thông số đổi, giữ hình cũ trong lúc chờ. */
function KhungVe({ id, kieu, tt, rong, gap }: { id: string; kieu: KieuVe; tt: TomTat; rong: number; gap?: boolean }) {
  const ref = useRef<HTMLCanvasElement>(null);
  const khoa = JSON.stringify([kieu, rong]);
  useEffect(
    () =>
      xepVe(
        `${gap ? 'to' : rong}:${id}`,
        async () => {
          const co = coXuat(tt);
          const b = await veAnh(id, kieu, TRON, rong, Math.round((rong * co.cao) / co.rong));
          const c = ref.current;
          if (!c) return b.close();
          c.width = b.width;
          c.height = b.height;
          c.getContext('bitmaprenderer')!.transferFromImageBitmap(b);
          c.dataset.xong = '1';
        },
        gap,
      ),
    [id, khoa, tt], // tt mới = vừa sửa đường cắt
  );
  return <canvas ref={ref} />;
}

function Video({ id }: { id: string }) {
  const [url, setUrl] = useState('');
  const [hong, setHong] = useState(false);
  useEffect(() => {
    let con = true;
    khungDau(id).then((u) => con && setUrl(u), () => con && setHong(true));
    return () => void (con = false);
  }, [id]);
  return (
    <>
      <img src={url || api.nho(id)} alt="" onError={(e) => (e.currentTarget.style.visibility = 'hidden')} onLoad={(e) => (e.currentTarget.style.visibility = '')} />
      {hong && <span className="tam">Chưa lấy được khung hình đầu</span>}
    </>
  );
}

/** Một ảnh / video đúng như sẽ đăng. `kieu` = null thì giữ nguyên bản gốc. Chỉ tải khi gần tới màn hình. */
export function Hinh({ slide, kieu, tt, cho, rong, gap, maNen }: { slide: SlideMay; kieu: KieuVe | null; tt?: TomTat; cho?: boolean; rong: number; gap?: boolean; maNen?: string }) {
  const ref = useRef<HTMLSpanElement>(null);
  const [thay, setThay] = useState(!!gap);
  useEffect(() => {
    if (gap) return;
    const o = new IntersectionObserver(([e]) => e.isIntersecting && setThay(true), { rootMargin: '600px' });
    o.observe(ref.current!);
    return () => o.disconnect();
  }, [gap]);
  return (
    <span ref={ref} className={cho ? 'hinh cho' : 'hinh'}>
      {thay && (slide.video ? <Video id={slide.id} /> : <img src={maNen ? api.anhNen(maNen) : api.nho(slide.id)} alt="" draggable={false} />)}
      {thay && kieu && tt && <KhungVe key={slide.id} id={slide.id} kieu={kieu} tt={tt} rong={rong} gap={gap} />}
    </span>
  );
}
