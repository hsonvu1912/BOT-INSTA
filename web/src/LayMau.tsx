// Lấy màu nền từ một ảnh của bài hoặc ảnh người dùng chọn từ máy: chạm hoặc rê trên ảnh, kính lúp hiện phía trên ngón tay.
import { useEffect, useRef, useState } from 'react';
import { api, type SlideMay } from './api';
import { khungDau } from './khungdau';
import { mauTai } from './mautai';

const LUP = 116; // đường kính kính lúp, px màn hình
const CANH = 1000; // đọc màu trên bản thu nhỏ, đủ mịn mà nhẹ máy

/** Ảnh chọn từ điện thoại / máy tính. Chỉ nằm trong trình duyệt để lấy màu, không gửi đi đâu; giữ tới khi đóng trang để dùng cho bài khác. */
export type Tep = { url: string; ten: string };
let tepCu: Tep | null = null;
export const tepDangCo = () => tepCu;
export function moTep(f: File): Tep {
  if (tepCu) URL.revokeObjectURL(tepCu.url);
  return (tepCu = { url: URL.createObjectURL(f), ten: f.name });
}

export function LayMau({ nguon, onMau }: { nguon: SlideMay | Tep; onMau: (hex: string) => void }) {
  const tep = 'url' in nguon ? nguon : null;
  const slide = 'url' in nguon ? null : nguon;
  const ve = useRef<HTMLCanvasElement>(null);
  const lup = useRef<HTMLCanvasElement>(null);
  const [anh, setAnh] = useState<ImageData | null>(null);
  const [hong, setHong] = useState(false);
  const [diem, setDiem] = useState<{ x: number; y: number; mau: string } | null>(null);
  const [ro, setRo] = useState(false); // đang chạm: hiện kính lúp

  useEffect(() => {
    let con = true;
    void (async () => {
      const h = new Image();
      h.src = tep ? tep.url : slide!.video ? await khungDau(slide!.id) : api.nho(slide!.id);
      // Drive chưa kịp làm ảnh nhỏ thì mở ảnh gốc
      await h.decode().catch((loi) => {
        if (!slide || slide.video) throw loi;
        h.src = api.anhGoc(slide.id);
        return h.decode();
      });
      const c = ve.current;
      if (!con || !c) return;
      const k = Math.min(1, CANH / Math.max(h.naturalWidth, h.naturalHeight));
      c.width = Math.round(h.naturalWidth * k);
      c.height = Math.round(h.naturalHeight * k);
      const x = c.getContext('2d', { willReadFrequently: true })!;
      x.drawImage(h, 0, 0, c.width, c.height);
      setAnh(x.getImageData(0, 0, c.width, c.height));
    })().catch(() => con && setHong(true));
    return () => void (con = false);
  }, [tep?.url, slide?.id]);

  const lay = (e: React.PointerEvent) => {
    if (!anh) return;
    const o = ve.current!.getBoundingClientRect();
    const x = Math.min(1, Math.max(0, (e.clientX - o.left) / o.width));
    const y = Math.min(1, Math.max(0, (e.clientY - o.top) / o.height));
    const mau = mauTai(anh, x * anh.width, y * anh.height, Math.round(anh.width * 0.006));
    setDiem({ x, y, mau });
    onMau(mau);
    const l = lup.current!;
    const g = l.getContext('2d')!;
    const nua = anh.width * 0.045;
    g.imageSmoothingEnabled = false;
    g.fillStyle = '#fff';
    g.fillRect(0, 0, l.width, l.height);
    g.drawImage(ve.current!, x * anh.width - nua, y * anh.height - nua, nua * 2, nua * 2, 0, 0, l.width, l.height);
  };

  return (
    <div className="cuon hut" style={anh ? ({ '--ti': anh.width / anh.height } as React.CSSProperties) : undefined}>
      <div className="gon">
        <canvas
          ref={ve}
          className="that"
          role="img"
          aria-label={`${tep ? tep.ten : slide!.name}. Chạm để lấy màu`}
          onPointerDown={(e) => {
            if (e.button) return;
            e.currentTarget.setPointerCapture(e.pointerId);
            setRo(true);
            lay(e);
          }}
          onPointerMove={(e) => e.currentTarget.hasPointerCapture(e.pointerId) && lay(e)}
          onLostPointerCapture={() => setRo(false)}
        />
        {diem && <i className="tamdiem" style={{ left: `${diem.x * 100}%`, top: `${diem.y * 100}%`, background: diem.mau }} />}
        {/* sát mép trên thì kính lúp nhảy xuống dưới ngón tay */}
        <canvas
          ref={lup}
          className="lup"
          width={LUP * 2}
          height={LUP * 2}
          hidden={!ro}
          style={{ width: LUP, height: LUP, borderColor: diem?.mau, left: `clamp(0px, ${(diem?.x ?? 0) * 100}% - ${LUP / 2}px, 100% - ${LUP}px)`, top: `calc(${(diem?.y ?? 0) * 100}% + ${(diem?.y ?? 0) < 0.25 ? 44 : -LUP - 36}px)` }}
        />
      </div>
      {!anh && <p className="dangcat">{!hong ? 'Đang mở ảnh…' : tep ? 'Trình duyệt không mở được tệp này. Hãy chọn ảnh JPG hoặc PNG.' : 'Không mở được ảnh này, chọn ảnh khác'}</p>}
    </div>
  );
}
