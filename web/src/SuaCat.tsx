// Bàn sửa đường cắt: quẹt cọ ngay trên ảnh đã đổi nền, nhấc tay là máy cắt lại chỗ đó.
import { useEffect, useLayoutEffect, useRef, useState, type ReactNode } from 'react';
import { docNet, noiNet, type Net } from './engine/net';
import { Icon } from './Icon';

const DAI_NHAT = 9000; // ký tự; xem giới hạn `ui` ở src/plan.js của bot
const PHONG = [1, 1.7, 2.8, 4.5];

export function SuaCat({ hinh, goc, ti, net, xong, them, co, onNet }: {
  /** ảnh đã đổi nền */
  hinh: ReactNode;
  /** ảnh gốc, hiện mờ lên trên khi lấy lại phần bị mất */
  goc: string;
  /** rộng / cao */
  ti: number;
  net: string;
  /** các nét đã tính xong vào ảnh đang hiện */
  xong: string;
  them: boolean;
  /** bán kính cọ, theo tỉ lệ bề rộng khung nhìn */
  co: number;
  onNet: (s: string) => void;
}) {
  const cuon = useRef<HTMLDivElement>(null);
  const ve = useRef<HTMLCanvasElement>(null);
  const dang = useRef<[number, number][] | null>(null);
  const tro = useRef<[number, number] | null>(null);
  const ngon = useRef(new Map<number, { x: number; y: number }>());
  const hai = useRef(false); // đang dùng hai ngón để kéo / phóng, chờ nhấc hết tay mới vẽ tiếp
  const neo = useRef<{ x: number; y: number; cx: number; cy: number } | null>(null);
  const [phong, setPhong] = useState(1);
  const r = co / phong; // phóng to thì cọ nhỏ lại so với món đồ, cỡ trên màn hình giữ nguyên
  const day = net.length > DAI_NHAT;

  /** Phóng quanh điểm (cx, cy) trên màn hình. */
  const phongToi = (k: number, cx?: number, cy?: number) => {
    const khung = cuon.current!.getBoundingClientRect();
    const o = ve.current!.getBoundingClientRect();
    const x = cx ?? khung.left + khung.width / 2;
    const y = cy ?? khung.top + khung.height / 2;
    neo.current = { x: (x - o.left) / o.width, y: (y - o.top) / o.height, cx: x, cy: y };
    setPhong(Math.max(1, Math.min(6, k)));
  };
  useLayoutEffect(() => {
    const n = neo.current;
    neo.current = null;
    if (!n) return;
    const o = ve.current!.getBoundingClientRect();
    cuon.current!.scrollLeft += o.left + n.x * o.width - n.cx;
    cuon.current!.scrollTop += o.top + n.y * o.height - n.cy;
  }, [phong]);

  /** Vẽ vệt cọ: nét đang quẹt, nét vừa quẹt mà máy chưa cắt xong, và vòng cỡ cọ theo con trỏ. */
  const toLai = () => {
    const c = ve.current;
    if (!c) return;
    const b = c.getBoundingClientRect();
    const k = Math.min(2, devicePixelRatio);
    const w = (c.width = Math.round(Math.min(2400, b.width * k)));
    const h = (c.height = Math.round(w / ti));
    const x = c.getContext('2d')!;
    const vet = (n: Net) => {
      x.strokeStyle = n.them ? '#19a05a' : '#e0392b';
      x.globalAlpha = 0.45;
      x.lineWidth = n.r * 2 * w;
      x.lineCap = x.lineJoin = 'round';
      x.beginPath();
      n.diem.forEach(([u, v], i) => (i ? x.lineTo(u * w, v * h) : x.moveTo(u * w, v * h)));
      if (n.diem.length === 1) x.lineTo(n.diem[0][0] * w + 0.01, n.diem[0][1] * h);
      x.stroke();
    };
    if (net !== xong && net.startsWith(xong)) docNet(net).slice(docNet(xong).length).forEach(vet);
    if (dang.current) vet({ them, r, diem: dang.current });
    if (tro.current) {
      x.globalAlpha = 1;
      for (const [mau, day2] of [['#fff', 3], ['#161616', 1.2]] as const) {
        x.strokeStyle = mau;
        x.lineWidth = day2 * k;
        x.beginPath();
        x.arc(tro.current[0] * w, tro.current[1] * h, r * w, 0, 7);
        x.stroke();
      }
    }
  };
  useEffect(toLai, [net, xong, them, co, phong, ti]);
  useEffect(() => {
    const o = new ResizeObserver(() => toLai());
    o.observe(ve.current!);
    // Ctrl + lăn chuột (hoặc chụm trên bàn di) để phóng; phải tự gắn vì React nghe wheel ở chế độ không chặn được
    const c = cuon.current!;
    const lan = (e: WheelEvent) => {
      if (!e.ctrlKey && !e.metaKey) return;
      e.preventDefault();
      phongToi(phongRef.current * Math.exp(-e.deltaY * 0.004), e.clientX, e.clientY);
    };
    c.addEventListener('wheel', lan, { passive: false });
    return () => (o.disconnect(), c.removeEventListener('wheel', lan));
  }, []);
  const phongRef = useRef(phong);
  phongRef.current = phong;

  const diem = (e: { clientX: number; clientY: number }): [number, number] => {
    const b = ve.current!.getBoundingClientRect();
    return [(e.clientX - b.left) / b.width, (e.clientY - b.top) / b.height];
  };
  const nhac = (e: React.PointerEvent) => {
    ngon.current.delete(e.pointerId);
    const d = dang.current;
    dang.current = null;
    if (e.pointerType !== 'mouse') tro.current = null;
    if (d && e.type === 'pointerup') onNet(noiNet(net, { them, r, diem: d }, 1 / ti));
    if (!ngon.current.size) hai.current = false;
    toLai();
  };

  return (
    <>
      <div ref={cuon} className="cuon ban">
        <div className="gon" style={{ width: `calc(min(100cqw, 100cqh * var(--ti)) * ${phong})` }}>
          {hinh}
          {them && <img className="that mo" src={goc} alt="" />}
          <canvas
            ref={ve}
            className="that co"
            onPointerDown={(e) => {
              if (e.button) return;
              e.currentTarget.setPointerCapture(e.pointerId);
              ngon.current.set(e.pointerId, { x: e.clientX, y: e.clientY });
              if (ngon.current.size > 1) {
                hai.current = true;
                dang.current = null;
              } else if (!hai.current && !day) {
                tro.current = diem(e);
                dang.current = [tro.current];
              }
              toLai();
            }}
            onPointerMove={(e) => {
              const cu = ngon.current.get(e.pointerId);
              if (cu && hai.current) {
                const [a, b] = [...ngon.current.values()];
                const nay = { x: e.clientX, y: e.clientY };
                ngon.current.set(e.pointerId, nay);
                const [a2, b2] = [...ngon.current.values()];
                if (!b || !b2) return;
                cuon.current!.scrollLeft -= (a2.x + b2.x - a.x - b.x) / 2;
                cuon.current!.scrollTop -= (a2.y + b2.y - a.y - b.y) / 2;
                const ty = Math.hypot(a2.x - b2.x, a2.y - b2.y) / Math.max(20, Math.hypot(a.x - b.x, a.y - b.y));
                if (Math.abs(ty - 1) > 0.002) phongToi(phongRef.current * ty, (a2.x + b2.x) / 2, (a2.y + b2.y) / 2);
                return;
              }
              if (!cu && e.pointerType !== 'mouse') return;
              tro.current = diem(e);
              if (dang.current) for (const k of e.nativeEvent.getCoalescedEvents?.() ?? [e]) dang.current.push(diem(k));
              toLai();
            }}
            onPointerUp={nhac}
            onPointerCancel={nhac}
            onPointerLeave={() => dang.current || ((tro.current = null), toLai())}
          />
        </div>
      </div>
      <div className="phong">
        <button onClick={() => phongToi(PHONG.findLast((k) => k < phong - 0.05) ?? 1)} disabled={phong <= 1} aria-label="Thu nhỏ">
          <Icon ten="tru" />
        </button>
        <button onClick={() => phongToi(PHONG.find((k) => k > phong + 0.05) ?? 6)} disabled={phong >= 6} aria-label="Phóng to">
          <Icon ten="cong" />
        </button>
      </div>
      {net !== xong && <span className="dangcat" role="status">Đang cắt lại…</span>}
      {day && <span className="dangcat">Đã sửa quá nhiều nét. Bấm Hoàn tác bớt.</span>}
    </>
  );
}
