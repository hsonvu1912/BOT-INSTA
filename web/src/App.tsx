import { closestCenter, DndContext, KeyboardSensor, MouseSensor, TouchSensor, useSensor, useSensors } from '@dnd-kit/core';
import { arrayMove, rectSortingStrategy, SortableContext, sortableKeyboardCoordinates } from '@dnd-kit/sortable';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { api, DOT, type DotMay } from './api';
import { anhDoiCu, baiDang, CHUNG_DAU, doiBia, gioDang, tuMayChu, type Bai, type Chung } from './bai';
import { Chon, mauHien, NenChung } from './BangMau';
import { Hinh } from './Hinh';
import { canTach, choTach, datNet, docKho, thuLai, useKho } from './kho';
import { lenLich } from './luu';
import { O } from './O';
import { kieuCuaAnh, maCoSan, tinhHet } from './tinh';
import { XemTo } from './XemTo';

const KHOA_NHAP = `sap-xep:${DOT}`;
export const gioPhut = (t: number) => new Date(t).toLocaleTimeString('vi-VN', { hour: '2-digit', minute: '2-digit', timeZone: 'Asia/Ho_Chi_Minh' });
const ngay = (t: number) => new Date(t).toLocaleDateString('vi-VN', { weekday: 'short', day: 'numeric', month: 'numeric', timeZone: 'Asia/Ho_Chi_Minh' });

/** Dấu vết của lịch trên bot. Khác với lúc ghi nháp ⇒ nháp đã cũ, bỏ. */
const dauVet = (d: DotMay) => {
  let h = 7;
  for (const c of JSON.stringify(d.posts.map((p) => [p.key, p.time, p.status, p.media.map((m) => m.id), p.ui]))) h = (Math.imul(h, 31) + c.charCodeAt(0)) >>> 0;
  return h;
};
interface Nhap { dau: number; bai: Pick<Bai, 'key' | 'bo' | 'nen' | 'kinh' | 'giu' | 'net' | 'giuMau' | 'media'>[]; chung: Chung; xem: string[] }
function docNhap(dau: number): Nhap | null {
  try {
    const n = JSON.parse(localStorage.getItem(KHOA_NHAP) ?? 'null') as Nhap | null;
    return n?.dau === dau ? n : null;
  } catch {
    return null;
  }
}

export function App() {
  const [dot, setDot] = useState<DotMay | null>(null);
  const [bai, setBai] = useState<Bai[]>([]);
  const [chung, setChung] = useState<Chung>(CHUNG_DAU);
  const [daXem, setDaXem] = useState<ReadonlySet<string>>(new Set());
  const [goc, setGoc] = useState(''); // trạng thái đang nằm trên bot, để biết đã sửa gì chưa
  const [mo, setMo] = useState<{ key: string; id: string } | null>(null);
  const [nhuIg, setNhuIg] = useState(() => localStorage.getItem('sap-xep:nhin') === 'ig');
  const [bangMo, setBangMo] = useState(false);
  const [tien, setTien] = useState('');
  const [tin, setTin] = useState<{ chu: string; loi?: boolean; anhLoi?: boolean } | null>(null);
  const [now, setNow] = useState(Date.now());
  const kho = useKho();
  const dau = useRef(0);

  const doc = useCallback(async () => {
    const d = await api.dot();
    const { bai: b, chung: c } = tuMayChu(d);
    dau.current = dauVet(d);
    setDot(d);
    setGoc(JSON.stringify([b, c]));
    const n = docNhap(dau.current);
    if (n) {
      const cu = new Map(b.map((x) => [x.key, x]));
      setBai([...b.filter((x) => x.khoa), ...n.bai.flatMap((x) => (cu.has(x.key) && !cu.get(x.key)!.khoa ? [{ ...cu.get(x.key)!, ...x }] : []))]);
      setChung(n.chung);
      setDaXem(new Set(n.xem));
    } else {
      setBai(b);
      setChung(c);
    }
  }, []);
  useEffect(() => void doc().catch((e) => setTin({ chu: (e as Error).message, loi: true })), [doc]);
  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), 20_000);
    return () => clearInterval(t);
  }, []);
  useEffect(() => {
    if (!dot) return;
    const n: Nhap = { dau: dau.current, bai: bai.filter((b) => !b.khoa).map(({ key, bo, nen, kinh, giu, net, giuMau, media }) => ({ key, bo, nen, kinh, giu, net, giuMau, media })), chung, xem: [...daXem] };
    try {
      localStorage.setItem(KHOA_NHAP, JSON.stringify(n));
    } catch {
      /* trình duyệt chặn lưu: chỉ mất phần nháp */
    }
  }, [dot, bai, chung, daXem]);

  const dang = useMemo(() => baiDang(bai), [bai]);
  const daBo = bai.filter((b) => b.bo && !b.khoa);
  const tinh = useMemo(() => tinhHet(bai, chung, kho), [bai, chung, kho]);

  // giờ đăng: khung giờ có sẵn của đợt, bài đứng trước nhận khung sớm hơn
  const gio = useMemo(() => {
    const m = new Map(bai.filter((b) => b.khoa).map((b) => [b.key, b.time]));
    const sua = bai.filter((b) => !b.khoa);
    const khung = sua.map((b) => b.time).sort((a, b) => a - b);
    const con = sua.filter((b) => !b.bo);
    gioDang(khung.slice(0, con.length), now).forEach((t, i) => m.set(con[i].key, t));
    return { m, tre: con.length > 0 && khung[0] <= now };
  }, [bai, now]);

  // tách nền: bài đang mở trước, rồi theo thứ tự đăng
  const hangTach = useMemo(() => {
    const ds = [mo ? tinh.get(mo.key)?.id : null, ...[...tinh.values()].filter((t) => !t.san).map((t) => t.id)];
    return [...new Set(ds.filter((id) => !!id) as string[])];
  }, [tinh, mo]);
  const net = useMemo(() => Object.assign({}, ...bai.map((b) => b.net)) as Record<string, string>, [bai]);
  useEffect(() => datNet(net), [net]);
  const khoaHang = hangTach.join();
  useEffect(() => {
    if (dot?.canCut) canTach(khoaHang ? khoaHang.split(',') : []);
  }, [khoaHang, dot]);

  const tongTach = hangTach.length;
  const daTach = hangTach.filter((id) => kho.loi.has(id) || kho.tt.get(id)?.net === (net[id] ?? '')).length;
  const canXem = dang.flatMap((b) => { const t = tinh.get(b.key); return t?.id && t.canXem && !daXem.has(t.id) ? [{ key: b.key, id: t.id }] : []; });

  const sua = useCallback((key: string, moi: Partial<Bai> | ((b: Bai) => Partial<Bai>)) => setBai((ds) => ds.map((b) => (b.key === key ? { ...b, ...(typeof moi === 'function' ? moi(b) : moi) } : b))), []);
  const xemAnh = useCallback((m: { key: string; id: string } | null) => {
    setMo(m);
    if (m) setDaXem((s) => (s.has(m.id) ? s : new Set(s).add(m.id)));
  }, []);

  const sensors = useSensors(
    useSensor(MouseSensor, { activationConstraint: { distance: 6 } }),
    useSensor(TouchSensor, { activationConstraint: { delay: 220, tolerance: 8 } }),
    useSensor(KeyboardSensor, { coordinateGetter: sortableKeyboardCoordinates }),
  );
  const hien = nhuIg ? [...dang].reverse() : dang;

  const conLai = dang.filter((b) => !b.khoa);
  const daSua = goc !== JSON.stringify([bai, chung]);
  const mat = conLai.filter((b) => b.lost).length;
  const chuaLen = conLai.some((b) => b.status !== 'PENDING' || b.lost);
  const doiCu = conLai.filter(anhDoiCu).length;

  const bam = async () => {
    if (tien) return;
    setTin(null);
    try {
      if (tongTach > daTach) {
        setTien('Đang tách nền nốt…');
        await choTach();
      }
      const k = docKho();
      const t = tinhHet(bai, chung, k);
      const hong = [...t.values()].flatMap((x) => (!x.san && x.id && k.loi.has(x.id) ? [x.id] : []));
      if (hong.length) {
        setTin({ chu: `${hong.length} ảnh bìa chưa tách được nền: ${k.loi.get(hong[0])}`, loi: true, anhLoi: true });
        return;
      }
      const kq = await lenLich(bai, chung, t, (xong, tong) => setTien(tong > xong ? `Đang làm ảnh ${xong + 1}/${tong}` : 'Đang ghi lịch…'));
      localStorage.removeItem(KHOA_NHAP);
      await doc();
      const dauTien = conLai.length ? gio.m.get(conLai[0].key)! : 0;
      setTin({ chu: `Đã lên lịch ${kq.kept} bài${dauTien ? `, bài đầu lúc ${gioPhut(dauTien)}` : ''}.${kq.notified ? '' : ' Bot chưa nhắn được vào Discord nhưng lịch đã ghi xong.'}` });
    } catch (e) {
      setTin({ chu: (e as Error).message, loi: true });
    } finally {
      setTien('');
    }
  };

  if (!dot) return <main className="cho-tai">{tin ? <p className="loi">{tin.chu}</p> : <p>Đang đọc ảnh trên Drive…</p>}</main>;

  const baiMo = mo ? dang.find((b) => b.key === mo.key) : undefined;
  const nut = (
    <button className="nut chinh" disabled={!!tien || !bai.some((b) => !b.khoa) || (!daSua && !chuaLen && !doiCu)} onClick={() => void bam()}>
      {tien || (!daSua && !chuaLen && !doiCu ? 'Đã lên lịch' : chuaLen ? `Lên lịch ${conLai.length} bài` : 'Cập nhật lịch')}
    </button>
  );
  const soRieng = conLai.filter((b) => b.nen !== null).length;
  // xem thử màu chung trên bài đầu tiên đang dùng màu đó
  const xemThu = (mau: string) => {
    const b = conLai.find((x) => x.nen === null && tinh.get(x.key)?.id && tinh.get(x.key)!.mau === mau);
    if (!b) return <span className="hinh" style={{ background: mauHien(mau) }} />;
    const t = tinh.get(b.key)!;
    return <Hinh slide={b.media[0]} kieu={kieuCuaAnh(b, t, kho, t.id!)} tt={kho.tt.get(t.id!)} cho={!kho.tt.has(t.id!) && !kho.loi.has(t.id!)} rong={480} gap maNen={maCoSan(b, t, t.id!)} />;
  };

  return (
    <div className="app">
      <header>
        <h1>{dot.shop}</h1>
        <p>
          {conLai.length} bài{conLai.length > 0 && `, ${ngay(gio.m.get(conLai[0].key)!)} ${gioPhut(gio.m.get(conLai[0].key)!)} đến ${gioPhut(gio.m.get(conLai.at(-1)!.key)!)}`}
        </p>
        <Chon
          nhan="Cách nhìn"
          gia={nhuIg ? 'ig' : 'dang'}
          cac={[
            ['dang', 'Thứ tự đăng'],
            ['ig', 'Như trang cá nhân'],
          ]}
          onDoi={(v) => (setNhuIg(v === 'ig'), localStorage.setItem('sap-xep:nhin', v))}
        />
      </header>
      <main>
        {gio.tre && chuaLen && <p className="nhac">Giờ hẹn đã qua. Bài đầu sẽ đăng khoảng 2 phút sau khi bấm Lên lịch, các bài sau lùi theo.</p>}
        {doiCu > 0 && !chuaLen && <p className="nhac">Máy đổi nền vừa được nâng cấp. Xem lại rồi bấm Cập nhật lịch để {doiCu} bài đã lên lịch dùng ảnh mới.</p>}
        {mat > 0 && <p className="nhac">Ảnh đổi nền của {mat} bài không còn nữa. Bấm Lên lịch lần nữa để làm lại, không thì các bài đó sẽ không đăng.</p>}
        <DndContext
          sensors={sensors}
          collisionDetection={closestCenter}
          onDragEnd={({ active, over }) => {
            if (!over || active.id === over.id) return;
            setBai((ds) => {
              const o = baiDang(ds);
              const tu = o.findIndex((b) => b.key === active.id);
              const den = o.findIndex((b) => b.key === over.id);
              if (o[den]?.khoa) return ds;
              return [...arrayMove(o, tu, den), ...ds.filter((b) => b.bo)];
            });
          }}
        >
          <SortableContext items={hien.map((b) => b.key)} strategy={rectSortingStrategy}>
            <div className="luoi">
              {hien.map((b) => (
                <O
                  key={b.key}
                  b={b}
                  t={tinh.get(b.key)}
                  kho={kho}
                  so={dang.indexOf(b) + 1}
                  gio={gioPhut(gio.m.get(b.key)!)}
                  canXem={canXem.some((x) => x.key === b.key)}
                  onMo={(id) => xemAnh({ key: b.key, id })}
                  onBo={() => sua(b.key, { bo: true })}
                  onKinh={(kinh) => sua(b.key, { kinh })}
                />
              ))}
            </div>
          </SortableContext>
        </DndContext>
        {!dang.length && <p className="nhac">Mọi bài đều đã bỏ.</p>}
        {daBo.length > 0 && (
          <section className="dabo">
            <h2>Đã bỏ {daBo.length} bài</h2>
            <div>
              {daBo.map((b) => (
                <button key={b.key} onClick={() => sua(b.key, { bo: false })}>
                  {b.media[0] && <Hinh slide={b.media[0]} kieu={null} rong={200} />}
                  <span>{b.sku}</span>
                  <b>Lấy lại</b>
                </button>
              ))}
            </div>
          </section>
        )}
      </main>

      <aside className={bangMo ? 'mo' : ''}>
        <button className="tay" aria-expanded={bangMo} onClick={() => setBangMo(!bangMo)}>
          <span className="cham">
            {(chung.kieu === 'sole' ? chung.soLe : chung.kieu === 'cung' ? [chung.cung] : []).map((m, i) => (
              <i key={i} className={m === 'tu-dong' ? 'tuphoi' : ''} style={{ background: mauHien(m) }} />
            ))}
          </span>
          Màu nền
        </button>
        <div className="bang">
          <h2>Màu nền</h2>
          {dot.canCut ? (
            <>
              <NenChung chung={chung} dat={(m) => setChung((c) => ({ ...c, ...m }))} soRieng={soRieng} onBoRieng={() => setBai((ds) => ds.map((b) => (b.khoa ? b : { ...b, nen: null })))} anh={dang.flatMap((b) => b.media.find((m) => !m.video) ?? [])} xemThu={xemThu} />
              {!dot.persistent && tongTach > 0 && <p className="nhac">Bot chưa nối với folder Drive (biến DRIVE_SAVE_URL). Nếu bot khởi động lại trước giờ đăng thì ảnh đổi nền bị mất, bài sẽ dừng lại và báo trong Discord.</p>}
            </>
          ) : (
            <p className="nhac">Chưa đổi nền được: bot thiếu mật khẩu tool poster (biến POSTER_APP_PASSWORD). Xếp bài và chọn ảnh bìa vẫn dùng bình thường.</p>
          )}
        </div>
        <div className="chan">
          {tongTach > daTach && (
            <div className="tien" role="status">
              <progress max={tongTach} value={daTach} /> Tách nền {daTach}/{tongTach}
            </div>
          )}
          {canXem.length > 0 && (
            <button className="nut canxem" onClick={() => xemAnh(canXem[0])}>
              {canXem.length} ảnh bìa cần xem lại đường cắt
            </button>
          )}
          {tin && (
            <div role="status" className={tin.loi ? 'loi' : 'xong'}>
              {tin.chu}
              {tin.anhLoi && (
                <span>
                  <button className="chu" onClick={() => (setTin(null), thuLai([...kho.loi.keys()]), canTach(hangTach))}>
                    Thử lại
                  </button>
                  <button className="chu" onClick={() => (setTin(null), setBai((ds) => ds.map((b) => ({ ...b, giu: { ...b.giu, ...Object.fromEntries(b.media.filter((m) => kho.loi.has(m.id)).map((m) => [m.id, true])) } }))))}>
                    Giữ nền gốc các ảnh này
                  </button>
                </span>
              )}
            </div>
          )}
          {nut}
        </div>
      </aside>

      {mo && baiMo && (
        <XemTo
          b={baiMo}
          id={baiMo.media.some((m) => m.id === mo.id) ? mo.id : baiMo.media[0].id}
          t={tinh.get(baiMo.key)}
          kho={kho}
          viTri={`Bài ${dang.indexOf(baiMo) + 1}/${dang.length}`}
          gio={gioPhut(gio.m.get(baiMo.key)!)}
          canCut={dot.canCut}
          onAnh={(id) => xemAnh({ key: baiMo.key, id })}
          onBai={(buoc) => {
            const ds = dang.filter((b) => b.media.length);
            const n = ds[(ds.indexOf(baiMo) + buoc + ds.length) % ds.length];
            xemAnh({ key: n.key, id: (buoc > 0 ? n.media[0] : n.media.at(-1)!).id });
          }}
          onBia={(id) => sua(baiMo.key, (b) => ({ media: doiBia(b.media, id) }))}
          onSua={(m) => sua(baiMo.key, m)}
          onThuLai={(id) => (thuLai([id]), canTach([id, ...hangTach]))}
          onDong={() => setMo(null)}
        />
      )}
    </div>
  );
}
