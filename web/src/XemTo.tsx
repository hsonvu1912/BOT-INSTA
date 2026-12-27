import { useEffect, useRef, useState } from 'react';
import { api } from './api';
import { catLoi, coXuat, giuGoc, kinhCoMau, TRON, type Bai, type Mau } from './bai';
import { BangMau, Chon, tenMau } from './BangMau';
import { luiNet } from './engine/net';
import type { LoiNhac } from './engine/phantich';
import { Hinh } from './Hinh';
import { Icon } from './Icon';
import { xuatAnh, type Kho } from './kho';
import { LayMau, moTep, tepDangCo } from './LayMau';
import { SuaCat } from './SuaCat';
import { kieuCuaAnh, maCoSan, type Tinh } from './tinh';

const NHAC: Record<LoiNhac, string> = {
  'cat-hong': 'Đường cắt hỏng nên ảnh bìa này giữ nền gốc.',
  'cat-thieu': 'Đường cắt có thể mất một phần món đồ nên ảnh bìa này giữ nền gốc.',
  'da-bu': 'Đường cắt sót tay cầm hoặc dây, máy đã tự bù. Nhìn kỹ lại mép.',
  'phong-xau': 'Phông gốc tối hoặc loang nên bóng được dựng lại.',
};

export function XemTo(p: {
  b: Bai;
  id: string;
  t?: Tinh;
  kho: Kho;
  viTri: string;
  gio: string;
  canCut: boolean;
  onAnh: (id: string) => void;
  onBai: (buoc: 1 | -1) => void;
  onBia: (id: string) => void;
  onSua: (m: Partial<Bai>) => void;
  onThuLai: (id: string) => void;
  onDong: () => void;
}) {
  const { b, id, t, kho } = p;
  const ref = useRef<HTMLDialogElement>(null);
  const [goc, setGoc] = useState(false);
  const [soi, setSoi] = useState<{ x: number; y: number } | null>(null);
  const [that, setThat] = useState('');
  const [sua, setSua] = useState(false); // đang sửa đường cắt
  const [them, setThem] = useState(false);
  const [hut, setHut] = useState<{ nguon: string; cu: Mau | null } | null>(null); // đang lấy màu từ ảnh nào, màu trước đó để huỷ
  const [co, setCo] = useState(0.045);
  const [ti, setTi] = useState<Record<string, number>>({}); // tỉ lệ thật của ảnh, biết ngay khi ảnh tải xong
  const cuon = useRef<HTMLDivElement>(null);
  const cham = useRef<number | null>(null);
  useEffect(() => ref.current!.showModal(), []);
  useEffect(() => (setGoc(false), setSoi(null), setSua(false), setHut(null)), [id]);

  const i = b.media.findIndex((m) => m.id === id);
  const s = b.media[i];
  const tt = kho.tt.get(id);
  const kieu = goc ? null : kieuCuaAnh(b, t, kho, id);
  const trongDien = !!t && t.mau !== 'goc' && i === 0 && !s.video && !b.khoa; // chỉ ảnh bìa được đổi nền
  const loi = kho.loi.get(id);
  const net = b.net[id] ?? '';
  const datNet = (s: string) => p.onSua({ net: { ...b.net, [id]: s } });
  const suaDuoc = !!tt && trongDien && b.giu[id] !== true;
  const ban = sua || !!hut; // khung ảnh đang dùng vào việc khác, tắt lướt và phóng
  const tep = tepDangCo();
  const huyHut = () => (p.onSua({ nen: hut!.cu }), setHut(null));
  const di = (buoc: 1 | -1) => (b.media[i + buoc] ? p.onAnh(b.media[i + buoc].id) : p.onBai(buoc));

  // Phóng to thì xem đúng file sẽ đăng, không phải bản vẽ nhanh
  const khoaKieu = JSON.stringify(kieu);
  useEffect(() => {
    setThat('');
    if (!soi || !kieu || !tt) return;
    let url = '';
    let con = true;
    const { rong, cao } = coXuat(tt);
    void xuatAnh(id, kieu, TRON, rong, cao).then((f) => con && setThat((url = URL.createObjectURL(f))), () => {});
    return () => {
      con = false;
      if (url) URL.revokeObjectURL(url);
    };
  }, [!!soi, id, khoaKieu, tt]);
  useEffect(() => {
    const c = cuon.current;
    if (soi && c) c.scrollTo(soi.x * c.scrollWidth - c.clientWidth / 2, soi.y * c.scrollHeight - c.clientHeight / 2);
  }, [soi]);

  return (
    <dialog
      ref={ref}
      className="xem"
      aria-label={`${b.sku}, ${p.viTri}`}
      onClose={p.onDong}
      onClick={(e) => e.target === ref.current && !ban && ref.current!.close()}
      onCancel={(e) => ban && (e.preventDefault(), hut ? huyHut() : setSua(false))}
      onKeyDown={(e) => {
        if (sua && (e.ctrlKey || e.metaKey) && e.key === 'z') return e.preventDefault(), datNet(luiNet(net));
        if (ban || (e.target as HTMLElement).tagName === 'INPUT') return;
        if (e.key === 'ArrowRight') di(1);
        if (e.key === 'ArrowLeft') di(-1);
      }}
    >
      <div
        className="to"
        style={{ '--ti': tt ? tt.rongGoc / tt.caoGoc : (ti[id] ?? 0.8), '--dpr': devicePixelRatio } as React.CSSProperties}
        onTouchStart={(e) => (cham.current = soi || ban || e.touches.length > 1 ? null : e.touches[0].clientX)}
        onTouchEnd={(e) => {
          const d = cham.current === null ? 0 : e.changedTouches[0].clientX - cham.current;
          if (Math.abs(d) > 60) di(d < 0 ? 1 : -1);
        }}
      >
        {hut ? (
          <LayMau key={hut.nguon} nguon={b.media.find((m) => m.id === hut.nguon) ?? tep!} onMau={(nen) => p.onSua({ nen })} />
        ) : sua && tt && t?.kieu ? (
          <SuaCat
            hinh={<Hinh slide={s} kieu={t.kieu} tt={tt} rong={1100} gap />}
            goc={api.anhGoc(id)}
            ti={tt.rongGoc / tt.caoGoc}
            net={net}
            xong={tt.net}
            them={them}
            co={co}
            onNet={datNet}
          />
        ) : s.video ? (
          <video key={id} src={api.video(id)} controls playsInline preload="auto" />
        ) : (
          <div
            ref={cuon}
            className={soi ? 'cuon soi' : 'cuon'}
            onClick={(e) => {
              if (soi) return setSoi(null);
              const r = e.currentTarget.querySelector('.hinh')!.getBoundingClientRect();
              setSoi({ x: (e.clientX - r.left) / r.width, y: (e.clientY - r.top) / r.height });
            }}
          >
            <div
              className="gon"
              onLoadCapture={(e) => {
                const h = e.target as HTMLImageElement;
                if (h.naturalWidth) setTi((c) => ({ ...c, [id]: h.naturalWidth / h.naturalHeight }));
              }}
            >
              <Hinh key={id} slide={s} kieu={kieu} tt={tt} cho={trongDien && !tt && !loi && !t?.san} rong={1100} gap maNen={maCoSan(b, t, id)} />
              {/* ảnh gốc nguyên cỡ khi soi ảnh không đổi nền */}
              {soi && <img className="that" src={kieu ? that || undefined : api.anhGoc(id)} hidden={!!kieu && !that} alt="" />}
            </div>
          </div>
        )}
        {!ban && <button className="mui trai" onClick={() => di(-1)} aria-label="Ảnh trước">
          <Icon ten="trai" />
        </button>}
        {!ban && <button className="mui phai" onClick={() => di(1)} aria-label="Ảnh sau">
          <Icon ten="phai" />
        </button>}
        {!ban && suaDuoc && (
          <div className="duoi">
            {!giuGoc(b, id, tt) && (
              <button aria-pressed={goc} onClick={() => setGoc(!goc)}>
                {goc ? 'Đang xem ảnh gốc' : 'So với ảnh gốc'}
              </button>
            )}
            <button onClick={() => (setGoc(false), setSoi(null), setSua(true))}>
              <Icon ten="co" /> Sửa đường cắt
            </button>
          </div>
        )}
      </div>

      {hut ? (
        <div className="ben suacat hutmau">
          <h3>
            Lấy màu từ ảnh <span>{b.sku}</span>
          </h3>
          <p className="nhac">Chạm hoặc rê trên ảnh để lấy màu, ảnh bìa đổi theo ngay.</p>
          <div className="ketqua">
            <Hinh slide={b.media[0]} kieu={kieuCuaAnh(b, t, kho, b.media[0].id)} tt={kho.tt.get(b.media[0].id)} cho={!!t?.id && !kho.tt.has(t.id) && !kho.loi.has(t.id)} rong={480} gap maNen={maCoSan(b, t, b.media[0].id)} />
          </div>
          <div className="dai" role="list">
              <div role="listitem" className="tai">
                <label className="bia">
                  <Icon ten="tai" />
                  Tải ảnh lên
                  <input
                    type="file"
                    accept="image/*"
                    onChange={(e) => {
                      const f = e.target.files?.[0];
                      e.target.value = '';
                      if (f) setHut({ ...hut, nguon: moTep(f).url });
                    }}
                  />
                </label>
              </div>
              {tep && (
                <div role="listitem" className={tep.url === hut.nguon ? 'dang' : ''}>
                  <button className="bia" onClick={() => setHut({ ...hut, nguon: tep.url })} aria-label={`Lấy màu từ ảnh tải lên ${tep.ten}`} aria-current={tep.url === hut.nguon}>
                    <span className="hinh">
                      <img src={tep.url} alt="" draggable={false} />
                    </span>
                  </button>
                </div>
              )}
              {b.media.map((m) => (
                <div key={m.id} role="listitem" className={m.id === hut.nguon ? 'dang' : ''}>
                  <button className="bia" onClick={() => setHut({ ...hut, nguon: m.id })} aria-label={`Lấy màu từ ${m.name}`} aria-current={m.id === hut.nguon}>
                    <Hinh slide={m} kieu={null} rong={200} />
                    {m.video && <span className="loai">{<Icon ten="video" />}</span>}
                  </button>
                </div>
              ))}
          </div>
          <div className="hainut">
            <button className="nut phu" onClick={huyHut}>
              Huỷ
            </button>
            <button className="nut" disabled={b.nen === hut.cu} onClick={() => setHut(null)}>
              Dùng màu này
            </button>
          </div>
        </div>
      ) : sua ? (
        <div className="ben suacat">
          <h3>
            Sửa đường cắt <span>{b.sku}</span>
          </h3>
          <Chon
            nhan="Kiểu cọ"
            gia={them ? 'them' : 'xoa'}
            cac={[
              ['xoa', 'Xoá chỗ thừa'],
              ['them', 'Lấy lại chỗ mất'],
            ]}
            onDoi={(v) => setThem(v === 'them')}
          />
          <p className="nhac">
            {them ? 'Tô lên phần món đồ bị mất, đang hiện mờ trên ảnh.' : 'Tô lên bóng dính hoặc phần thừa.'} Cọ chỉ ăn màu giống chỗ đặt cọ, nên hơi lem sang món đồ cũng không sao.
          </p>
          <label className="truot">
            Cỡ cọ
            <input type="range" min={0.01} max={0.12} step={0.005} value={co} onChange={(e) => setCo(+e.target.value)} />
          </label>
          <div className="hai">
            <button className="chu" disabled={!net} onClick={() => datNet(luiNet(net))}>
              Hoàn tác
            </button>
            <button className="chu" disabled={!net} onClick={() => datNet('')}>
              Bỏ hết, cắt lại từ đầu
            </button>
          </div>
          <button className="nut" onClick={() => setSua(false)}>
            Xong
          </button>
        </div>
      ) : (
      <div className="ben">
        <div className="dau">
          <div>
            <b>{b.sku}</b>
            <span>
              {p.viTri}, {p.gio}
            </span>
          </div>
          <button className="nho" onClick={() => ref.current!.close()} aria-label="Đóng">
            <Icon ten="bo" />
          </button>
        </div>

        <div className="dai" role="list">
          {b.media.map((m, k) => (
            <div key={m.id} role="listitem" className={m.id === id ? 'dang' : ''}>
              <button className="bia" onClick={() => p.onAnh(m.id)} aria-label={`Xem ${m.name}`} aria-current={m.id === id}>
                <Hinh slide={m} kieu={kieuCuaAnh(b, t, kho, m.id)} tt={kho.tt.get(m.id)} rong={200} maNen={maCoSan(b, t, m.id)} />
                {m.video && <span className="loai">{<Icon ten="video" />}</span>}
                {k === 0 && t?.canXem && <i className="chamcanh" />}
              </button>
              {k === 0 ? (
                <span className="labia">Ảnh bìa</span>
              ) : (
                !b.khoa && (
                  <button className="datbia" onClick={() => p.onBia(m.id)} aria-label={`Đặt ${m.name} làm ảnh bìa`}>
                    <Icon ten="sao" /> Làm bìa
                  </button>
                )
              )}
            </div>
          ))}
        </div>
        {s.video && i === 0 && <p className="nhac">Khung hình đầu tiên của video là hình hiện trên trang cá nhân.</p>}

        {b.khoa ? (
          <p className="nhac">
            Bài này đang hoặc đã đăng nên không sửa được nữa.{' '}
            {b.permalink && (
              <a href={b.permalink} target="_blank" rel="noreferrer">
                Xem trên Instagram
              </a>
            )}
          </p>
        ) : (
          p.canCut && (
            <>
              {trongDien && (
                <div className="anhnay">
                  <label className="chon">
                    <input type="checkbox" checked={!giuGoc(b, id, tt)} onChange={(e) => p.onSua({ giu: { ...b.giu, [id]: !e.target.checked } })} />
                    Đổi nền ảnh bìa này
                  </label>
                  {loi && (
                    <p className="loi">
                      {loi}{' '}
                      <button className="chu" onClick={() => p.onThuLai(id)}>
                        Thử lại
                      </button>
                    </p>
                  )}
                  {!net && tt?.nhac.map((n) => (
                    <p key={n} className="nhac">
                      {catLoi(tt) && b.giu[id] === false ? NHAC[n].replace(' nên ảnh bìa này giữ nền gốc', ', kiểm tra kỹ trước khi đăng') : NHAC[n]}
                    </p>
                  ))}
                </div>
              )}
              {t?.id && (
                <label className="chon">
                  <input type="checkbox" checked={t.kinh} onChange={(e) => p.onSua({ kinh: e.target.checked })} />
                  Đồ thuỷ tinh trong, nhìn xuyên được
                </label>
              )}
              {t?.id && t.kinh && kinhCoMau(kho.tt.get(t.id)) && (
                <label className="truot">
                  Trong hơn
                  <input type="range" aria-label="Độ trong của kính" min={0} max={1} step={0.05} value={b.giuMau} onChange={(e) => p.onSua({ giuMau: +e.target.value })} />
                  Rõ màu hơn
                </label>
              )}
              {b.media[0].video ? (
                <p className="nhac">Ảnh bìa là video nên không đổi nền. Muốn có nền màu thì chọn một ảnh làm bìa.</p>
              ) : (
              <div className="riengbai">
                <h3>
                  Nền ảnh bìa <span>{b.nen === null ? `theo mẫu chung (${tenMau(t?.mau ?? 'goc')})` : tenMau(b.nen)}</span>
                </h3>
                <BangMau key={b.key} gia={b.nen === 'goc' ? null : (b.nen ?? (t?.mau === 'goc' ? null : (t?.mau ?? null)))} onChon={(nen) => p.onSua({ nen })} />
                <button className="nut phu coicon" onClick={() => (setSoi(null), setGoc(false), setHut({ nguon: (b.media.find((m, k) => k > 0 && !m.video) ?? b.media[0]).id, cu: b.nen }))}>
                  <Icon ten="hut" /> Lấy màu từ một ảnh khác
                </button>
                <div className="hai">
                  {b.nen !== null && (
                    <button className="chu" onClick={() => p.onSua({ nen: null })}>
                      Theo mẫu chung
                    </button>
                  )}
                  {t?.mau !== 'goc' && (
                    <button className="chu" onClick={() => p.onSua({ nen: 'goc' })}>
                      Giữ nền gốc
                    </button>
                  )}
                </div>
              </div>
              )}
            </>
          )
        )}
      </div>
      )}
    </dialog>
  );
}
