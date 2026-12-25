import { useSortable } from '@dnd-kit/sortable';
import { CSS } from '@dnd-kit/utilities';
import type { Bai } from './bai';
import { Hinh } from './Hinh';
import { Icon } from './Icon';
import type { Kho } from './kho';
import { kieuCuaAnh, maCoSan, type Tinh } from './tinh';

/** Một ô trong lưới: đúng ảnh bìa và đúng khung cắt 3:4 của trang cá nhân Instagram. */
export function O({ b, t, kho, so, gio, canXem, onMo, onBo, onKinh }: { b: Bai; t?: Tinh; kho: Kho; so: number; gio: string; canXem: boolean; onMo: (id: string) => void; onBo: () => void; onKinh: (k: boolean) => void }) {
  const { attributes, listeners, setNodeRef, transform, transition, isDragging } = useSortable({ id: b.key, disabled: b.khoa });
  const bia = b.media[0];
  return (
    <article ref={setNodeRef} className={`o${isDragging ? ' keo' : ''}${b.khoa ? ' khoa' : ''}`} style={{ transform: CSS.Translate.toString(transform), transition }}>
      <button className="bia" {...attributes} {...listeners} onClick={() => bia && onMo(bia.id)} aria-label={`Bài ${so}, ${b.sku}, ${gio}. Bấm để xem lớn, kéo để đổi chỗ`}>
        {bia ? (
          <Hinh slide={bia} kieu={kieuCuaAnh(b, t, kho, bia.id)} tt={kho.tt.get(bia.id)} cho={!!t?.id && !t.san && !kho.tt.has(bia.id) && !kho.loi.has(bia.id)} rong={420} maNen={maCoSan(b, t, bia.id)} />
        ) : (
          <span className="hinh rong">{b.error ? 'Không đọc được folder' : 'Folder trống'}</span>
        )}
        {bia && (bia.video || b.media.length > 1) && <span className="loai">{<Icon ten={bia.video ? 'video' : 'nhieu'} />}</span>}
      </button>
      {b.khoa ? (
        <span className="nutkhoa" title="Đang hoặc đã đăng">
          <Icon ten="khoa" />
        </span>
      ) : (
        <>
          <button className="nho bo" onClick={onBo} aria-label={`Bỏ bài ${b.sku}`} title="Bỏ bài này">
            <Icon ten="bo" />
          </button>
          {t?.id && (
            <button className="nho ly" aria-pressed={t.kinh} onClick={() => onKinh(!t.kinh)} aria-label={`${b.sku} là đồ thuỷ tinh trong`} title="Đồ thuỷ tinh trong">
              <Icon ten="ly" />
            </button>
          )}
          {canXem && (
            <button className="nho canh" onClick={() => onMo(bia.id)} aria-label={`Xem lại đường cắt của ${b.sku}`} title="Cần xem lại đường cắt">
              <Icon ten="canh" />
            </button>
          )}
        </>
      )}
      <div className="chuthich">
        <b>{so}</b> {gio}
        <span>{b.sku}</span>
      </div>
    </article>
  );
}
