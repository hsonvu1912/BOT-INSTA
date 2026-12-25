// Danh mục NỀN: giấy phông, vải, vữa, đá, gỗ… Màu ghi bằng sRGB hex; shader tự đổi sang tuyến tính.
import { TUYEN_TINH } from './luoi';

export type Loai = 'giay' | 'lanh' | 'terrazzo' | 'anh';
export const MA_LOAI: Record<Loai, number> = { giay: 0, lanh: 1, terrazzo: 2, anh: 3 };

/** Ảnh bề mặt thật (loai = 'anh'). */
export interface Van {
  /** đường dẫn ảnh; '' = ảnh người dùng tự tải lên */
  url: string;
  /** ảnh có thớ dọc ⇒ xoay cho thớ chạy ngang */
  xoay?: boolean;
  /** độ gắt của vân, 1 = như ảnh */
  gat: number;
  /** chi tiết mịn vẽ thêm */
  min: 0 | 1 | 2;
  /** một lần lặp ảnh rộng bằng mấy lần bề rộng khung */
  rong: number;
  /** nhuộm vân theo màu đang chọn hay giữ màu gốc */
  nhuom: boolean;
}

export interface ChatLieu {
  id: string;
  ten: string;
  loai: Loai;
  mau: string;
  mau2?: string;
  mau3?: string;
  van?: Van;
  /** có nghĩa khi làm mặt bàn + tường riêng: màu tường mặc định */
  tuong?: string;
}

/** trang nằm dưới /sap-xep/ nên đường dẫn ảnh bề mặt phải theo gốc của trang */
const GOC_VAN = `${import.meta.env.BASE_URL}van/`;

export const GIAY: ChatLieu[] = [
  { id: 'giay-kem', ten: 'Kem', loai: 'giay', mau: '#ece3d4' },
  { id: 'giay-trang', ten: 'Trắng studio', loai: 'giay', mau: '#f1f0ed' },
  { id: 'giay-cat', ten: 'Be cát', loai: 'giay', mau: '#d6c4ab' },
  { id: 'giay-da', ten: 'Xám đá', loai: 'giay', mau: '#b7b4ae' },
  { id: 'giay-hong', ten: 'Hồng đất', loai: 'giay', mau: '#d8a999' },
  { id: 'giay-gach', ten: 'Đất nung', loai: 'giay', mau: '#b4634a' },
  { id: 'giay-oliu', ten: 'Xanh ô-liu', loai: 'giay', mau: '#7d8059' },
  { id: 'giay-suong', ten: 'Xanh sương', loai: 'giay', mau: '#a8bbc3' },
  { id: 'giay-mutat', ten: 'Vàng mù tạt', loai: 'giay', mau: '#d3a03f' },
  { id: 'giay-than', ten: 'Đen than', loai: 'giay', mau: '#34322f' },
];

export const CHAT: ChatLieu[] = [
  { id: 'lanh-moc', ten: 'Vải lanh mộc', loai: 'lanh', mau: '#d3c5ae', tuong: '#e6dccb' },
  { id: 'lanh-trang', ten: 'Vải lanh trắng', loai: 'lanh', mau: '#e9e5dc', tuong: '#e4dfd5' },
  { id: 'vua-be', ten: 'Vữa be', loai: 'anh', mau: '#d3c6b3', van: { url: GOC_VAN + 'vua.webp', gat: 0.55, min: 2, rong: 1.5, nhuom: true }, tuong: '#e3d9c9' },
  { id: 'vua-xam', ten: 'Vữa xám', loai: 'anh', mau: '#b5b2ab', van: { url: GOC_VAN + 'vua.webp', gat: 0.6, min: 2, rong: 1.5, nhuom: true }, tuong: '#cfccc5' },
  { id: 'go-sang', ten: 'Gỗ tần bì', loai: 'anh', mau: '#dcc4a2', van: { url: GOC_VAN + 'go-sang.webp', gat: 1.5, min: 1, rong: 1.1, nhuom: true }, tuong: '#ece4d7' },
  { id: 'go-soi', ten: 'Gỗ sồi', loai: 'anh', mau: '#c0925f', van: { url: GOC_VAN + 'go-soi.webp', gat: 1.05, min: 1, rong: 1.5, nhuom: true }, tuong: '#e7ddcd' },
  { id: 'go-ocho', ten: 'Gỗ óc chó', loai: 'anh', mau: '#74513a', van: { url: GOC_VAN + 'go-ocho.webp', xoay: true, gat: 1.5, min: 1, rong: 1.1, nhuom: true }, tuong: '#d9cdbc' },
  { id: 'terrazzo', ten: 'Terrazzo', loai: 'terrazzo', mau: '#e6e0d6', mau2: '#b98468', mau3: '#96968a', tuong: '#e3dccf' },
];

export const TAT_CA = [...GIAY, ...CHAT];
export const timChat = (id: string) => TAT_CA.find((c) => c.id === id);

export const hexRgb = (hex: string): [number, number, number] => {
  const m = /^#?([0-9a-f]{6})$/i.exec(hex.trim());
  const n = m ? parseInt(m[1], 16) : 0xcccccc;
  return [(n >> 16) & 255, (n >> 8) & 255, n & 255];
};
export const hexTuyenTinh = (hex: string) => hexRgb(hex).map((v) => TUYEN_TINH[v]) as [number, number, number];

export const veHex = (c: [number, number, number]) =>
  '#' +
  c
    .map((v) => {
      const k = Math.min(1, Math.max(0, v));
      const s = k <= 0.0031308 ? k * 12.92 : 1.055 * Math.pow(k, 1 / 2.4) - 0.055;
      return Math.round(s * 255)
        .toString(16)
        .padStart(2, '0');
    })
    .join('');
