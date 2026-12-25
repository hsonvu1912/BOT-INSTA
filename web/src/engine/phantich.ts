// PHÂN TÍCH một ảnh sản phẩm chụp trên phông sáng: tách riêng "phông", "bóng đổ" và "món đồ".
//
// Ý tưởng chính — GIỮ BÓNG THẬT: ảnh Màu Mè chụp trên phông trắng, có bóng đổ thật. Ánh sáng trên phông = (phông sạch)
// × (hệ số bóng). Ước lượng được phông sạch thì chia ra hệ số bóng, rồi nhân hệ số đó lên chất liệu mới. Bóng vì thế
// đúng hình món đồ, đúng hướng đèn, đúng chỗ chạm sàn — thứ mà bóng vẽ thêm không làm được.
//
// THUẦN: vào là mảng số, ra là mảng số. Chạy trong worker (app) và trong Node (test).

import { doSang, giaiHe, khoangCach, lamMo, lamMoCoTrong, lapLo, muot, TUYEN_TINH, xoaVetToi } from './luoi';

export interface AnhNho {
  w: number;
  h: number;
  /** RGBA sRGB 0–255 của ảnh gốc thu nhỏ (kênh A bỏ qua) */
  mau: Uint8ClampedArray | Uint8Array;
  /** đường cắt thu nhỏ, 0–255 */
  cat: Uint8ClampedArray | Uint8Array;
  /** chỗ người dùng đã xoá khỏi đường cắt bằng tay (0–255): đừng tự bù lại */
  xoa?: Uint8Array | null;
}

export type LoiNhac =
  /** đường cắt gần như trống / phủ gần hết khung */
  | 'cat-hong'
  /** đường cắt bỏ sót tay cầm, dây điện, quai… và engine đã tự bù lại */
  | 'da-bu'
  /** còn mảng lớn khác màu phông nằm NGOÀI đường cắt ⇒ có thể cắt thiếu một phần món đồ */
  | 'cat-thieu'
  /** phông tối, loang hoặc có hoa văn ⇒ không bóc được bóng thật, dùng bóng dựng */
  | 'phong-xau';

export interface PhanTich {
  w: number;
  h: number;
  /** w·h·4: RGB tuyến tính của phông CŨ (còn bóng, đã lấp dưới món đồ) + hệ số bóng 0–1 (1 = không bóng) */
  phong: Float32Array;
  /**
   * w·h·4: màu món đồ ở vùng lân cận (tuyến tính) + độ tin 0–1 rằng nó KHÁC HẲN màu phông.
   * Dùng để gọt phần phông trắng còn lọt trong khe lá, sợi mảnh; đồ trắng trên phông trắng có độ tin 0 nên không bị gọt.
   */
  mauGan: Float32Array;
  /**
   * w·h: 1 = chất ĐỤC (kim loại, sứ, nhựa màu), 0 = trong veo, gần như trùng phông cũ. Chỉ dùng khi món đồ là thuỷ tinh:
   * chân ly mạ bạc phải giữ nguyên, còn bầu ly thì nhìn xuyên ra nền mới.
   */
  duc: Float32Array;
  /**
   * w·h: phông cũ ngay sau món đồ tối hơn phông sạch bao nhiêu (1 = không bóng), chưa lọc gì. Trong lòng thuỷ tinh, ảnh gốc
   * ĐÃ có sẵn cái bóng nhìn xuyên qua kính; chia cho phông sạch thì bóng đó còn nguyên và không bị nhân bóng lần nữa.
   */
  bongTho: Float32Array;
  /** w·h: bóng tiếp xúc vẽ bù ngay dưới chân món đồ, 0–1 (chưa nhân vào `phong`) */
  tiep: Float32Array;
  /** w·h: vùng đường cắt bỏ sót nhưng rõ ràng không phải phông (tay đeo găng, dây điện, quai mảnh), 0–1 */
  bu: Float32Array;
  /** phần diện tích món đồ trong veo như thuỷ tinh, 0–1 */
  tiTrong: number;
  /** nét kính (viền, chỗ dày) tối hơn phông bao nhiêu, 0–1. Ly thành mỏng rất mờ nét ⇒ lúc vẽ phải nhấn thêm */
  netKinh: number;
  /**
   * màu riêng của kính, tính theo LƯỢNG HÚT từng kênh ở chỗ dày của món đồ (kênh ít hút nhất = 0): kính hồng hút lục và
   * lam. Độ truyền ở chỗ dày gấp `d` lần là exp(−d·sacKinh). Kính không màu ⇒ gần 0 cả ba.
   */
  sacKinh: [number, number, number];
  /** w·h: đường cắt làm mờ rộng — vùng quanh món đồ, dùng cho màu nền hắt lên mép */
  quanh: Float32Array;
  /** hộp ôm món đồ, theo tỉ lệ khung 0–1 */
  hop: { x0: number; y0: number; x1: number; y1: number };
  /** món đồ bị khung ảnh cắt ngang ở cạnh nào */
  cham: { trai: boolean; phai: boolean; tren: boolean; duoi: boolean };
  /** hướng đèn: +1 = đèn từ bên phải (bóng đổ sang trái), −1 = từ bên trái */
  huongDen: number;
  /** màu phông quanh món đồ (tuyến tính) — mốc cân trắng */
  mauPhong: [number, number, number];
  /** màu trung bình của món đồ (tuyến tính) — để chọn màu nền hợp */
  mauDo: [number, number, number];
  /** màu nhấn của món đồ (trung bình thiên về chỗ rực màu) và độ rực 0–1 của nó */
  mauNhan: [number, number, number];
  doRuc: number;
  /** bóng có lấy được từ ảnh thật không */
  bongThat: boolean;
  nhac: LoiNhac[];
}

/** Cạnh dài của lưới phân tích. Bóng đổ vốn mềm nên cỡ này thừa; mép món đồ lấy từ ảnh cỡ gốc lúc vẽ. */
export const CANH_LUOI = 960;

const NUT_Y = 7;
const BAC_X = 3;
const SO_HE = NUT_Y * BAC_X;

/** Cơ sở khớp phông: bậc 2 theo ngang × đường gấp mượt 7 nút theo dọc (tường – chân tường – sàn sáng khác nhau). */
function coSo(x: number, y: number, ra: Float64Array): void {
  const t = y * (NUT_Y - 1);
  const px = [1, x, x * x];
  for (let k = 0; k < NUT_Y; k++) {
    const d = Math.abs(t - k);
    // B-spline bậc 3
    const b = d < 1 ? 2 / 3 - d * d + (d * d * d) / 2 : d < 2 ? Math.pow(2 - d, 3) / 6 : 0;
    for (let j = 0; j < BAC_X; j++) ra[k * BAC_X + j] = b * px[j];
  }
}

/**
 * Khớp độ sáng PHÔNG SẠCH từ các điểm phông. Lặp có trọng số lệch: điểm TỐI hơn mặt khớp (bóng đổ, vết bẩn) bị giảm
 * trọng số mạnh, điểm sáng hơn thì không ⇒ mặt khớp bám phần phông không bị bóng che.
 */
function khopPhong(L: Float32Array, dung: Uint8Array, w: number, h: number): Float32Array | null {
  const buoc = Math.max(1, Math.round(Math.sqrt((w * h) / 9000)));
  const cs = new Float64Array(SO_HE);
  const mau: { b: Float64Array; l: number }[] = [];
  for (let y = 0; y < h; y += buoc)
    for (let x = 0; x < w; x += buoc) {
      const i = y * w + x;
      if (!dung[i]) continue;
      coSo((x / (w - 1)) * 2 - 1, y / (h - 1), cs);
      mau.push({ b: Float64Array.from(cs), l: L[i] });
    }
  if (mau.length < 200) return null;
  const trong = new Float64Array(mau.length).fill(1);
  let he = new Float64Array(SO_HE);
  for (let lan = 0; lan < 14; lan++) {
    const A = new Float64Array(SO_HE * SO_HE);
    const v = new Float64Array(SO_HE);
    for (let m = 0; m < mau.length; m++) {
      const { b, l } = mau[m];
      const t = trong[m];
      if (t < 1e-4) continue;
      for (let i = 0; i < SO_HE; i++) {
        if (!b[i]) continue;
        v[i] += t * b[i] * l;
        for (let j = 0; j <= i; j++) A[i * SO_HE + j] += t * b[i] * b[j];
      }
    }
    const nhe = 1e-4 * mau.length;
    for (let i = 0; i < SO_HE; i++) {
      // phần cong theo ngang bị ghìm mạnh hơn: bóng đổ lệch một bên không được kéo mặt khớp võng theo
      A[i * SO_HE + i] += nhe * [0.02, 4, 12][i % BAC_X];
      // hai nút dọc cạnh nhau (cùng bậc ngang) kéo nhau — vùng không có dữ liệu thì nội suy êm
      for (const j of [i - BAC_X]) {
        if (j < 0) continue;
        A[i * SO_HE + i] += nhe * 6;
        A[j * SO_HE + j] += nhe * 6;
        A[i * SO_HE + j] -= nhe * 6;
      }
    }
    for (let i = 0; i < SO_HE; i++) for (let j = 0; j < i; j++) A[j * SO_HE + i] = A[i * SO_HE + j];
    he = giaiHe(A, v, SO_HE) as Float64Array<ArrayBuffer>;
    for (let m = 0; m < mau.length; m++) {
      let p = 0;
      for (let i = 0; i < SO_HE; i++) p += he[i] * mau[m].b[i];
      const lech = (mau[m].l - p) / Math.max(p, 0.02);
      trong[m] = lech >= -0.006 ? 1 : Math.exp(-Math.pow((lech + 0.006) / 0.018, 2));
      if (lech > 0.12) trong[m] = 0.1; // đốm loé
    }
  }
  const ra = new Float32Array(w * h);
  for (let y = 0; y < h; y++)
    for (let x = 0; x < w; x++) {
      coSo((x / (w - 1)) * 2 - 1, y / (h - 1), cs);
      let p = 0;
      for (let i = 0; i < SO_HE; i++) p += he[i] * cs[i];
      ra[y * w + x] = Math.max(p, 0.004);
    }
  return ra;
}

/** Bóng DỰNG khi không lấy được bóng thật: quầng tối mềm dưới chân món đồ. */
function bongDung(a: Float32Array, w: number, h: number, day: number): Float32Array {
  const rong = lamMo(a, w, h, w * 0.035);
  const sat = lamMo(a, w, h, w * 0.008);
  const ra = new Float32Array(w * h);
  const dich = Math.round(h * 0.012);
  for (let y = 0; y < h; y++) {
    const yy = Math.max(0, y - dich);
    const gan = Math.exp(-Math.pow((y / h - day) / 0.06, 2));
    for (let x = 0; x < w; x++) {
      const i = y * w + x;
      ra[i] = 1 - 0.38 * rong[yy * w + x] * gan - 0.3 * sat[yy * w + x] * gan;
    }
  }
  return ra;
}

/** Gom các điểm thoả `la` thành từng mảng liền (cho phép đứt quãng `cach` điểm). */
function* cacMang(la: (i: number) => boolean, w: number, h: number, cach: number): Generator<number[]> {
  const tham = new Uint8Array(w * h);
  for (let i = 0; i < tham.length; i++) {
    if (tham[i] || !la(i)) continue;
    const mang = [i];
    tham[i] = 1;
    for (let q = 0; q < mang.length; q++) {
      const k = mang[q];
      const x = k % w;
      const y = (k - x) / w;
      for (let yy = Math.max(0, y - cach); yy <= Math.min(h - 1, y + cach); yy++)
        for (let xx = Math.max(0, x - cach); xx <= Math.min(w - 1, x + cach); xx++) {
          const j = yy * w + xx;
          if (!tham[j] && la(j)) {
            tham[j] = 1;
            mang.push(j);
          }
        }
    }
    yield mang;
  }
}

/** Điểm này lệch SẮC so với phông bao nhiêu, không tính sáng tối. */
const lechSac = (r: number, g: number, b: number, phong: [number, number, number]) => {
  const t = Math.max(0.02, doSang(r, g, b)) / doSang(...phong);
  return Math.max(Math.abs(r / phong[0] / t - 1), Math.abs(g / phong[1] / t - 1), Math.abs(b / phong[2] / t - 1));
};

/**
 * Phần đường cắt BỎ SÓT. Máy tách nền hay vứt tay đeo găng, dây điện, quai mảnh; để nguyên thì chúng bị hiểu nhầm là
 * bóng đổ và hiện thành mảng đen trên nền mới. Hai dấu hiệu:
 *  - mảng tối hẳn hoặc rực màu hẳn so với phông VÀ mép sắc. Bóng trong hốc (gầm chân đế khung tranh, kẽ đuôi khay cá) cũng
 *    tối tới 10–20% phông nhưng mép luôn loang mềm: đo ảnh thật thì dốc mép bóng ≤ 0,035 còn mép vật thật quá nửa ≥ 0,1;
 *  - vệt tối mảnh mọc ra từ món đồ (phép "đóng" xoá mất nó), còn bóng thì mềm và rộng. Vết xước không chạm món đồ thì bỏ.
 */
function timSot(
  k: { R: Float32Array; G: Float32Array; B: Float32Array; L: Float32Array; P: Float32Array; sach: Float32Array; d: Float32Array },
  phong: [number, number, number], w: number, h: number, lui: number, xoa: Uint8Array | null,
): { mang: number[]; manh: boolean }[] {
  const { R, G, B, L, P, sach, d } = k;
  const n = w * h;
  const Lp = doSang(...phong);
  const muc = new Uint8Array(n); // 2 = chắc chắn, 1 = đi kèm chỗ chắc chắn
  for (let i = 0; i < n; i++) {
    if (d[i] <= lui || (xoa && xoa[i] > 60)) continue;
    const toi = L[i] / P[i];
    const l = L[i] > 0.01 ? lechSac(R[i], G[i], B[i], phong) : 0;
    muc[i] = toi < 0.24 || l > 0.34 ? 2 : toi < 0.4 || l > 0.2 ? 1 : 0;
  }
  /** phần mép ngoài (phía xa món đồ) của mảng có sắc nét không */
  const mepSac = (mang: number[]) => {
    const trong = new Set(mang);
    let sac = 0;
    let tong = 0;
    for (const i of mang) {
      const x = i % w;
      if (d[i] <= w * 0.012 || x < 2 || x > w - 3 || i < w * 2 || i >= n - w * 2) continue;
      if (trong.has(i + 2) && trong.has(i - 2) && trong.has(i + 2 * w) && trong.has(i - 2 * w)) continue;
      tong++;
      if (Math.hypot(L[i + 1] - L[i - 1], L[i + w] - L[i - w]) / 2 > Lp * 0.05) sac++;
    }
    return sac > tong * 0.3;
  };
  const ra: { mang: number[]; manh: boolean }[] = [];
  for (const mang of cacMang((i) => muc[i] > 0, w, h, 1)) {
    let chac = 0;
    let xa = 0;
    for (const i of mang) {
      if (muc[i] === 2 && d[i] > lui * 2) chac++;
      if (d[i] > xa) xa = d[i];
    }
    // quầng hẹp ôm sát chân là bóng tiếp xúc hoặc màu món đồ hắt xuống sàn, không phải vật bị sót
    if (chac > w * 0.25 && chac > mang.length * 0.3 && xa > w * 0.055 && mepSac(mang)) ra.push({ mang, manh: false });
  }
  const daCo = new Uint8Array(n);
  for (const { mang } of ra) for (const i of mang) daCo[i] = 1;
  const soi = (i: number) => d[i] > lui && !daCo[i] && !(xoa && xoa[i] > 60) && sach[i] - L[i] > sach[i] * 0.09;
  for (const mang of cacMang(soi, w, h, 2)) {
    let gan = Infinity;
    let xa = 0;
    for (const i of mang) {
      if (d[i] < gan) gan = d[i];
      if (d[i] > xa) xa = d[i];
    }
    // phải dài, hoặc chạy ra tận mép ảnh như dây điện; vệt ngắn cạnh chân món đồ là bóng tiếp xúc
    const raMep = mang.some((i) => i % w < 3 || i % w > w - 4 || i < w * 3 || i >= n - w * 3);
    if (gan <= w * 0.02 && xa > w * (raMep ? 0.06 : 0.2) && mang.length > w * 0.08) ra.push({ mang, manh: true });
  }
  return ra;
}

/**
 * Chỗ nào của món đồ là chất đục? So với phông cũ ngay phía sau: thuỷ tinh trong chỉ làm phông tối/sáng đi chút ít, cùng
 * lắm ngả XANH LỤC nhẹ (sắt trong kính); kim loại, sứ màu, nhựa thì ngả ấm, rực màu hẳn hoặc tối sầm. Kim loại bóng có
 * mảng phản chiếu trắng trông như phông nên phải "đóng" lại rồi lấp lỗ: mảng trong nằm lọt giữa chất đục cũng là đục.
 */
function vungDuc(T: Float32Array[], a: Float32Array, w: number, h: number): Float32Array {
  const n = w * h;
  const e = new Float32Array(n);
  const amNhe = new Float32Array(n);
  for (let i = 0; i < n; i++) {
    if (a[i] < 0.05) continue;
    const t = Math.max(0.02, doSang(T[0][i], T[1][i], T[2][i]));
    const am = (T[0][i] - T[2][i]) / t;
    const lech = Math.max(Math.abs(T[0][i] / t - 1), Math.abs(T[1][i] / t - 1), Math.abs(T[2][i] / t - 1));
    amNhe[i] = muot(0.03, 0.08, am) * muot(0.02, 0.12, t);
    e[i] = Math.max(Math.max(muot(0.05, 0.13, am), muot(0.24, 0.4, lech)) * muot(0.02, 0.12, t), muot(0.4, 0.22, t));
  }
  const day = lamMoCoTrong(e, a, w, h, w * 0.003);
  const hat = new Float32Array(n);
  const hang: number[] = [];
  for (let i = 0; i < n; i++)
    if (a[i] > 0.05 && day[i] > 0.42) {
      hat[i] = 1;
      hang.push(i);
    }
  // loang từ chỗ chắc chắn đục sang chỗ chỉ hơi ngả ấm nhưng dính liền với nó (mặt đế kim loại hắt sáng trắng)
  const nhe = lamMoCoTrong(amNhe, a, w, h, w * 0.003);
  while (hang.length) {
    const k = hang.pop()!;
    const x = k % w;
    for (const j of [x ? k - 1 : -1, x < w - 1 ? k + 1 : -1, k - w, k + w])
      if (j >= 0 && j < n && !hat[j] && a[j] > 0.05 && nhe[j] > 0.5) {
        hat[j] = 1;
        hang.push(j);
      }
  }
  const dong = xoaVetToi(hat, w, h, Math.round(w * 0.012));
  // lấp lỗ: mảng "trong" không thông ra ngoài và không lớn
  const tham = new Uint8Array(n);
  for (let i = 0; i < n; i++) {
    if (tham[i] || dong[i] > 0.5) continue;
    const vung: number[] = [i];
    tham[i] = 1;
    hang.push(i);
    while (hang.length) {
      const k = hang.pop()!;
      const x = k % w;
      for (const j of [x ? k - 1 : -1, x < w - 1 ? k + 1 : -1, k - w, k + w]) {
        if (j < 0 || j >= n || tham[j] || dong[j] > 0.5) continue;
        tham[j] = 1;
        vung.push(j);
        hang.push(j);
      }
    }
    if (vung.length < w * w * 0.012) for (const k of vung) dong[k] = 1;
  }
  // bỏ đốm đục lẻ tẻ (vệt phản chiếu tối trong thành ly)
  const dam = lamMoCoTrong(dong, a, w, h, w * 0.014);
  for (let i = 0; i < n; i++) dong[i] *= muot(0.28, 0.42, dam[i]);
  return lamMo(dong, w, h, 1);
}

/**
 * Như `vungDuc` nhưng cho kính CÓ MÀU (gạt tàn hồng, lọ xanh lá). Màu của kính tự nó đã "ngả hẳn" so với phông nên vungDuc
 * coi cả món là đục, bấm "thuỷ tinh" mà không thấy gì đổi. Ở đây lấy sắc chủ đạo của món làm sắc kính; chỉ mảng lớn đi
 * ngược sắc đó (nắp, chân kim loại) mới là đục.
 */
function vungDucMau(T: Float32Array[], a: Float32Array, w: number, h: number): Float32Array {
  const n = w * h;
  // sắc = hai hiệu của log độ truyền; kính dày mỏng khác nhau thì dài ngắn khác nhau nhưng cùng hướng
  const u = new Float32Array(n);
  const v = new Float32Array(n);
  let su = 0;
  let sv = 0;
  for (let i = 0; i < n; i++) {
    if (a[i] < 0.5) continue;
    const [r, g, b] = [0, 1, 2].map((c) => Math.log(Math.min(1.1, Math.max(0.02, T[c][i]))));
    u[i] = r - b;
    v[i] = g - (r + b) / 2;
    su += u[i];
    sv += v[i];
  }
  const dai = Math.hypot(su, sv) || 1;
  su /= dai;
  sv /= dai;
  const la = new Float32Array(n);
  for (let i = 0; i < n; i++) {
    if (a[i] < 0.5) continue;
    const c = Math.hypot(u[i], v[i]);
    const nguoc = muot(0.25, 0.5, c) * muot(0.45, 0.1, (u[i] * su + v[i] * sv) / Math.max(c, 0.01));
    const t = doSang(T[0][i], T[1][i], T[2][i]);
    la[i] = Math.max(nguoc, muot(0.3, 0.18, t) * muot(0.35, 0.15, c)); // khác sắc hẳn, hoặc tối mà không có màu
  }
  const dam = lamMoCoTrong(la, a, w, h, w * 0.014);
  for (let i = 0; i < n; i++) dam[i] = muot(0.45, 0.6, dam[i]);
  return dam;
}

/** Xem `PhanTich.sacKinh`. Chỉ tính trên phần trong (duc thấp). */
function sacCuaKinh(T: Float32Array[], a: Float32Array, duc: Float32Array): [number, number, number] {
  const hut = (i: number) => {
    const l = T.map((k) => -Math.log(Math.min(1, Math.max(0.03, k[i]))));
    const it = Math.min(...l);
    return l.map((x) => x - it);
  };
  const huong = [0, 0, 0];
  for (let i = 0; i < a.length; i++) if (a[i] >= 0.9 && duc[i] < 0.3) hut(i).forEach((x, c) => (huong[c] += x));
  const dai = Math.hypot(...huong);
  if (!dai) return [0, 0, 0];
  const bac = new Uint32Array(400); // 0–4, mỗi nấc 0,01
  let n = 0;
  for (let i = 0; i < a.length; i++) {
    if (a[i] < 0.9 || duc[i] >= 0.3) continue;
    const d = hut(i).reduce((t, x, c) => t + (x * huong[c]) / dai, 0);
    bac[Math.min(399, Math.max(0, Math.round(d * 100)))]++;
    n++;
  }
  let k = 0;
  for (let dem = 0; k < 399 && dem < n * 0.8; k++) dem += bac[k];
  return huong.map((x) => ((x / dai) * k) / 100) as [number, number, number];
}

export function phanTich(anh: AnhNho): PhanTich {
  const { w, h } = anh;
  const n = w * h;
  const R = new Float32Array(n);
  const G = new Float32Array(n);
  const B = new Float32Array(n);
  const L = new Float32Array(n);
  const a = new Float32Array(n);
  for (let i = 0; i < n; i++) {
    R[i] = TUYEN_TINH[anh.mau[i * 4]];
    G[i] = TUYEN_TINH[anh.mau[i * 4 + 1]];
    B[i] = TUYEN_TINH[anh.mau[i * 4 + 2]];
    L[i] = doSang(R[i], G[i], B[i]);
    a[i] = anh.cat[i] / 255;
  }
  const nhac: LoiNhac[] = [];

  // ── hộp ôm + cạnh bị khung cắt ──
  let x0 = w;
  let y0 = h;
  let x1 = -1;
  let y1 = -1;
  let phu = 0;
  const co = new Uint8Array(n);
  for (let y = 0; y < h; y++)
    for (let x = 0; x < w; x++) {
      const i = y * w + x;
      phu += a[i];
      if (a[i] > 0.04) co[i] = 1;
      if (a[i] < 0.5) continue;
      if (x < x0) x0 = x;
      if (x > x1) x1 = x;
      if (y < y0) y0 = y;
      if (y > y1) y1 = y;
    }
  phu /= n;
  if (x1 < 0) {
    x0 = 0;
    y0 = 0;
    x1 = w - 1;
    y1 = h - 1;
  }
  if (phu < 0.002 || phu > 0.97) nhac.push('cat-hong');
  else if (phu < 0.03) nhac.push('cat-thieu'); // giấy trắng trên phông trắng: máy chỉ cắt được mấy dòng chữ
  const vien = Math.max(2, Math.round(w * 0.004));
  const cham = { trai: x0 < vien, phai: x1 >= w - vien, tren: y0 < vien, duoi: y1 >= h - vien };
  const chanBiCat = cham.duoi;

  // ── phông: mọi điểm cách đường cắt một quãng (mép đường cắt còn lem màu món đồ) ──
  const lui = Math.max(1.5, w * 0.0025);
  const tachPhong = () => {
    const d = khoangCach(co, w, h);
    const dung = new Uint8Array(n);
    const trongPhong = new Float32Array(n);
    let soPhong = 0;
    for (let i = 0; i < n; i++)
      if (d[i] > lui) {
        dung[i] = 1;
        trongPhong[i] = 1;
        soPhong++;
      }
    // xoá vết xước / bụi trên phông — chỉ ở xa món đồ, kẻo xoá luôn vệt bóng mảnh sát chân
    const sach = xoaVetToi(lapLo(L, trongPhong, w, h), w, h, Math.max(2, Math.round(w * 0.006)));
    const Ls = new Float32Array(n);
    for (let i = 0; i < n; i++) {
      const t = muot(w * 0.01, w * 0.035, d[i]);
      Ls[i] = L[i] * (1 - t) + sach[i] * t;
    }
    const P = soPhong > n * 0.04 ? khopPhong(Ls, dung, w, h) : null;
    // màu phông quanh món đồ, bỏ chỗ có bóng
    let tr = 0;
    let tg = 0;
    let tb = 0;
    let tt = 0;
    let toi = 0;
    const xa = Math.max(x1 - x0, y1 - y0) * 0.6;
    if (P)
      for (let i = 0; i < n; i++) {
        if (!dung[i] || d[i] > xa) continue;
        const t = muot(0.93, 0.985, Ls[i] / P[i]);
        tr += R[i] * t;
        tg += G[i] * t;
        tb += B[i] * t;
        tt += t;
        toi++;
      }
    const mauPhong: [number, number, number] = tt > 50 ? [tr / tt, tg / tt, tb / tt] : [0.7, 0.7, 0.7];
    const Lphong = doSang(...mauPhong);
    const sacPhong = (Math.max(...mauPhong) - Math.min(...mauPhong)) / Math.max(...mauPhong, 0.01);
    // phông phải sáng, gần trung tính, và phần lớn vùng quanh món đồ khớp với mặt phông thì mới tin được bóng
    const tin = !!P && Lphong > 0.22 && sacPhong < 0.4 && toi > 0 && tt / toi > 0.25;
    return { d, dung, trongPhong, sach, Ls, P, mauPhong, Lphong, tin };
  };
  let tp = tachPhong();
  const xoa = anh.xoa ?? null;
  if (xoa && tp.P) {
    // Chỗ người dùng xoá: trông như bóng thì giữ làm bóng thật; là vật lạ (bàn tay, dây) thì coi như không thấy gì ở đó,
    // để phông và bóng quanh nó tự lấp vào, kẻo hiện thành vệt đen hình bàn tay
    const la = new Float32Array(n);
    for (let i = 0; i < n; i++) {
      const k = L[i] / tp.P[i];
      if (xoa[i] > 60 && (k < 0.09 || k > 1.12 || (L[i] > 0.01 && lechSac(R[i], G[i], B[i], tp.mauPhong) > 0.3))) la[i] = 1;
    }
    const rong = lamMo(la, w, h, w * 0.009); // viền vật lạ mờ dần nên trông giống bóng: bỏ rộng ra một chút
    let co2 = false;
    for (let i = 0; i < n; i++) if (rong[i] > 0.05) co2 = !!(co[i] = 1);
    if (co2) tp = tachPhong();
  }

  // ── bù phần đường cắt bỏ sót (tay cầm, dây, quai) rồi tách phông lại ──
  const bu = new Float32Array(n);
  if (tp.P && tp.Lphong > 0.22) {
    const sot = timSot({ R, G, B, L, P: tp.P, sach: tp.sach, d: tp.d }, tp.mauPhong, w, h, lui, xoa);
    if (sot.length) {
      nhac.push('da-bu');
      let [bx0, by0, bx1, by1] = [x0, y0, x1, y1];
      for (const { mang } of sot) {
        let [mx0, my0, mx1, my1] = [w, h, -1, -1];
        for (const i of mang) {
          const x = i % w;
          const y = (i - x) / w;
          bu[i] = 1;
          if (x < mx0) mx0 = x;
          if (x > mx1) mx1 = x;
          if (y < my0) my0 = y;
          if (y > my1) my1 = y;
        }
        // chạy tới mép ảnh (tay thò vào, dây điện) ⇒ không tính vào cỡ món đồ nhưng mép đó phải trùng mép ảnh mới
        const vm = vien * 2;
        const mep = { trai: mx0 < vm, phai: mx1 >= w - vm, tren: my0 < vm, duoi: my1 >= h - vm };
        if (mep.trai || mep.phai || mep.tren || mep.duoi) {
          cham.trai ||= mep.trai;
          cham.phai ||= mep.phai;
          cham.tren ||= mep.tren;
          cham.duoi ||= mep.duoi;
        } else {
          bx0 = Math.min(bx0, mx0);
          by0 = Math.min(by0, my0);
          bx1 = Math.max(bx1, mx1);
          by1 = Math.max(by1, my1);
        }
      }
      [x0, y0, x1, y1] = [bx0, by0, bx1, by1];
      // nới ra chút cho ôm hết mép; lúc vẽ, máy vẽ gọt lại theo màu từng điểm ảnh
      const rong = lamMo(bu, w, h, Math.max(1, w * 0.002));
      for (let i = 0; i < n; i++) {
        bu[i] = muot(0.02, 0.2, rong[i]);
        if (bu[i] > 0.04) co[i] = 1;
        const khac = Math.hypot(R[i] - tp.mauPhong[0], G[i] - tp.mauPhong[1], B[i] - tp.mauPhong[2]) / Math.hypot(...tp.mauPhong);
        a[i] = Math.max(a[i], bu[i] * muot(0.1, 0.35, khac));
      }
      tp = tachPhong();
    }
  }
  const { d, dung, trongPhong, Ls, P, mauPhong, Lphong, tin } = tp;

  // ── màu phông cũ, đã lấp dưới món đồ (để khử viền sáng ở mép và để nhìn xuyên đồ thuỷ tinh) ──
  const Rp = lapLo(R, trongPhong, w, h);
  const Gp = lapLo(G, trongPhong, w, h);
  const Bp = lapLo(B, trongPhong, w, h);

  // ── hệ số bóng ──
  let bong: Float32Array;
  let bongThat = false;
  if (P && tin) {
    bongThat = true;
    const tho = new Float32Array(n);
    for (let i = 0; i < n; i++) tho[i] = Math.min(1.02, Ls[i] / P[i]);
    // càng xa món đồ bóng càng mềm ⇒ lọc càng mạnh; sát chân giữ nguyên nét
    const m1 = lamMoCoTrong(tho, trongPhong, w, h, 1.2);
    const m2 = lamMoCoTrong(tho, trongPhong, w, h, w * 0.006);
    const m3 = lamMoCoTrong(tho, trongPhong, w, h, w * 0.016);
    const co1 = w * 0.006;
    const co2 = w * 0.03;
    const co3 = w * 0.11;
    const canh = Math.max(x1 - x0, y1 - y0, w * 0.2);
    const yTren = Math.max(y0, y1 - h * 0.34); // bóng nằm trên SÀN: quá cao so với chân món thì là tường loang
    const loc = new Float32Array(n);
    for (let i = 0; i < n; i++) {
      const t1 = muot(co1, co2, d[i]);
      const t2 = muot(co2, co3, d[i]);
      let s = (m1[i] * (1 - t1) + m2[i] * t1) * (1 - t2) + m3[i] * t2;
      // sàn nhiễu: phông loang ±2% không phải bóng; càng xa món đồ càng phải đậm mới tính là bóng
      const toiDi = 1 - s;
      const xaDan = muot(w * 0.04, w * 0.28, d[i]);
      s = 1 - toiDi * muot(0.008 + 0.03 * xaDan, 0.045 + 0.13 * xaDan, toiDi);
      // bóng chỉ sống quanh món đồ, và không leo quá đỉnh hay tụt quá xa dưới chân; ngoài đó là phông loang
      const y = Math.floor(i / w);
      const xaBong =
        (1 - muot(canh * 0.45, canh * 0.95, d[i])) *
        muot(yTren - h * 0.16, yTren - h * 0.02, y) *
        (1 - muot(y1 + h * 0.05, y1 + h * 0.18, y));
      loc[i] = 1 - (1 - Math.min(1, s)) * xaBong;
    }
    bong = lapLo(loc, trongPhong, w, h);
  } else {
    bong = bongDung(a, w, h, y1 / h);
    nhac.push('phong-xau');
  }

  // ── bóng tiếp xúc: vệt tối mảnh ngay dưới chân. Phần này của ảnh gốc nằm lẫn trong mép đường cắt nên phải bù lại ──
  let tiep = new Float32Array(n);
  if (!chanBiCat) {
    const chan = new Float32Array(n);
    const day = Math.max(2, Math.round(h * 0.02));
    for (let x = x0; x <= x1; x++) {
      let yb = y1;
      while (yb >= y0 && a[yb * w + x] < 0.5) yb--;
      const nang = 1 - muot(0.03, 0.15, (y1 - yb) / h); // tán lá, vành đĩa ở trên cao thì không chạm sàn
      if (yb < y0 || nang <= 0) continue;
      for (let y = Math.max(0, yb - day); y <= yb; y++) chan[y * w + x] = a[y * w + x] * nang;
    }
    const sat = lamMo(chan, w, h, Math.max(1, w * 0.0045));
    const loang = lamMo(chan, w, h, w * 0.016); // quầng tối rộng hơn quanh chân, cho món đồ "ngồi" hẳn xuống mặt bàn
    tiep = Float32Array.from(sat, (v, i) => Math.min(1, v + 0.9 * loang[i]));
  }

  // ── soát đường cắt: ngoài đường cắt mà còn mảng khác MÀU phông rõ rệt ⇒ có thể món đồ bị bỏ sót ──
  if (P && bongThat) {
    let sot = 0;
    const [pr, pg, pb] = mauPhong;
    const doc = (i: number) => (i < w || i >= n - w ? 0 : Math.hypot(L[i + 1] - L[i - 1], L[i + w] - L[i - w]) / (2 * Lphong));
    for (let i = 0; i < n; i++) {
      if (!dung[i] || d[i] < w * 0.012) continue;
      const k = L[i] / Lphong;
      if (k <= 0) continue;
      const lechMau = (Math.abs(R[i] / k - pr) + Math.abs(G[i] / k - pg) + Math.abs(B[i] / k - pb)) / (3 * Lphong);
      if ((xoa && xoa[i] > 60) || (k < 0.3 && lechMau <= 0.16 && doc(i) < 0.05)) continue; // đã xoá tay, hoặc bóng sâu
      if (lechMau > 0.16 || Ls[i] / P[i] < 0.3) sot++;
    }
    if (sot > Math.max(n * 0.004, phu * n * 0.05) && !nhac.includes('cat-thieu')) nhac.push('cat-thieu');
  }

  // ── hướng đèn: bóng nằm bên nào của món đồ ──
  let trai = 0;
  let phai = 0;
  const giua = (x0 + x1) / 2;
  for (let y = 0; y < h; y++)
    for (let x = 0; x < w; x++) {
      const i = y * w + x;
      if (!dung[i]) continue;
      const s = 1 - bong[i];
      if (x < giua) trai += s;
      else phai += s;
    }
  const huongDen = trai + phai < n * 0.0005 ? 1 : Math.max(-1, Math.min(1, ((trai - phai) / (trai + phai)) * 1.6));

  // ── màu món đồ ──
  let dr = 0;
  let dg = 0;
  let db = 0;
  let dt = 0;
  const nhan = [0, 0, 0, 0];
  for (let i = 0; i < n; i++) {
    if (a[i] < 0.9) continue;
    const lon = Math.max(R[i], G[i], B[i], 0.02);
    const ruc = ((lon - Math.min(R[i], G[i], B[i])) / lon) * Math.min(1, lon * 6);
    const t = muot(0.25, 0.7, ruc);
    nhan[0] += R[i] * t;
    nhan[1] += G[i] * t;
    nhan[2] += B[i] * t;
    nhan[3] += t;
    dr += R[i];
    dg += G[i];
    db += B[i];
    dt++;
  }
  const mauDo: [number, number, number] = dt ? [dr / dt, dg / dt, db / dt] : [0.5, 0.5, 0.5];

  const doRuc = dt ? Math.min(1, (nhan[3] / dt) * 4) : 0;
  const mauNhan: [number, number, number] = nhan[3] > 1 ? [nhan[0] / nhan[3], nhan[1] / nhan[3], nhan[2] / nhan[3]] : mauDo;

  // ── màu món đồ quanh từng điểm: trung bình thiên về điểm khác phông ──
  const t1 = new Float32Array(n);
  const t2 = new Float32Array(n);
  for (let i = 0; i < n; i++) {
    const lech = Math.hypot(R[i] - Rp[i], G[i] - Gp[i], B[i] - Bp[i]);
    t1[i] = a[i] ** 3;
    t2[i] = t1[i] * lech * lech + 1e-9;
  }
  const sg = w * 0.009;
  const tong2 = lamMo(t2, w, h, sg);
  const mauGan = new Float32Array(n * 4);
  [R, G, B].forEach((k, c) => {
    const tich = new Float32Array(n);
    for (let i = 0; i < n; i++) tich[i] = k[i] * t2[i];
    const m = lamMo(tich, w, h, sg);
    for (let i = 0; i < n; i++) mauGan[i * 4 + c] = m[i] / Math.max(tong2[i], 1e-9);
  });
  // độ tin = tỉ lệ diện tích món đồ quanh đó thật sự khác màu phông (cốc trắng có vệt sơn màu ⇒ thấp ⇒ không gọt)
  const khac = new Float32Array(n);
  for (let i = 0; i < n; i++) {
    const nen = Math.max(0.05, Math.hypot(Rp[i], Gp[i], Bp[i]));
    khac[i] = muot(0.15, 0.3, Math.hypot(R[i] - Rp[i], G[i] - Gp[i], B[i] - Bp[i]) / nen);
  }
  const tiLe = lamMoCoTrong(khac, t1, w, h, w * 0.03);
  for (let i = 0; i < n; i++) mauGan[i * 4 + 3] = muot(0.5, 0.75, tiLe[i]);

  // ── trong suốt hay đục ──
  const T = [R, G, B].map((k, c) => {
    const p = [Rp, Gp, Bp][c];
    const ra = new Float32Array(n);
    for (let i = 0; i < n; i++) ra[i] = k[i] / Math.max(p[i], 0.02);
    return ra;
  });
  // ngoài món đồ thì lấy theo chỗ gần nhất của món đồ: bóng tiếp xúc cần biết chân đang chạm sàn là kính hay kim loại
  let ducTho = vungDuc(T, a, w, h);
  const tiTrong = dt ? ducTho.reduce((k, v, i) => k + (a[i] >= 0.9 && v <= 0.05 && T.every((c) => Math.abs(c[i] - 1) < 0.1) ? 1 : 0), 0) / dt : 0;
  // `duc` chỉ dùng khi người dùng bảo đây là thuỷ tinh; mà không thấy chỗ nào trong thì đó là kính có màu
  if (ducTho.reduce((k, v, i) => k + (a[i] >= 0.9 && v < 0.3 ? 1 : 0), 0) < dt * 0.1) ducTho = vungDucMau(T, a, w, h);
  const duc = lapLo(ducTho, Float32Array.from(a, (v) => (v > 0.5 ? 1 : 0)), w, h);
  const bongTho = new Float32Array(n);
  for (let i = 0; i < n; i++) bongTho[i] = P ? Math.min(1, doSang(Rp[i], Gp[i], Bp[i]) / P[i]) : 1;
  let soTrong = 0;
  const bac = new Uint32Array(101);
  for (let i = 0; i < n; i++) {
    if (a[i] < 0.9 || duc[i] > 0.05) continue;
    bac[Math.max(0, Math.min(100, Math.round((1 - doSang(T[0][i], T[1][i], T[2][i])) * 100)))]++;
    soTrong++;
  }
  let netKinh = 100;
  for (let dem = 0; netKinh > 0 && dem < soTrong * 0.06; netKinh--) dem += bac[netKinh];

  const phong = new Float32Array(n * 4);
  for (let i = 0; i < n; i++) {
    phong[i * 4] = Rp[i];
    phong[i * 4 + 1] = Gp[i];
    phong[i * 4 + 2] = Bp[i];
    phong[i * 4 + 3] = bong[i];
  }
  return {
    w,
    h,
    phong,
    mauGan,
    duc,
    bongTho,
    tiep,
    bu,
    tiTrong,
    netKinh: netKinh / 100,
    sacKinh: sacCuaKinh(T, a, duc),
    quanh: lamMo(a, w, h, w * 0.02),
    hop: { x0: x0 / w, y0: y0 / h, x1: (x1 + 1) / w, y1: (y1 + 1) / h },
    cham,
    huongDen,
    mauPhong,
    mauDo,
    mauNhan,
    doRuc,
    bongThat,
    nhac,
  };
}
