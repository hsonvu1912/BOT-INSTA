// Hàng đợi vẽ xem trước: mỗi ô chỉ giữ yêu cầu MỚI NHẤT, vẽ từng cái một ⇒ kéo thanh trượt với cả trăm ảnh vẫn mượt.
type Viec = { lam: () => Promise<void>; gap: boolean };

const cho = new Map<string, Viec>();
let dang = false;

async function bom() {
  if (dang) return;
  dang = true;
  while (cho.size) {
    const [khoa, v] = [...cho].find(([, k]) => k.gap) ?? cho.entries().next().value!;
    cho.delete(khoa);
    try {
      await v.lam();
    } catch (e) {
      console.warn('[vẽ]', khoa, e);
    }
  }
  dang = false;
}

export function xepVe(khoa: string, lam: () => Promise<void>, gap = false): () => void {
  const v = { lam, gap };
  cho.set(khoa, v);
  void bom();
  return () => {
    if (cho.get(khoa) === v) cho.delete(khoa);
  };
}
