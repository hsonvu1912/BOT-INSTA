/**
 * tach-threads — một nội dung dùng chung cho cả ba kênh, Threads chỉ cho 500 ký tự nên tách: phần đầu là bài chính, phần sau xuống bình luận.
 * Tách ở chỗ xuống đoạn, không có thì ở cuối câu. Phần tiếng Anh cuối bài luôn sang bình luận mới. Không thêm, không bớt chữ nào.
 * Trang sửa bài (repo sua-chu) giữ một bản y hệt để cho xem trước, sửa ở đây thì chép sang đó.
 */
(function () {
  const VIET = /[ăâđêôơưàáảãạằắẳẵặầấẩẫậèéẻẽẹềếểễệìíỉĩịòóỏõọồốổỗộờớởỡợùúủũụừứửữựỳýỷỹỵ]/gi, EMOJI = /\p{Extended_Pictographic}|[\u200d\ufe0f]/u;
  /** Cách Threads đếm: mỗi chữ một ký tự, emoji tính theo số byte. */
  const dem = (s) => [...s].reduce((n, c) => n + (EMOJI.test(c) ? new TextEncoder().encode(c).length : c.length), 0);
  const laViet = (d) => (d.match(VIET) || []).length > d.length * 0.06; // tên riêng có dấu như Néret chưa đủ để coi là tiếng Việt
  function choCat(s, tran) {
    let n = 0, het = 0; for (const c of s) { n += dem(c); if (n > tran) break; het += c.length; }
    const cuoi = (re) => { let v = 0; for (const m of s.slice(0, het + 1).matchAll(re)) if (m.index + m[0].trimEnd().length <= het) v = m.index + m[0].length; return v; };
    const doan = cuoi(/\n\s*\n/g); if (doan >= het * 0.4) return doan; // đoạn quá ngắn thì cắt ở câu, khỏi để bài chính trơ một dòng
    return cuoi(/[.!?…]["”’)]*\s+/g) || doan || cuoi(/\s+/g) || het;
  }
  function tachThreads(chu, tran = 500) {
    const s = String(chu || "").normalize("NFC").replace(/\r/g, "").trim(); if (dem(s) <= tran) return [s];
    const doan = s.split(/\n\s*\n/), viet = doan.reduce((a, d, i) => (laViet(d) ? i : a), -1), ra = [];
    const khoi = viet < 0 || viet === doan.length - 1 ? [s] : [doan.slice(0, viet + 1).join("\n\n"), doan.slice(viet + 1).join("\n\n")];
    for (let k of khoi) { k = k.trim(); while (dem(k) > tran) { const c = choCat(k, tran); ra.push(k.slice(0, c).trim()); k = k.slice(c).trim(); } if (k) ra.push(k); }
    return ra;
  }
  if (typeof module !== "undefined") module.exports = { tachThreads, dem }; else Object.assign(globalThis, { tachThreads });
})();
