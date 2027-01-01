/**
 * tach-threads — Threads chỉ cho 500 ký tự nên bài dài thì tách: phần đầu là bài chính, phần sau xuống bình luận.
 * Tách ở chỗ xuống đoạn, không có thì ở cuối câu. Không thêm, không bớt chữ nào.
 * Trang sửa bài (repo sua-chu) giữ một bản y hệt để cho xem trước, sửa ở đây thì chép sang đó.
 */
(function () {
  const EMOJI = /\p{Extended_Pictographic}|[\u200d\ufe0f]/u;
  /** Cách Threads đếm: mỗi chữ một ký tự, emoji tính theo số byte. */
  const dem = (s) => [...s].reduce((n, c) => n + (EMOJI.test(c) ? new TextEncoder().encode(c).length : c.length), 0);
  function choCat(s, tran) {
    let n = 0, het = 0; for (const c of s) { n += dem(c); if (n > tran) break; het += c.length; }
    const cuoi = (re) => { let v = 0; for (const m of s.slice(0, het + 1).matchAll(re)) if (m.index + m[0].trimEnd().length <= het) v = m.index + m[0].length; return v; };
    const doan = cuoi(/\n\s*\n/g); if (doan >= het * 0.4) return doan; // đoạn quá ngắn thì cắt ở câu, khỏi để bài chính trơ một dòng
    return cuoi(/[.!?…]["”’)]*\s+/g) || doan || cuoi(/\s+/g) || het;
  }
  function tachThreads(chu, tran = 500) {
    let s = String(chu || "").normalize("NFC").replace(/\r/g, "").trim(); const ra = [];
    while (dem(s) > tran) { const c = choCat(s, tran); ra.push(s.slice(0, c).trim()); s = s.slice(c).trim(); }
    return s || !ra.length ? [...ra, s] : ra;
  }
  if (typeof module !== "undefined") module.exports = { tachThreads, dem }; else Object.assign(globalThis, { tachThreads });
})();
