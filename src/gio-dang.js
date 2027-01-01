/**
 * gio-dang — chọn giờ đăng cho bài theo chủ đề, né giờ hay có drop (31/12/2026).
 *
 * Thói quen drop KHÔNG viết cứng: mỗi lần hỏi đều đọc lại 100 ngày gần nhất trong QUEUE, đổi lịch drop thì giờ né tự đổi theo.
 * Ba mức: "cam" (vướng bài đang chờ thật, không cho chốt) · "tranh" (hay vướng, vẫn cho chốt) · "ok".
 */
const { DateTime } = require("luxon");
const ZONE = "Asia/Ho_Chi_Minh";
const SO_NGAY = 100, IT_NHAT = 4; // nhóm từ 4 bài trở lên mới coi là một đợt drop
const TRUOC = 90, SAU = 60; // né từ 90 phút trước bài drop đầu tới 60 phút sau bài cuối
const CACH = 180; // hai bài theo chủ đề cách nhau ít nhất 3 tiếng
const UNG_VIEN = [[12, 0], [15, 30], [17, 0]];
const THU = ["", "thứ 2", "thứ 3", "thứ 4", "thứ 5", "thứ 6", "thứ 7", "chủ nhật"];

const doc = (s) => DateTime.fromISO(s || "", { zone: ZONE });
const phut = (t) => t.hour * 60 + t.minute;
const noi = (t) => `${t.toFormat("HH:mm")} ${THU[t.weekday]}, ${t.toFormat("d/M")}`;
const daDang = (st) => st === "SUCCESS" || st === "REPOSTED";
const conCho = (st) => ["PENDING", "DRAFT", "RUNNING", "FAILED"].includes(st) || String(st).startsWith("RETRYING");

/** Các đợt drop đã qua: [{ dau, cuoi, so }] */
function cacDot(items, now, shop = "MAUME") {
  const lo = new Map();
  for (const j of items) {
    if (j.shop !== shop || !j.batch_id || !daDang(j.status)) continue;
    const t = [doc(j.published_at), doc(j.scheduled_time)].find((x) => x.isValid);
    if (!t || t > now || t < now.minus({ days: SO_NGAY })) continue;
    if (!lo.has(j.batch_id)) lo.set(j.batch_id, []);
    lo.get(j.batch_id).push(t);
  }
  return [...lo.values()].filter((l) => l.length >= IT_NHAT).map((l) => ({ dau: DateTime.min(...l), cuoi: DateTime.max(...l), so: l.length })).sort((a, b) => a.dau - b.dau);
}
const buoi = (t) => (t.hour < 11 ? "sáng" : t.hour < 14 ? "trưa" : t.hour < 18 ? "chiều" : "tối");
/** Một câu cho người dùng biết bot đang né những giờ nào. */
function noiThoiQuen(dot) {
  if (!dot.length) return "Chưa thấy đợt drop nào trong 100 ngày qua.";
  const dem = new Map();
  for (const d of dot) { const k = `${buoi(d.dau)} ${THU[d.dau.weekday]}`; dem.set(k, (dem.get(k) || 0) + 1); }
  return `${SO_NGAY} ngày qua có ${dot.length} đợt drop: ${[...dem].sort((a, b) => b[1] - a[1]).map(([k, n]) => `${k} (${n} lần)`).join(", ")}. Các giờ đề nghị đã né những khung này.`;
}

/** Xét một giờ. baiKhac: giờ (DateTime) của mọi bài khác ngoài drop đang hẹn hoặc đã đăng. */
function xet(t, { items, now, baiKhac = [], dot = cacDot(items, now), shop = "MAUME" }) {
  const cam = (lyDo) => ({ muc: "cam", lyDo }), tranh = (lyDo) => ({ muc: "tranh", lyDo });
  if (!t.isValid) return cam("Giờ không hợp lệ.");
  if (t < now) return cam("Giờ này đã qua.");
  // Bài drop đang chờ thật: gom theo đợt, né cả khoảng giữa bài đầu và bài cuối
  const lo = new Map();
  for (const j of items) {
    if (j.shop !== shop || !conCho(j.status)) continue;
    const g = doc(j.scheduled_time); if (!g.isValid || g < now.minus({ hours: 6 })) continue;
    const k = j.batch_id || `le-${j.rowNum}`; if (!lo.has(k)) lo.set(k, []); lo.get(k).push(g);
  }
  for (const l of lo.values()) {
    const dau = DateTime.min(...l), cuoi = DateTime.max(...l, now);
    if (t > dau.minus({ minutes: TRUOC }) && t < (dau <= now ? cuoi : DateTime.max(...l)).plus({ minutes: SAU })) return cam(`Vướng đợt drop ${l.length} bài, bắt đầu ${noi(dau)}.`);
  }
  // Drop vừa đăng xong: để bài drop có chỗ thở
  const vua = items.filter((j) => j.shop === shop && j.batch_id && daDang(j.status)).map((j) => doc(j.published_at)).filter((x) => x.isValid && x <= now);
  if (vua.length) { const c = DateTime.max(...vua); if (t < c.plus({ minutes: SAU })) return cam(`Drop vừa đăng xong lúc ${noi(c)}, nên đợi ít nhất một tiếng.`); }
  const gan = baiKhac.find((x) => Math.abs(x.diff(t, "minutes").minutes) < CACH);
  if (gan) return cam(`Đã có bài khác lúc ${noi(gan)}, hai bài nên cách nhau ít nhất 3 tiếng.`);

  const p = phut(t), hay = [...dot].reverse().find((d) => d.dau.weekday === t.weekday && p > phut(d.dau) - TRUOC && p < (d.cuoi.hasSame(d.dau, "day") ? phut(d.cuoi) : 1440) + SAU);
  if (hay) return tranh(`${THU[t.weekday][0].toUpperCase()}${THU[t.weekday].slice(1)} quanh giờ này hay có drop, gần nhất là ${noi(hay.dau)}.`);
  if (p >= 17 * 60 + 45 && p < 21 * 60 + 15) return tranh("Khoảng 18:00 đến 21:00 mỗi ngày đã có bài drop đăng lại lên Facebook, Threads; thứ 2, 4, 6 còn có story flash sale.");
  if (t.weekday === 5 && p >= 16 * 60) return tranh("Chiều tối thứ 6 hay có bài báo drop.");
  if (p < 8 * 60 || p >= 22 * 60) return tranh("Giờ này ít người xem.");
  return { muc: "ok", lyDo: "Không vướng drop nào." };
}
/** Những giờ nên đăng sắp tới, mỗi ngày không quá một bài cùng loại (cungLoai, thiếu thì tính mọi bài). */
function goiY(o, so = 6) {
  const ra = [], { now, baiKhac = [], cungLoai = baiKhac } = o, dot = cacDot(o.items, now);
  for (let d = 0; d < 21 && ra.length < so; d++) for (const [hour, minute] of UNG_VIEN) {
    const t = now.plus({ days: d }).set({ hour, minute, second: 0, millisecond: 0 });
    if (ra.length >= so || t < now.plus({ minutes: 20 }) || cungLoai.some((x) => x.hasSame(t, "day"))) continue;
    const r = xet(t, { ...o, dot }); if (r.muc === "ok") ra.push({ t, lyDo: r.lyDo });
  }
  return ra;
}
module.exports = { ZONE, doc, noi, cacDot, noiThoiQuen, xet, goiY };
