/**
 * kenh-dang — đăng một bài nhiều ảnh lên Instagram, Threads, Facebook của Màu Mè.
 *
 * Mỗi hàm trả { id, link }. Lỗi ném ra có cờ notPosted: true = chắc chắn chưa lên, thử lại được;
 * không có cờ = không biết đã lên chưa, nơi gọi phải dùng tim() để soi lại chứ không được đăng lại mù.
 */
const axios = require("axios");
const { igCreateMediaContainerWithRetry, igCreateCarouselContainer, igPublishWithRetry, waitUntilFinished, waitAllUntilFinished } = require("./ig");
const { surelyNotPosted } = require("./flash-sale");

const FB = `https://graph.facebook.com/${process.env.GRAPH_API_VERSION || "v25.0"}`, TH = "https://graph.threads.net/v1.0";
const TIMEOUT = 120 * 1000;
const nghi = (ms) => new Promise((r) => setTimeout(r, ms));
const post = async (url, p) => (await axios.post(url, new URLSearchParams(p), { timeout: TIMEOUT })).data;
const get = async (url, params) => (await axios.get(url, { params, timeout: 60 * 1000 })).data;
/** Các bước trước khi bấm đăng: hỏng ở đây là chắc chắn chưa có bài nào lên. */
const truocKhiDang = async (f) => { try { return await f(); } catch (e) { throw Object.assign(e, { notPosted: true }); } };
const luotDang = async (f) => { try { return await f(); } catch (e) { throw Object.assign(e, { notPosted: surelyNotPosted(e) }); } };

function createKenh({ shop, threadsToken, cho = nghi }) {
  let trang = "";
  const tk = { access_token: shop.pageToken };
  const maTrang = async () => (trang ||= (await get(`${FB}/me`, { fields: "id", ...tk })).id);

  const ig = {
    async dang({ caption, anh }) {
      const who = { igUserId: shop.igUserId, pageToken: shop.pageToken };
      const cha = await truocKhiDang(async () => {
        if (anh.length === 1) { const c = await igCreateMediaContainerWithRetry({ ...who, imageUrl: anh[0], caption, isCarouselItem: false }); await waitUntilFinished({ creationId: c }); return c; }
        const con = [];
        for (const u of anh) { con.push(await igCreateMediaContainerWithRetry({ ...who, imageUrl: u, caption: null, isCarouselItem: true })); await cho(500); }
        await waitAllUntilFinished({ items: con.map((creationId) => ({ creationId, isVideo: false })), pageToken: shop.pageToken });
        const c = await igCreateCarouselContainer({ ...who, childrenIds: con, caption }); await waitUntilFinished({ creationId: c }); return c;
      });
      const id = await luotDang(() => igPublishWithRetry({ ...who, creationId: cha }));
      return { id };
    },
    async gan() { return ((await get(`${FB}/${shop.igUserId}/media`, { fields: "id,caption,permalink,timestamp", limit: 10, ...tk })).data || []).map((x) => ({ id: x.id, chu: x.caption, link: x.permalink, luc: x.timestamp })); },
  };

  const xongThreads = async (id, t) => { // Threads xử lý ở phía sau, phải hỏi tới khi xong
    for (let i = 0; i < 30; i++) {
      const s = await get(`${TH}/${id}`, { fields: "status,error_message", ...t });
      if (s.status === "FINISHED") return id;
      if (s.status === "ERROR" || s.status === "EXPIRED") throw new Error(`Threads không nhận bài: ${s.error_message || s.status}`);
      await cho(3000);
    }
    throw new Error("Threads xử lý quá lâu");
  };
  const threads = {
    async dang({ caption, anh }) {
      const t = { access_token: await truocKhiDang(threadsToken) }, xong = (id) => xongThreads(id, t);
      const cha = await truocKhiDang(async () => {
        if (anh.length === 1) return xong((await post(`${TH}/me/threads`, { media_type: "IMAGE", image_url: anh[0], text: caption, ...t })).id);
        const con = [];
        for (const u of anh.slice(0, 20)) con.push((await post(`${TH}/me/threads`, { media_type: "IMAGE", image_url: u, is_carousel_item: "true", ...t })).id);
        for (const c of con) await xong(c);
        return xong((await post(`${TH}/me/threads`, { media_type: "CAROUSEL", children: con.join(","), text: caption, ...t })).id);
      });
      return { id: (await luotDang(() => post(`${TH}/me/threads_publish`, { creation_id: cha, ...t }))).id };
    },
    /** Viết tiếp dưới bài (hoặc bình luận) của chính mình. Mã Threads phải có quyền threads_manage_replies. */
    async traLoi({ id, chu }) {
      const t = { access_token: await truocKhiDang(threadsToken) };
      const c = await truocKhiDang(async () => xongThreads((await post(`${TH}/me/threads`, { media_type: "TEXT", text: chu, reply_to_id: id, ...t })).id, t));
      return { id: (await luotDang(() => post(`${TH}/me/threads_publish`, { creation_id: c, ...t }))).id };
    },
    /** true: mã Threads được viết bình luận. false: thiếu quyền. null: chưa hỏi được. Chỉ đọc hạn mức, không đăng gì. */
    async coBinhLuan() {
      try { await get(`${TH}/me/threads_publishing_limit`, { fields: "reply_quota_usage", access_token: await threadsToken() }); return true; } catch (e) { const ma = e.response?.data?.error?.code; return ma === 10 || (ma >= 200 && ma < 300) ? false : null; }
    },
    async gan() { return ((await get(`${TH}/me/threads`, { fields: "id,text,permalink,timestamp", limit: 10, access_token: await threadsToken() })).data || []).map((x) => ({ id: x.id, chu: x.text, link: x.permalink, luc: x.timestamp })); },
  };

  const fb = {
    async dang({ caption, anh }) {
      const p = await truocKhiDang(async () => {
        const id = await maTrang(), o = { message: caption, ...tk };
        for (const [i, u] of anh.entries()) o[`attached_media[${i}]`] = JSON.stringify({ media_fbid: (await post(`${FB}/${id}/photos`, { url: u, published: "false", ...tk })).id }); // ảnh ẩn, chưa ai thấy
        return { id, o };
      });
      return { id: (await luotDang(() => post(`${FB}/${p.id}/feed`, p.o))).id };
    },
    async gan() { return ((await get(`${FB}/${await maTrang()}/posts`, { fields: "id,message,permalink_url,created_time", limit: 10, ...tk })).data || []).map((x) => ({ id: x.id, chu: x.message, link: x.permalink_url, luc: x.created_time })); },
  };

  const kenh = { ig, threads, fb };
  /** Soi các bài mới nhất của kênh: theo mã bài, hoặc theo caption + đăng từ lúc `tu` (ms). Không thấy thì null. */
  async function tim(k, { id, caption, tu }) {
    const l = await kenh[k].gan();
    return l.find((x) => (id ? String(x.id) === String(id) : (x.chu || "").trim() === caption.trim() && Date.parse(String(x.luc).replace("+0000", "Z")) >= tu - 60 * 1000)) || null;
  }
  return { dang: (k, bai) => kenh[k].dang(bai), tim, traLoi: threads.traLoi, coBinhLuan: threads.coBinhLuan };
}
module.exports = { createKenh };
