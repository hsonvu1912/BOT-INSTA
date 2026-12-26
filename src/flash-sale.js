/**
 * flash-sale — bài FLASH SALE 24 GIỜ của Màu Mè, có người duyệt (26/12/2026).
 *
 *   báo cáo 11h (2 ngày một đợt) → trạm chuyển tin POST /flash-sale → bot dựng ảnh, gửi vào Discord kèm nút Đăng / Bỏ qua
 *   → có người bấm Đăng → soát kho lần nữa → bài đăng + story → sau 24 giờ nhắc trả lại giá trên web.
 *
 * NGUYÊN TẮC
 *  - Không ai bấm thì không có gì lên Instagram.
 *  - Không bao giờ tự đăng lại khi không chắc bài đã lên hay chưa: báo người vào xem.
 *  - Không ghi vào kho. Trạng thái nằm ở tab FLASH_SALE trong sheet hàng đợi, nên bot khởi động lại vẫn nhớ.
 *  - Việc phụ: lỗi ở đây không được chạm vào việc đăng drop. Thiếu biến FLASH_SALE_TOKEN thì cả tính năng tắt.
 */
const crypto = require("crypto");
const { DateTime } = require("luxon");
const store = require("./render-store");
const posterCut = require("./poster-cut");
const { driveDirectDownloadUrl } = require("./drive");
const { igCreateMediaContainerWithRetry, igPublishWithRetry, igGetPermalink, waitUntilFinished, isRateLimitError } = require("./ig");
const D = require("./flash-data");
const I = () => require("./flash-image"); // nạp lúc cần: thư viện vẽ hỏng hay tốn RAM cũng không dính tới việc đăng drop

const COLS = ["id", "tao_luc", "trang_thai", "mon", "kenh", "tin_nhan", "het_luc", "link", "nguoi_bam", "ghi_chu"];
const S = { WAIT: "CHỜ DUYỆT", POSTING: "ĐANG ĐĂNG", POSTED: "ĐÃ ĐĂNG", ENDED: "ĐÃ HẾT GIỜ", SKIPPED: "BỎ QUA", REPLACED: "CÓ BẢN MỚI", UNSURE: "KHÔNG RÕ", FAILED: "LỖI" };
const DAYS_BETWEEN = 2; // 2 ngày một đợt
const PREFIX = "flash:";
const ZONE = "Asia/Ho_Chi_Minh";
const SWEEP_MS = 10 * 60 * 1000;
const MAX_BODY = 20 * 1024;

const env = (k) => (process.env[k] || "").trim();
const enabled = () => !!env("FLASH_SALE_TOKEN");
const channelId = () => env("FLASH_SALE_CHANNEL_ID") || env("ALLOWED_CHANNEL_IDS").split(",")[0].trim() || env("DISCORD_ALERT_CHANNEL_ID");
const log = (m) => console.log(`[FLASH] ${m}`);
// Lỗi axios mang theo link có mã truy cập ⇒ chỉ lấy câu ngắn
const short = (e) => String(e?.response?.data?.error?.message || e?.message || e).replace(/access_token=[^&\s]+/g, "").replace(/\s+/g, " ").slice(0, 300);

/** Meta trả lời rõ là từ chối ⇒ chắc chắn chưa đăng. Đứt mạng, quá giờ, lỗi phía Meta ⇒ không biết. */
function surelyNotPosted(e) {
  const st = e?.response?.status, code = e?.response?.data?.error?.code;
  return !!code && st >= 400 && st < 500 && ![1, 2].includes(code);
}

/* ===== Sổ ===== */
function createBook({ sheets, sheetId, tab }) {
  const V = sheets.spreadsheets.values, last = String.fromCharCode(64 + COLS.length);
  let ready = false;
  async function ensure() {
    if (ready) return;
    const meta = await sheets.spreadsheets.get({ spreadsheetId: sheetId, fields: "sheets(properties(title))" });
    if (!(meta.data.sheets || []).some((s) => s.properties?.title === tab)) {
      await sheets.spreadsheets.batchUpdate({ spreadsheetId: sheetId, requestBody: { requests: [{ addSheet: { properties: { title: tab, gridProperties: { rowCount: 1000, columnCount: COLS.length, frozenRowCount: 1 } } } }] } });
      await V.update({ spreadsheetId: sheetId, range: `${tab}!A1:${last}1`, valueInputOption: "RAW", requestBody: { values: [COLS] } });
    }
    ready = true;
  }
  async function all() {
    await ensure();
    const r = await V.get({ spreadsheetId: sheetId, range: `${tab}!A:${last}` });
    return (r.data.values || []).slice(1).map((row, i) => ({ rowNum: i + 2, ...Object.fromEntries(COLS.map((c, k) => [c, String(row[k] ?? "")])) })).filter((x) => x.id);
  }
  return {
    all,
    find: async (id) => (await all()).find((x) => x.id === id),
    add: async (o) => { await ensure(); await V.append({ spreadsheetId: sheetId, range: `${tab}!A:${last}`, valueInputOption: "RAW", insertDataOption: "INSERT_ROWS", requestBody: { values: [COLS.map((c) => o[c] ?? "")] } }); },
    set: async (row, patch) => {
      const data = Object.entries(patch).map(([k, v]) => ({ range: `${tab}!${String.fromCharCode(65 + COLS.indexOf(k))}${row.rowNum}`, values: [[v ?? ""]] }));
      await V.batchUpdate({ spreadsheetId: sheetId, requestBody: { valueInputOption: "RAW", data } });
      Object.assign(row, patch);
    },
  };
}

function createFlashSale({ client, sheets, drive, queueSheetId, stockSheetId, shop, test = false, isPaused = () => false }) {
  const tab = test ? "FLASH_SALE_TEST" : "FLASH_SALE"; // đăng thử có sổ riêng, không tính vào nhịp 2 ngày của shop thật
  const book = createBook({ sheets, sheetId: queueSheetId, tab });
  const busy = new Set();
  let receiving = Promise.resolve();
  const T = { now: () => DateTime.now().setZone(ZONE), gap: (ms) => new Promise((r) => setTimeout(r, ms)) };
  const retry = async (fn, tries = 3) => { for (let i = 1; ; i++) { try { return await fn(); } catch (e) { if (i >= tries) throw e; await T.gap(4000 * i); } } };

  /** 24 giờ kể từ bây giờ, làm tròn lên nửa tiếng cho dễ đọc */
  const untilFrom = (now) => { const t = now.plus({ hours: 24 }); return t.plus({ minutes: (30 - (t.minute % 30)) % 30 }).startOf("minute"); };
  const tell = (ch, content) => ch.send({ content, allowedMentions: { parse: [] } }); // chữ lấy từ kho không được gọi tên ai
  const channel = async (id) => { const c = await client.channels.fetch(id || channelId()); if (!c) throw new Error("không mở được kênh Discord"); return c; };

  /* ===== Dựng bài ===== */
  /** Soát kho, lấy ảnh. Trả { items, dropped }: món không đăng được nằm ở dropped kèm lý do. */
  async function gather(proposal) {
    const { ok, dropped } = D.matchStock(proposal, await retry(() => D.loadStock(sheets, stockSheetId)));
    const items = [];
    for (const it of ok) {
      const cover = await retry(() => D.findCover(drive, it.skus));
      if (!cover) { dropped.push({ sku: it.sku, title: D.titleOf(it), why: "không có ảnh trên Drive" }); continue; }
      const cut = await posterCut.getCut(cover.id).then((r) => r.body).catch((e) => { log(`không có đường cắt của ${it.sku}, để nguyên ảnh: ${short(e)}`); return null; });
      // Dấu của đúng những gì người duyệt nhìn thấy: chữ, giá, ảnh bìa. Lúc bấm Đăng mà dấu khác thì phải xem lại.
      const photo = await retry(() => D.download(drive, cover.id));
      const mark = crypto.createHash("sha256").update(JSON.stringify([it.brand, it.name, D.describe(it), it.price, it.was, it.sale, crypto.createHash("sha256").update(photo).digest("hex")])).digest("hex").slice(0, 16);
      items.push({ ...it, mark, photo: await I().prepare(photo, cut) });
    }
    return { items, dropped };
  }
  async function render(items, until) { return { post: await I().renderPost(items, until), story: await I().renderStory(items, until), caption: D.captionOf(items, until) }; }

  const ledger = (items) => JSON.stringify(items.map(({ sku, was, sale, mark }) => ({ sku, was, sale, mark })));
  const buttons = (id) => [{ type: 1, components: [{ type: 2, style: 3, label: "Đăng", custom_id: `${PREFIX}dang:${id}` }, { type: 2, style: 2, label: "Bỏ qua", custom_id: `${PREFIX}bo:${id}` }] }];
  const droppedText = (list) => list.map((x) => `• ${x.title || x.sku}: ${x.why}`).join("\n");
  function preview(id, out, dropped) {
    const head = `⚡ **Flash sale ${shop.name}: xem trước**\nBấm **Đăng** thì bot đăng cả bài lẫn story. Giờ kết thúc tính lại là 24 giờ kể từ lúc bấm.`;
    const tail = dropped.length ? `\n\nKhông đưa vào bài:\n${droppedText(dropped)}` : "";
    const cap = out.caption.split("\n").map((l) => `> ${l}`).join("\n"), room = 1990 - head.length - tail.length - 2;
    return {
      content: `${head}\n\n${cap.length > room ? `${cap.slice(0, room - 1)}…` : cap}${tail}`.slice(0, 2000),
      files: [{ attachment: out.post, name: "bai-dang.jpg" }, { attachment: out.story, name: "story.jpg" }],
      components: buttons(id), allowedMentions: { parse: [] },
    };
  }

  async function closeMessage(row, note) {
    if (!row.tin_nhan) return;
    try { const m = await (await channel(row.kenh)).messages.fetch(row.tin_nhan); await m.edit({ content: note, components: [], allowedMentions: { parse: [] } }); }
    catch (e) { log(`không sửa được tin cũ: ${short(e)}`); }
  }

  /* ===== Nhận đề xuất ===== */
  async function receive({ id, text }) {
    const proposal = D.parseProposal(text);
    if (!proposal.length) return log(`${id}: không có món Màu Mè nào trong đề xuất`);
    const rows = await retry(() => book.all());
    if (rows.some((r) => r.id === id)) return log(`${id}: đã nhận rồi`);
    const today = T.now().startOf("day");
    const near = rows.find((r) => [S.POSTING, S.POSTED, S.ENDED, S.UNSURE].includes(r.trang_thai) && r.het_luc &&
      today.diff(DateTime.fromISO(r.het_luc, { zone: ZONE }).minus({ hours: 24 }).startOf("day"), "days").days < DAYS_BETWEEN);
    if (near) return log(`${id}: bỏ, đợt ${near.id} mới đăng chưa đủ ${DAYS_BETWEEN} ngày`);

    const ch = await channel();
    let out, items, dropped;
    try {
      ({ items, dropped } = await gather(proposal));
      if (!items.length) return void (await tell(ch, `⚡ Flash sale ${shop.name}: hôm nay không món nào đăng được.\n${droppedText(dropped)}`));
      out = await render(items, untilFrom(T.now()));
    } catch (e) {
      console.error(`[FLASH] dựng bài lỗi: ${short(e)}`);
      return void (await tell(ch, `⚡ Flash sale ${shop.name}: chưa dựng được bài, chưa đăng gì. Lỗi: ${short(e)}`).catch(() => {}));
    }
    // Đề xuất cũ chưa ai bấm thì khép lại, tránh hai tin cùng còn nút
    for (const r of rows.filter((x) => x.trang_thai === S.WAIT)) { await book.set(r, { trang_thai: S.REPLACED }); await closeMessage(r, "⚡ Đề xuất này đã thay bằng bản mới hơn, chưa đăng gì."); }
    await book.add({ id, tao_luc: T.now().toISO(), trang_thai: S.WAIT, mon: ledger(items), kenh: ch.id || channelId() });
    try {
      const m = await ch.send(preview(id, out, dropped));
      const row = await book.find(id); if (row) await book.set(row, { tin_nhan: m.id });
      log(`${id}: đã gửi xem trước ${items.length} món`);
    } catch (e) {
      const row = await book.find(id).catch(() => null); if (row) await book.set(row, { trang_thai: S.FAILED, ghi_chu: short(e) }).catch(() => {});
      throw e;
    }
  }

  /** POST /flash-sale, thân { id, text }. Trả lời ngay rồi mới dựng ảnh. */
  async function handle(req, res) {
    const end = (code, msg) => { res.statusCode = code; res.end(msg); };
    if (!enabled()) return end(404, "not found");
    if (req.method !== "POST") return end(405, "method not allowed");
    const a = Buffer.from(String(req.headers.authorization || "")), b = Buffer.from(`Bearer ${env("FLASH_SALE_TOKEN")}`);
    if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return end(403, "forbidden");
    let body;
    try {
      const chunks = []; let n = 0;
      for await (const c of req) { n += c.length; if (n > MAX_BODY) return end(413, "too large"); chunks.push(c); }
      body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    } catch { return end(400, "bad json"); }
    if (!/^[\w.-]{1,60}$/.test(body?.id || "") || typeof body.text !== "string") return end(400, "bad request");
    end(202, "ok");
    receiving = receiving.then(() => receive(body)).catch((e) => console.error(`[FLASH] nhận đề xuất lỗi: ${short(e)}`));
    return receiving;
  }

  /* ===== Đăng ===== */
  async function upload(buf) {
    const id = `nen-${crypto.createHash("sha256").update(buf).digest("hex").slice(0, 32)}`; // cùng đường phục vụ với ảnh đổi nền
    await store.write("render", id, buf);
    return driveDirectDownloadUrl(id);
  }
  async function publish(buf, extra) {
    const who = { igUserId: shop.igUserId, pageToken: shop.pageToken };
    let creationId;
    try { creationId = await igCreateMediaContainerWithRetry({ ...who, imageUrl: await upload(buf), ...extra }); await waitUntilFinished({ creationId }); }
    catch (e) { throw Object.assign(e, { notPosted: true }); } // chưa tới bước đăng
    try { return await igPublishWithRetry({ ...who, creationId }); }
    catch (e) { throw Object.assign(e, { notPosted: surelyNotPosted(e) }); }
  }

  async function onButton(interaction) {
    const m = /^flash:(dang|bo):(.+)$/.exec(interaction.customId || "");
    if (!m) return;
    const [, act, id] = m;
    // Discord chỉ nhận MỘT lần trả lời cho mỗi lượt bấm: hai bản bot cùng chạy lúc cập nhật thì bản chậm dừng ở đây
    try { await interaction.deferUpdate(); } catch { return; }
    const say = (content) => interaction.followUp({ content, allowedMentions: { parse: [] } }).catch((e) => log(`không gửi được tin: ${short(e)}`));
    const edit = (o) => interaction.editReply({ allowedMentions: { parse: [] }, ...o }).catch((e) => log(`không sửa được tin: ${short(e)}`));
    if (busy.size) return say("Bot đang đăng một bài flash sale, đợi xong đã nhé.");
    busy.add(id);
    const by = interaction.user?.displayName || interaction.user?.username || "ai đó";
    let row;
    try {
      row = await book.find(id);
      if (row && interaction.channelId !== row.kenh) return await say("Chỉ duyệt được trong kênh mà bot đã gửi bản xem trước.");
      if (!row) return await say("Không tìm thấy đề xuất này trong sổ, chưa đăng gì.");
      if (row.trang_thai !== S.WAIT) { await edit({ components: [] }); return await say(`Đề xuất này đang ở trạng thái "${row.trang_thai}", không đăng thêm.`); }
      if (act === "bo") {
        await book.set(row, { trang_thai: S.SKIPPED, nguoi_bam: by });
        return await edit({ content: `⚡ Flash sale ${shop.name}: ${by} đã bỏ qua, không đăng gì.`, components: [] });
      }
      if (isPaused()) return await say(`Bot đang tạm dừng đăng cho ${shop.name}. Dùng \`/ig_resume\` rồi bấm Đăng lại.`);
      await edit({ components: [] });
      await post(row, by, { say, edit, show: (o) => interaction.editReply(o) });
    } catch (e) {
      console.error(`[FLASH] ${id}: ${short(e)}`);
      if (row?.trang_thai === S.WAIT) await edit({ components: buttons(id) });
      await say(`❌ Chưa đăng được, chưa có gì lên Instagram. Lỗi: ${short(e)}\nBấm **Đăng** để thử lại.`);
    } finally { busy.delete(id); }
  }

  async function post(row, by, { say, edit, show }) {
    const wanted = JSON.parse(row.mon), { items, dropped } = await gather(wanted);
    if (!items.length) {
      await book.set(row, { trang_thai: S.SKIPPED, nguoi_bam: by, ghi_chu: "hết món" });
      return say(`Chưa đăng, vì không còn món nào đăng được:\n${droppedText(dropped)}`);
    }
    const changed = items.filter((x) => !wanted.some((w) => w.mark === x.mark)).map((x) => ({ sku: x.sku, title: D.titleOf(x), why: "giá, thông tin hoặc ảnh vừa đổi" }));
    if (dropped.length || changed.length) { // bài khác với bài đã xem ⇒ phải xem lại
      const out = await render(items, untilFrom(T.now()));
      // Hiện bản mới TRƯỚC, ghi sổ SAU: Discord hỏng thì sổ vẫn giữ dấu cũ, lần bấm sau vẫn phải xem lại
      await show({ ...preview(row.id, out, dropped), attachments: [] });
      await book.set(row, { mon: ledger(items) });
      return say(`Chưa đăng, vì có món vừa thay đổi:\n${droppedText([...dropped, ...changed])}\nBài mới ở trên, xem rồi bấm **Đăng** lại.`);
    }
    const until = untilFrom(T.now()), out = await render(items, until);
    await say("Đang đăng, mất khoảng nửa phút.");
    await retry(() => book.set(row, { trang_thai: S.POSTING, het_luc: until.toISO(), nguoi_bam: by })); // ghi TRƯỚC khi đăng

    let mediaId;
    try { mediaId = await publish(out.post, { caption: out.caption }); }
    catch (e) {
      if (e.notPosted) {
        await retry(() => book.set(row, { trang_thai: S.WAIT, het_luc: "" }));
        throw isRateLimitError(e) ? new Error("Instagram đang giới hạn lượt đăng, đợi khoảng 30 phút") : e;
      }
      await book.set(row, { trang_thai: S.UNSURE, ghi_chu: short(e) }).catch(() => {});
      return say(`⚠️ Mất liên lạc với Instagram đúng lúc đăng nên bot **không rõ bài đã lên chưa**. Mở Instagram xem giúp. Bot sẽ không tự đăng lại, story cũng chưa đăng.\nLỗi: ${short(e)}`);
    }
    // Từ đây bài ĐÃ lên: mọi lỗi phía sau chỉ được báo, không được quay lại bước đăng
    const link = await igGetPermalink({ igUserId: shop.igUserId, pageToken: shop.pageToken, mediaId }).catch(() => "");
    const saved = await retry(() => book.set(row, { trang_thai: S.POSTED, link })).then(() => true, () => false);
    let storyError = "";
    try { await publish(out.story, { mediaType: "STORIES" }); } catch (e) { storyError = short(e); console.error(`[FLASH] story: ${storyError}`); }
    log(`${row.id}: đã đăng ${link} story=${storyError ? "lỗi" : "ok"}`);

    await edit({ content: `⚡ Flash sale ${shop.name}: ${by} đã đăng, ${D.untilText(until)}.${link ? `\n${link}` : ""}`, components: [], files: [{ attachment: out.post, name: "bai-dang.jpg" }, { attachment: out.story, name: "story.jpg" }], attachments: [] });
    const lines = [storyError ? `✅ Bài đã lên Instagram.\n⚠️ Story chưa lên được. Tải ảnh story ở tin trên rồi đăng tay giúp. Lỗi: ${storyError}` : "✅ Bài và story đã lên Instagram."];
    if (test) lines.push("Đây là bản đăng thử, không cần sửa gì trong kho.");
    else lines.push(`\n**Cần làm trên kho** để web hiện đúng giá: điền giá sale (cột Y), hết giờ thì xoá đi.\n${priceList(items)}`);
    if (!saved) lines.push(`\n⚠️ Bot chưa ghi được sổ. Sửa giúp tab ${tab} dòng ${row.rowNum}: trạng thái thành "${S.POSTED}".`);
    await say(lines.join("\n"));
  }
  const priceList = (items) => items.map((x) => `• ${x.skus.join(", ")}: ${D.vnd(x.sale)}`).join("\n");

  /* ===== Soát định kỳ: đợt hết giờ, đợt đang đăng thì bot tắt ===== */
  async function sweep() {
    for (const row of await book.all()) {
      if (row.trang_thai === S.POSTING && !busy.has(row.id)) {
        await book.set(row, { trang_thai: S.UNSURE, ghi_chu: "bot khởi động lại giữa lúc đăng" });
        await tell(await channel(row.kenh), "⚠️ Bot khởi động lại đúng lúc đang đăng flash sale nên **không rõ bài đã lên chưa**. Mở Instagram xem giúp. Bot sẽ không tự đăng lại.");
      } else if (row.trang_thai === S.POSTED && row.het_luc && T.now() >= DateTime.fromISO(row.het_luc, { zone: ZONE })) {
        await book.set(row, { trang_thai: S.ENDED });
        if (test) continue;
        const skus = JSON.parse(row.mon).map((x) => x.sku).join(", ");
        await tell(await channel(row.kenh), `⚡ Flash sale ${shop.name} đã hết 24 giờ. Nhớ xoá giá sale (cột Y) trong kho của: ${skus}, kèm những cái cùng mẫu nếu đã điền.${row.link ? `\nBài: ${row.link}` : ""}`);
      }
    }
  }
  let sweeping = false;
  const safeSweep = async () => { if (sweeping || busy.size) return; sweeping = true; try { await sweep(); } catch (e) { console.error(`[FLASH] soát định kỳ lỗi: ${short(e)}`); } finally { sweeping = false; } };

  function init() {
    if (!enabled()) return log("tắt (chưa đặt FLASH_SALE_TOKEN)");
    log(`bật: shop ${shop.name}, kênh ${channelId() || "CHƯA CÓ"}`);
    setInterval(safeSweep, SWEEP_MS);
    safeSweep();
  }
  return { init, handle, onButton, receive, sweep, T, book };
}

module.exports = { createFlashSale, PREFIX, PATH: "/flash-sale", S, surelyNotPosted };
