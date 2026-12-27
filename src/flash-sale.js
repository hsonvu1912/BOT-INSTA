/**
 * flash-sale — story FLASH SALE 24 GIỜ của Màu Mè, có người duyệt trước, đăng 18:30 thứ 2, 4, 6 (26/12/2026).
 * Chỉ đăng story, không đăng bài (user chốt 26/12).
 *
 *   báo cáo 11h (thứ 2, 4, 6) → trạm chuyển tin POST /flash-sale → bot dựng ảnh, gửi vào Discord kèm nút Duyệt / Bỏ qua
 *   → có người bấm Duyệt → 18:30 soát kho lần nữa → đăng story → 18:30 hôm sau nhắc trả lại giá trên web.
 *
 * NGUYÊN TẮC
 *  - Không ai duyệt trước 18:30 thì không có gì lên Instagram.
 *  - Lúc đăng, món nào đã bán hoặc khác với bản đã duyệt thì bỏ ra, chỉ đăng những món còn đúng.
 *  - Không bao giờ tự đăng lại khi không chắc story đã lên hay chưa: báo người vào xem.
 *  - Không ghi vào kho. Trạng thái nằm ở tab FLASH_SALE trong sheet hàng đợi, nên bot khởi động lại vẫn nhớ.
 *  - Việc phụ: lỗi ở đây không được chạm vào việc đăng drop. Thiếu biến FLASH_SALE_TOKEN thì cả tính năng tắt.
 */
const crypto = require("crypto");
const { DateTime } = require("luxon");
const store = require("./render-store");
const posterCut = require("./poster-cut");
const { driveDirectDownloadUrl } = require("./drive");
const { igCreateMediaContainerWithRetry, igPublishWithRetry, waitUntilFinished } = require("./ig");
const D = require("./flash-data");
const I = () => require("./flash-image"); // nạp lúc cần: thư viện vẽ hỏng hay tốn RAM cũng không dính tới việc đăng drop

const COLS = ["id", "tao_luc", "trang_thai", "mon", "kenh", "tin_nhan", "het_luc", "link", "nguoi_bam", "ghi_chu"];
const S = { WAIT: "CHỜ DUYỆT", APPROVED: "ĐÃ DUYỆT", POSTING: "ĐANG ĐĂNG", POSTED: "ĐÃ ĐĂNG", ENDED: "ĐÃ HẾT GIỜ", SKIPPED: "BỎ QUA", REPLACED: "CÓ BẢN MỚI", UNSURE: "KHÔNG RÕ", FAILED: "LỖI" };
const SLOT = { days: [1, 3, 5], hour: 18, minute: 30 }; // thứ 2, 4, 6
const LATE_MIN = 30; // bot tắt hay Instagram lỗi đúng giờ thì còn thử tới 19:00, quá nữa thì thôi
const TRY_GAP_MIN = 5; // cách nhau giữa hai lần thử
const REMIND_MIN = 60; // chưa ai duyệt thì nhắc trước giờ đăng chừng này
const HOLD_MIN = 10; // một bản bot giữ chỗ quá lâu thì coi như đã tắt
const ME = crypto.randomBytes(4).toString("hex"); // tên riêng của bản bot đang chạy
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

/* ===== Giờ đăng ===== */
const DAY = ["", "thứ 2", "thứ 3", "thứ 4", "thứ 5", "thứ 6", "thứ 7", "chủ nhật"];
const slotText = (t) => `${t.toFormat("HH:mm")} ${DAY[t.weekday]}, ${t.toFormat("d/M")}`;
/** Giờ đăng gần nhất còn ở phía trước */
function nextSlot(now) {
  for (let d = 0; ; d++) { const t = now.plus({ days: d }).set({ hour: SLOT.hour, minute: SLOT.minute, second: 0, millisecond: 0 }); if (SLOT.days.includes(t.weekday) && t > now) return t; }
}
/** Bao lâu nữa soát sổ: thường 10 phút, tới sát giờ thì dậy đúng giờ, trong khung giờ đăng thì mỗi phút */
function waitMs(now) {
  const passed = now.diff(now.set({ hour: SLOT.hour, minute: SLOT.minute, second: 0, millisecond: 0 }), "minutes").minutes;
  if (SLOT.days.includes(now.weekday) && passed >= 0 && passed <= LATE_MIN + 1) return 60 * 1000;
  return Math.min(SWEEP_MS, nextSlot(now).toMillis() - now.toMillis() + 1000);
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

function createFlashSale({ client, sheets, drive, queueSheetId, stockSheetId, shop, test = false, isPaused = () => false, me = ME }) {
  const tab = test ? "FLASH_SALE_TEST" : "FLASH_SALE"; // đăng thử có sổ riêng, không lẫn với shop thật
  const book = createBook({ sheets, sheetId: queueSheetId, tab });
  const busy = new Set();
  let receiving = Promise.resolve();
  const T = { now: () => DateTime.now().setZone(ZONE), gap: (ms) => new Promise((r) => setTimeout(r, ms)) };
  const retry = async (fn, tries = 3) => { for (let i = 1; ; i++) { try { return await fn(); } catch (e) { if (i >= tries) throw e; await T.gap(4000 * i); } } };

  const failed = new Map(); // id → { at, why, story }: lần đăng hỏng gần nhất
  const untilOf = (row) => DateTime.fromISO(row.het_luc, { zone: ZONE });
  const slotOf = (row) => untilOf(row).minus({ hours: 24 });
  const tell = (ch, content, more = {}) => ch.send({ content, allowedMentions: { parse: [] }, ...more }); // chữ lấy từ kho không được gọi tên ai
  const channel = async (id) => { const c = await client.channels.fetch(id || channelId()); if (!c) throw new Error("không mở được kênh Discord"); return c; };

  /* ===== Dựng ảnh ===== */
  /** Soát kho, lấy ảnh. Trả { items, dropped }: món không đăng được nằm ở dropped kèm lý do. */
  async function gather(proposal) {
    const { ok, dropped } = D.matchStock(proposal, await retry(() => D.loadStock(sheets, stockSheetId)));
    const items = [];
    for (const it of ok) {
      const cover = await retry(() => D.findCover(drive, it.skus));
      if (!cover) { dropped.push({ sku: it.sku, title: D.titleOf(it), why: "không có ảnh trên Drive" }); continue; }
      const cut = await posterCut.getCut(cover.id).then((r) => r.body).catch((e) => { log(`không có đường cắt của ${it.sku}, để nguyên ảnh: ${short(e)}`); return null; });
      // Dấu của đúng những gì người duyệt nhìn thấy: chữ, giá, ảnh bìa. Dấu khác đi thì không còn là món đã duyệt.
      const photo = await retry(() => D.download(drive, cover.id));
      const mark = crypto.createHash("sha256").update(JSON.stringify([it.brand, it.name, D.describe(it), it.price, it.was, it.sale, crypto.createHash("sha256").update(photo).digest("hex")])).digest("hex").slice(0, 16);
      items.push({ ...it, mark, photo: await I().prepare(photo, cut) });
    }
    return { items, dropped };
  }

  const ledger = (items) => JSON.stringify(items.map(({ sku, was, sale, mark }) => ({ sku, was, sale, mark })));
  const button = (style, label, act, id) => ({ type: 2, style, label, custom_id: `${PREFIX}${act}:${id}` });
  const buttons = (id, approved) => [{ type: 1, components: approved ? [button(2, "Không đăng nữa", "bo", id)] : [button(3, "Duyệt", "duyet", id), button(2, "Bỏ qua", "bo", id)] }];
  const droppedText = (list) => list.map((x) => `• ${x.title || x.sku}: ${x.why}`).join("\n");
  const leftOut = (list) => (list.length ? `\n\nKhông đưa vào story:\n${droppedText(list)}` : "");
  const storyFile = (story) => ({ files: [{ attachment: story, name: "story.jpg" }] });
  /** Tin xem trước. by = người đã duyệt, chưa có thì tin đang chờ duyệt. */
  function card(id, slot, items, dropped, by) {
    const head = by ? `⚡ **Flash sale ${shop.name}: ${by} đã duyệt**\nBot tự đăng story này lúc **${slotText(slot)}**.`
      : `⚡ **Flash sale ${shop.name}: chờ duyệt**\nBấm **Duyệt** thì bot tự đăng story này lúc **${slotText(slot)}**. Tới giờ đó chưa ai duyệt thì không đăng.`;
    const top = `${head}\n\nThông tin món, để trả lời khách:`, tail = leftOut(dropped);
    const info = D.infoOf(items).split("\n").map((l) => `> ${l}`).join("\n"), room = 1990 - top.length - tail.length - 1;
    return { content: `${top}\n${info.length > room ? `${info.slice(0, room - 1)}…` : info}${tail}`.slice(0, 2000), components: buttons(id, !!by), allowedMentions: { parse: [] } };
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
    const slot = nextSlot(T.now()), until = slot.plus({ hours: 24 });
    const taken = rows.find((r) => [S.APPROVED, S.POSTING, S.POSTED, S.UNSURE].includes(r.trang_thai) && r.het_luc && +untilOf(r) === +until);
    if (taken) return log(`${id}: bỏ, đợt ${slotText(slot)} đã có ${taken.id} (${taken.trang_thai})`);

    const ch = await channel();
    let story, items, dropped;
    try {
      ({ items, dropped } = await gather(proposal));
      if (!items.length) return void (await tell(ch, `⚡ Flash sale ${shop.name}: hôm nay không món nào đăng được.\n${droppedText(dropped)}`));
      story = await I().renderStory(items, until);
    } catch (e) {
      console.error(`[FLASH] dựng ảnh lỗi: ${short(e)}`);
      return void (await tell(ch, `⚡ Flash sale ${shop.name}: chưa dựng được ảnh, chưa đăng gì. Lỗi: ${short(e)}`).catch(() => {}));
    }
    // Đề xuất cũ chưa ai bấm thì khép lại, tránh hai tin cùng còn nút
    for (const r of rows.filter((x) => x.trang_thai === S.WAIT)) { await book.set(r, { trang_thai: S.REPLACED }); await closeMessage(r, "⚡ Đề xuất này đã thay bằng bản mới hơn, chưa đăng gì."); }
    await book.add({ id, tao_luc: T.now().toISO(), trang_thai: S.WAIT, mon: ledger(items), kenh: ch.id || channelId(), het_luc: until.toISO() });
    try {
      const m = await ch.send({ ...card(id, slot, items, dropped), ...storyFile(story) });
      const row = await book.find(id); if (row) await book.set(row, { tin_nhan: m.id });
      log(`${id}: đã gửi xem trước ${items.length} món, hẹn ${slotText(slot)}`);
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

  /* ===== Duyệt ===== */
  async function onButton(interaction) {
    const m = /^flash:(duyet|bo):(.+)$/.exec(interaction.customId || "");
    if (!m) return;
    const [, act, id] = m;
    // Discord chỉ nhận MỘT lần trả lời cho mỗi lượt bấm: hai bản bot cùng chạy lúc cập nhật thì bản chậm dừng ở đây
    try { await interaction.deferUpdate(); } catch { return; }
    const say = (content) => interaction.followUp({ content, allowedMentions: { parse: [] } }).catch((e) => log(`không gửi được tin: ${short(e)}`));
    const edit = (o) => interaction.editReply({ allowedMentions: { parse: [] }, ...o }).catch((e) => log(`không sửa được tin: ${short(e)}`));
    if (busy.size) return say("Bot đang xử lý một đợt flash sale, đợi chút rồi bấm lại.");
    busy.add(id);
    const by = interaction.user?.displayName || interaction.user?.username || "ai đó";
    let row;
    try {
      row = await book.find(id);
      if (row && interaction.channelId !== row.kenh) return await say("Chỉ duyệt được trong kênh mà bot đã gửi bản xem trước.");
      if (!row) return await say("Không tìm thấy đề xuất này trong sổ, chưa đăng gì.");
      if (act === "bo" && [S.WAIT, S.APPROVED].includes(row.trang_thai)) {
        await book.set(row, { trang_thai: S.SKIPPED, nguoi_bam: by });
        return await edit({ content: `⚡ Flash sale ${shop.name}: ${by} đã bỏ qua, không đăng gì.`, components: [] });
      }
      if (row.trang_thai !== S.WAIT) { if (row.trang_thai !== S.APPROVED) await edit({ components: [] }); return await say(`Đề xuất này đang ở trạng thái "${row.trang_thai}".`); }
      if (T.now() >= slotOf(row)) return await say(`Đã qua giờ đăng ${slotText(slotOf(row))} nên đợt này không đăng nữa.`);
      await edit({ components: [] });
      await approve(row, by, { say, show: (o) => interaction.editReply(o) });
    } catch (e) {
      console.error(`[FLASH] ${id}: ${short(e)}`);
      if (row?.trang_thai === S.WAIT) await edit({ components: buttons(id) });
      await say(`❌ Bot chưa làm được, chưa có gì thay đổi. Lỗi: ${short(e)}\nBấm lại để thử lần nữa.`);
    } finally { busy.delete(id); }
  }

  /** So với sổ: món còn đúng như bản đã xem nằm ở good, món đã bán hoặc vừa đổi nằm ở out kèm lý do */
  async function check(row) {
    const wanted = JSON.parse(row.mon), { items, dropped } = await gather(wanted);
    const good = items.filter((x) => wanted.some((w) => w.mark === x.mark));
    return { items, dropped, good, out: [...dropped, ...items.filter((x) => !good.includes(x)).map((x) => ({ sku: x.sku, title: D.titleOf(x), why: "giá, thông tin hoặc ảnh vừa đổi" }))] };
  }

  async function approve(row, by, { say, show }) {
    const slot = slotOf(row), { items, dropped, out } = await check(row);
    if (!items.length) {
      await book.set(row, { trang_thai: S.SKIPPED, nguoi_bam: by, ghi_chu: "hết món" });
      return say(`Không còn món nào đăng được nên đợt này bỏ:\n${droppedText(dropped)}`);
    }
    if (out.length) { // khác với bản đã xem ⇒ phải xem lại
      const story = await I().renderStory(items, untilOf(row));
      // Hiện bản mới TRƯỚC, ghi sổ SAU: Discord hỏng thì sổ vẫn giữ dấu cũ, lần bấm sau vẫn phải xem lại
      await show({ ...card(row.id, slot, items, dropped), ...storyFile(story), attachments: [] });
      await book.set(row, { mon: ledger(items) });
      return say(`Chưa duyệt, vì có món vừa thay đổi:\n${droppedText(out)}\nBản mới ở trên, xem rồi bấm **Duyệt** lại.`);
    }
    await book.set(row, { trang_thai: S.APPROVED, nguoi_bam: by, ghi_chu: "" });
    log(`${row.id}: ${by} đã duyệt, hẹn ${slotText(slot)}`);
    await show(card(row.id, slot, items, dropped, by)).catch((e) => { log(`không sửa được tin: ${short(e)}`); return say(`✅ Đã duyệt. Bot tự đăng story lúc ${slotText(slot)}.`); });
  }

  /* ===== Đăng ===== */
  async function upload(buf) {
    const id = `nen-${crypto.createHash("sha256").update(buf).digest("hex").slice(0, 32)}`; // cùng đường phục vụ với ảnh đổi nền
    await store.write("render", id, buf);
    return driveDirectDownloadUrl(id);
  }
  async function publish(buf) {
    const who = { igUserId: shop.igUserId, pageToken: shop.pageToken };
    let creationId;
    try { creationId = await igCreateMediaContainerWithRetry({ ...who, imageUrl: await upload(buf), mediaType: "STORIES" }); await waitUntilFinished({ creationId }); }
    catch (e) { throw Object.assign(e, { notPosted: true }); } // chưa tới bước đăng
    try { return await igPublishWithRetry({ ...who, creationId }); }
    catch (e) { throw Object.assign(e, { notPosted: surelyNotPosted(e) }); }
  }

  /**
   * Lúc cập nhật có thể có HAI bản bot cùng chạy vài chục giây. Muốn đăng thì ghi tên mình vào sổ, tới ngay trước lúc đăng
   * đọc lại: còn đúng tên mình mới đăng. Thấy bản kia vừa giữ chỗ thì nhường.
   */
  const heldByOther = (row) => { const m = /^giữ (\w+) (\d+)$/.exec(row.ghi_chu); return !!m && m[1] !== me && T.now().toMillis() - Number(m[2]) < HOLD_MIN * 60000; };

  async function postDue(row) {
    const ch = await channel(row.kenh), last = failed.get(row.id), slot = slotOf(row), until = untilOf(row);
    if (T.now() > slot.plus({ minutes: LATE_MIN })) {
      await book.set(row, { trang_thai: S.FAILED, ghi_chu: last?.why || "bot không chạy lúc tới giờ" });
      await closeMessage(row, `⚡ Flash sale ${shop.name}: chưa đăng được story ${slotText(slot)}.`);
      failed.delete(row.id);
      return void (await tell(ch, `⚠️ Story flash sale ${slotText(slot)} chưa lên được, bot không thử nữa. ${last ? `Lỗi: ${last.why}` : "Lý do: bot không chạy lúc tới giờ."}${last?.story ? "\nMuốn đăng thì tải ảnh này đăng tay giúp." : ""}`, last?.story ? storyFile(last.story) : {}));
    }
    if (last && T.now().toMillis() - last.at < TRY_GAP_MIN * 60000) return;
    const fail = (e, story) => { failed.set(row.id, { at: T.now().toMillis(), why: short(e), story: story || last?.story }); console.error(`[FLASH] ${row.id}: chưa đăng được, sẽ thử lại: ${short(e)}`); };
    if (isPaused()) return fail(new Error(`bot đang tạm dừng đăng cho ${shop.name} (dùng /ig_resume để chạy lại)`));

    const hold = `giữ ${me} ${T.now().toMillis()}`;
    let story, good, out;
    try {
      await book.set(row, { ghi_chu: hold });
      const wait = T.gap(6000); // cho bản kia, nếu có, kịp ghi tên
      ({ good, out } = await check(row));
      if (good.length) story = await I().renderStory(good, until);
      await wait;
      const fresh = await book.find(row.id);
      if (fresh?.trang_thai !== S.APPROVED || fresh.ghi_chu !== hold) return log(`${row.id}: bản bot khác đang lo, thôi`);
      if (!good.length) {
        await book.set(row, { trang_thai: S.SKIPPED, ghi_chu: "hết món" });
        await closeMessage(row, `⚡ Flash sale ${shop.name}: không đăng, vì không còn món nào đúng như bản đã duyệt.`);
        return void (await tell(ch, `⚡ Story flash sale ${slotText(slot)} không đăng, vì không còn món nào đúng như bản đã duyệt:\n${droppedText(out)}`));
      }
      await book.set(row, { trang_thai: S.POSTING }); // ghi TRƯỚC khi đăng
    } catch (e) { return fail(e, story); }

    let mediaId;
    try { mediaId = await publish(story); }
    catch (e) {
      if (e.notPosted) { await retry(() => book.set(row, { trang_thai: S.APPROVED, ghi_chu: "" })); return fail(e, story); }
      await retry(() => book.set(row, { trang_thai: S.UNSURE, ghi_chu: short(e) })).catch(() => {});
      return void (await tell(ch, `⚠️ Mất liên lạc với Instagram đúng lúc đăng flash sale nên bot **không rõ story đã lên chưa**. Mở Instagram xem giúp. Bot sẽ không tự đăng lại.\nLỗi: ${short(e)}`));
    }
    // Từ đây story ĐÃ lên: mọi lỗi phía sau chỉ được báo, không được quay lại bước đăng
    failed.delete(row.id);
    const saved = await retry(() => book.set(row, { trang_thai: S.POSTED, mon: ledger(good), ghi_chu: `story ${mediaId}` })).then(() => true, () => false);
    log(`${row.id}: đã đăng story ${mediaId}`);
    await closeMessage(row, `⚡ Flash sale ${shop.name}: ${row.nguoi_bam} đã duyệt, story đã đăng, ${D.untilText(until)}.`);
    const lines = [`✅ Story flash sale ${shop.name} đã lên Instagram, ${D.untilText(until)}.${leftOut(out)}`];
    if (test) lines.push("Đây là bản đăng thử, không cần sửa gì trong kho.");
    else lines.push(`\n**Cần làm trên kho** để web hiện đúng giá: điền giá sale (cột Y), hết giờ thì xoá đi.\n${priceList(good)}`);
    if (!saved) lines.push(`\n⚠️ Bot chưa ghi được sổ. Sửa giúp tab ${tab} dòng ${row.rowNum}: trạng thái thành "${S.POSTED}".`);
    await tell(ch, lines.join("\n"), out.length ? storyFile(story) : {});
  }
  const priceList = (items) => items.map((x) => `• ${x.skus.join(", ")}: ${D.vnd(x.sale)}`).join("\n");

  /* ===== Soát định kỳ: tới giờ đăng, chưa ai duyệt, đợt hết giờ, đợt đang đăng thì bot tắt ===== */
  async function sweepRow(row) {
    if (busy.has(row.id)) return; // có người vừa bấm nút, để lượt sau
    const now = T.now(), st = row.trang_thai;
    if (st === S.POSTING && !heldByOther(row)) {
      await book.set(row, { trang_thai: S.UNSURE, ghi_chu: "bot khởi động lại giữa lúc đăng" });
      await tell(await channel(row.kenh), "⚠️ Bot khởi động lại đúng lúc đang đăng flash sale nên **không rõ story đã lên chưa**. Mở Instagram xem giúp. Bot sẽ không tự đăng lại.");
    } else if (st === S.POSTED && row.het_luc && now >= untilOf(row)) {
      await book.set(row, { trang_thai: S.ENDED });
      if (test) return;
      const skus = JSON.parse(row.mon).map((x) => x.sku).join(", ");
      await tell(await channel(row.kenh), `⚡ Flash sale ${shop.name} đã hết 24 giờ. Nhớ xoá giá sale (cột Y) trong kho của: ${skus}, kèm những cái cùng mẫu nếu đã điền.`);
    } else if (st === S.APPROVED && now >= slotOf(row) && !heldByOther(row)) {
      busy.add(row.id);
      try { await postDue(row); } finally { busy.delete(row.id); }
    } else if (st === S.WAIT && row.het_luc && now >= slotOf(row)) {
      await book.set(row, { trang_thai: S.SKIPPED, ghi_chu: "tới giờ chưa ai duyệt" });
      await closeMessage(row, `⚡ Flash sale ${shop.name}: tới ${slotText(slotOf(row))} chưa ai duyệt nên không đăng.`);
    } else if (st === S.WAIT && row.het_luc && !row.ghi_chu && now >= slotOf(row).minus({ minutes: REMIND_MIN }) && DateTime.fromISO(row.tao_luc) < slotOf(row).minus({ minutes: REMIND_MIN })) {
      await book.set(row, { ghi_chu: "đã nhắc" });
      await tell(await channel(row.kenh), `⏰ Story flash sale ${slotText(slotOf(row))} chưa ai duyệt. Muốn đăng thì bấm **Duyệt** ở tin xem trước.`, row.tin_nhan ? { reply: { messageReference: row.tin_nhan, failIfNotExists: false } } : {});
    }
  }
  async function sweep() {
    for (const row of await book.all()) await sweepRow(row).catch((e) => console.error(`[FLASH] ${row.id}: ${short(e)}`));
  }
  let sweeping = false;
  const safeSweep = async () => { if (sweeping || busy.size) return; sweeping = true; try { await sweep(); } catch (e) { console.error(`[FLASH] soát định kỳ lỗi: ${short(e)}`); } finally { sweeping = false; } };

  function init() {
    if (!enabled()) return log("tắt (chưa đặt FLASH_SALE_TOKEN)");
    log(`bật: shop ${shop.name}, kênh ${channelId() || "CHƯA CÓ"}`);
    log(`đợt tới: ${slotText(nextSlot(T.now()))}`);
    const loop = () => setTimeout(() => safeSweep().then(loop), waitMs(T.now()));
    safeSweep().then(loop);
  }
  return { init, handle, onButton, receive, sweep: safeSweep, T, book };
}

module.exports = { createFlashSale, PREFIX, PATH: "/flash-sale", S, surelyNotPosted, nextSlot, waitMs, slotText };
