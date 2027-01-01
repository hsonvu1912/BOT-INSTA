/**
 * flash-sale — story FLASH SALE 24 GIỜ của Màu Mè, có người duyệt trước, đăng 18:30 thứ 2, 4, 6 (26/12/2026).
 * Chỉ đăng story, không đăng bài (user chốt 26/12). Sau story chung là mỗi món một video story chạy các ảnh của món (1/1/2027).
 *
 *   báo cáo 11h (thứ 2, 4, 6) → trạm chuyển tin POST /flash-sale → bot dựng tối đa 3 phương án story, gửi vào Discord kèm nút
 *   → có người chọn một phương án (đổi lại được tới 18:30) → bot gửi video từng món để xem trước → 18:30 soát kho lần nữa → đăng story
 *   → lượt soát sau đăng video từng món còn đúng như đã duyệt.
 *
 * NGUYÊN TẮC
 *  - Không ai duyệt trước 18:30 thì không có gì lên Instagram.
 *  - Lúc đăng, món nào đã bán hoặc khác với bản đã duyệt thì bỏ ra, chỉ đăng những món còn đúng.
 *  - Không bao giờ tự đăng lại khi không chắc story đã lên hay chưa: báo người vào xem.
 *  - Không nhắc ai sửa giá trong kho: bán được thì nhân viên tự điền giá (user chốt 27/12).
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
const Vid = () => require("./flash-video");
const I = () => require("./flash-image"); // nạp lúc cần: thư viện vẽ hỏng hay tốn RAM cũng không dính tới việc đăng drop

const COLS = ["id", "tao_luc", "trang_thai", "mon", "kenh", "tin_nhan", "het_luc", "link", "nguoi_bam", "ghi_chu"];
const S = { WAIT: "CHỜ DUYỆT", APPROVED: "ĐÃ DUYỆT", POSTING: "ĐANG ĐĂNG", POSTED: "ĐÃ ĐĂNG", ENDED: "ĐÃ HẾT GIỜ", SKIPPED: "BỎ QUA", REPLACED: "CÓ BẢN MỚI", UNSURE: "KHÔNG RÕ", FAILED: "LỖI" };
const SLOT = { days: [1, 3, 5], hour: 18, minute: 30 }; // thứ 2, 4, 6
const LATE_MIN = 30; // bot tắt hay Instagram lỗi đúng giờ thì còn thử tới 19:00, quá nữa thì thôi
const V = { WAIT: "chờ", POSTING: "đang đăng", DONE: "đã đăng", OFF: "không đăng" }; // video của từng món, nằm trong cột "mon" sau khi story chung đã lên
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
  const videoFailed = new Map(); // id → { at, why }: lần đăng video hỏng gần nhất
  const previews = new Map(); // id → tin Discord chứa video xem trước
  let filming = Promise.resolve(); // dựng video lần lượt, kẻo tốn RAM
  const untilOf = (row) => DateTime.fromISO(row.het_luc, { zone: ZONE });
  const slotOf = (row) => untilOf(row).minus({ hours: 24 });
  const tell = (ch, content, more = {}) => ch.send({ content, allowedMentions: { parse: [] }, ...more }); // chữ lấy từ kho không được gọi tên ai
  const channel = async (id) => { const c = await client.channels.fetch(id || channelId()); if (!c) throw new Error("không mở được kênh Discord"); return c; };

  /* ===== Dựng ảnh ===== */
  /** Soát kho, lấy ảnh. Trả { items, dropped }: món không đăng được nằm ở dropped kèm lý do. */
  const loadStock = () => retry(() => D.loadStock(sheets, stockSheetId));
  async function gather(proposal, stock) {
    const { ok, dropped } = D.matchStock(proposal, stock || (await loadStock()));
    const items = [];
    for (const it of ok) {
      const photos = await retry(() => D.findPhotos(drive, it.skus)), cover = photos[0];
      if (!cover) { dropped.push({ sku: it.sku, title: D.titleOf(it), why: "không có ảnh trên Drive" }); continue; }
      const cut = await posterCut.getCut(cover.id).then((r) => r.body).catch((e) => { log(`không có đường cắt của ${it.sku}, để nguyên ảnh: ${short(e)}`); return null; });
      // Dấu của đúng những gì người duyệt nhìn thấy: chữ, giá, ảnh bìa. Dấu khác đi thì không còn là món đã duyệt.
      const photo = await retry(() => D.download(drive, cover.id));
      const mark = crypto.createHash("sha256").update(JSON.stringify([it.brand, it.name, D.describe(it), it.price, it.was, it.sale, crypto.createHash("sha256").update(photo).digest("hex")])).digest("hex").slice(0, 16);
      const vmark = crypto.createHash("sha256").update(JSON.stringify(photos.map((p) => [p.id, p.md5Checksum]))).digest("hex").slice(0, 16); // dấu của bộ ảnh chạy trong video
      items.push({ ...it, mark, vmark, photos, photo: await I().prepare(photo, cut) });
    }
    return { items, dropped };
  }

  /**
   * Dựng mọi phương án, lần lượt từng cái cho đỡ tốn RAM. Trả [{ no, items, dropped, story }], no đếm từ 1 và giữ nguyên
   * kể cả khi phương án đứng trước đã hết món. Phương án không còn món nào thì story = null.
   */
  async function build(options, until) {
    const stock = await loadStock(), out = [];
    for (const [i, wanted] of options.entries()) {
      const { items, dropped } = await gather(wanted, stock);
      const story = items.length ? await I().renderStory(items, until) : null;
      out.push({ no: i + 1, items: items.map(({ photo, ...x }) => x), dropped, story });
    }
    return out;
  }

  const slim = (items) => items.map(({ sku, was, sale, mark, vmark }) => ({ sku, was, sale, mark, vmark }));
  /** Cột "mon": đang chờ hoặc đã chọn thì { chon, pa: [[món], …] }; đăng xong, hoặc sổ kiểu cũ, thì chỉ là [món] */
  const ledger = (chon, pa) => JSON.stringify({ chon, pa: pa.map(slim) });
  const readMon = (row) => { const m = JSON.parse(row.mon || "[]"); return Array.isArray(m) ? { chon: 1, pa: [m] } : m; };
  const button = (style, label, act, id) => ({ type: 2, style, label, custom_id: `${PREFIX}${act}:${id}` });
  /** nos = số các phương án còn đăng được, chosen = số đang được chọn */
  const buttons = (id, nos, chosen) => [{ type: 1, components: [
    ...nos.filter((n) => n !== chosen).map((n) => button(chosen ? 2 : 3, nos.length === 1 ? "Duyệt" : `${chosen ? "Đổi sang" : "Đăng"} phương án ${n}`, `duyet${n}`, id)),
    button(chosen ? 4 : 2, chosen ? "Không đăng nữa" : "Bỏ qua", "bo", id),
  ] }];
  const buttonsOf = (row) => { const { chon, pa } = readMon(row); return buttons(row.id, pa.map((x, i) => (x.length ? i + 1 : 0)).filter(Boolean), row.trang_thai === S.APPROVED ? chon : 0); };
  const droppedText = (list) => list.map((x) => `• ${x.title || x.sku}: ${x.why}`).join("\n");
  const leftOut = (list) => (list.length ? `\n\nKhông đưa vào story:\n${droppedText(list)}` : "");
  const storyFile = (story) => ({ files: [{ attachment: story, name: "story.jpg" }] });
  const quote = (s) => s.split("\n").map((l) => `> ${l}`).join("\n");
  const fit = (top, info, tail) => { const room = 1990 - top.length - tail.length - 1; return `${top}\n${info.length > room ? `${info.slice(0, room - 1)}…` : info}${tail}`.slice(0, 2000); };

  /** Tin xem trước, chờ người chọn */
  async function waitCard(id, slot, built) {
    const live = built.filter((o) => o.story), many = live.length > 1, at = `**${slotText(slot)}**`;
    const top = many
      ? `⚡ **Flash sale ${shop.name}: chọn 1 trong ${live.length} phương án**\nBấm phương án nào thì bot tự đăng story đó lúc ${at}, tiếp theo là video từng món. Tới giờ đó chưa ai chọn thì không đăng.\n`
      : `⚡ **Flash sale ${shop.name}: chờ duyệt**\nBấm **Duyệt** thì bot tự đăng story này lúc ${at}, tiếp theo là video từng món. Tới giờ đó chưa ai duyệt thì không đăng.\n\nThông tin món, để trả lời khách:`;
    const info = many ? live.map((o) => `**Phương án ${o.no}**\n${quote(D.briefOf(o.items))}`).join("\n") : quote(D.infoOf(live[0].items));
    return { content: fit(top, info, leftOut(built.flatMap((o) => o.dropped))), components: buttons(id, live.map((o) => o.no)), allowedMentions: { parse: [] }, ...storyFile(many ? await I().renderSheet(live) : live[0].story) };
  }
  /** Tin sau khi đã chọn: giữ nguyên ảnh xem trước để còn đổi ý */
  function approvedCard(row, slot, items, dropped, by) {
    const { chon, pa } = readMon(row), many = pa.filter((x) => x.length).length > 1;
    const head = many ? `⚡ **Flash sale ${shop.name}: ${by} đã chọn phương án ${chon}**\nBot tự đăng phương án ${chon} lúc **${slotText(slot)}**. Trước giờ đó vẫn đổi được.`
      : `⚡ **Flash sale ${shop.name}: ${by} đã duyệt**\nBot tự đăng story này lúc **${slotText(slot)}**.`;
    return { content: fit(`${head}\n\nThông tin món, để trả lời khách:`, quote(D.infoOf(items)), `${leftOut(dropped)}\n\nVideo từng món bot gửi ngay bên dưới.`), components: buttonsOf(row), allowedMentions: { parse: [] } };
  }

  async function closeMessage(row, note) {
    if (!row.tin_nhan) return;
    try { const m = await (await channel(row.kenh)).messages.fetch(row.tin_nhan); await m.edit({ content: note, components: [], allowedMentions: { parse: [] } }); }
    catch (e) { log(`không sửa được tin cũ: ${short(e)}`); }
  }

  /** Tin nhắc "chưa ai duyệt": mã tin nằm ở ghi_chu. Có người chọn hay bỏ rồi thì gỡ, kẻo đọc lại tưởng chưa duyệt. */
  const reminderOf = (note) => (/^đã nhắc (\S+)$/.exec(note) || [])[1];
  async function dropReminder(channelOf, id) {
    if (!id) return;
    try { await (await (await channel(channelOf)).messages.fetch(id)).delete(); } catch (e) { log(`không gỡ được tin nhắc: ${short(e)}`); }
  }

  /* ===== Nhận đề xuất ===== */
  async function receive({ id, text }) {
    const options = D.parseOptions(text);
    if (!options.length) return log(`${id}: không có món Màu Mè nào trong đề xuất`);
    const rows = await retry(() => book.all());
    if (rows.some((r) => r.id === id)) return log(`${id}: đã nhận rồi`);
    const slot = nextSlot(T.now()), until = slot.plus({ hours: 24 });
    const taken = rows.find((r) => [S.APPROVED, S.POSTING, S.POSTED, S.UNSURE].includes(r.trang_thai) && r.het_luc && +untilOf(r) === +until);
    if (taken) return log(`${id}: bỏ, đợt ${slotText(slot)} đã có ${taken.id} (${taken.trang_thai})`);

    const ch = await channel();
    let built, preview;
    try {
      built = await build(options, until);
      if (!built.some((o) => o.story)) return void (await tell(ch, `⚡ Flash sale ${shop.name}: hôm nay không món nào đăng được.\n${droppedText(built.flatMap((o) => o.dropped))}`.slice(0, 2000)));
      preview = await waitCard(id, slot, built);
    } catch (e) {
      console.error(`[FLASH] dựng ảnh lỗi: ${short(e)}`);
      return void (await tell(ch, `⚡ Flash sale ${shop.name}: chưa dựng được ảnh, chưa đăng gì. Lỗi: ${short(e)}`).catch(() => {}));
    }
    // Đề xuất cũ chưa ai bấm thì khép lại, tránh hai tin cùng còn nút
    for (const r of rows.filter((x) => x.trang_thai === S.WAIT)) { await dropReminder(r.kenh, reminderOf(r.ghi_chu)); await book.set(r, { trang_thai: S.REPLACED }); await closeMessage(r, "⚡ Đề xuất này đã thay bằng bản mới hơn, chưa đăng gì."); }
    await book.add({ id, tao_luc: T.now().toISO(), trang_thai: S.WAIT, mon: ledger(0, built.map((o) => o.items)), kenh: ch.id || channelId(), het_luc: until.toISO() });
    try {
      const m = await ch.send(preview);
      const row = await book.find(id); if (row) await book.set(row, { tin_nhan: m.id });
      log(`${id}: đã gửi xem trước ${built.filter((o) => o.story).length} phương án, hẹn ${slotText(slot)}`);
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
    const m = /^flash:(duyet|bo)(\d?):(.+)$/.exec(interaction.customId || "");
    if (!m) return;
    const [, act, num, id] = m, no = Number(num) || 1; // nút kiểu cũ không có số: phương án 1
    // Discord chỉ nhận MỘT lần trả lời cho mỗi lượt bấm: hai bản bot cùng chạy lúc cập nhật thì bản chậm dừng ở đây
    // Giữ chỗ và lấy giờ bấm TRƯỚC khi chờ Discord: bấm trước 18:30 là tính, kể cả khi bot soát sổ đúng lúc đó
    const pressedAt = T.now(), other = busy.size > 0;
    if (!other) busy.add(id);
    try { await interaction.deferUpdate(); } catch { if (!other) busy.delete(id); return; }
    const say = (content) => interaction.followUp({ content, allowedMentions: { parse: [] } }).catch((e) => log(`không gửi được tin: ${short(e)}`));
    const edit = (o) => interaction.editReply({ allowedMentions: { parse: [] }, ...o }).catch((e) => log(`không sửa được tin: ${short(e)}`));
    if (other) return say("Bot đang xử lý một đợt flash sale, đợi chút rồi bấm lại.");
    const by = interaction.user?.displayName || interaction.user?.username || "ai đó";
    let row;
    try {
      row = await book.find(id);
      if (row && interaction.channelId !== row.kenh) return await say("Chỉ duyệt được trong kênh mà bot đã gửi bản xem trước.");
      if (!row) return await say("Không tìm thấy đề xuất này trong sổ, chưa đăng gì.");
      const reminder = reminderOf(row.ghi_chu);
      if (act === "bo" && [S.WAIT, S.APPROVED].includes(row.trang_thai)) {
        await book.set(row, { trang_thai: S.SKIPPED, nguoi_bam: by, ghi_chu: "" });
        await dropReminder(row.kenh, reminder);
        await dropPreview(id);
        return await edit({ content: `⚡ Flash sale ${shop.name}: ${by} đã bỏ qua, không đăng gì.`, components: [] });
      }
      if (![S.WAIT, S.APPROVED].includes(row.trang_thai)) { await edit({ components: [] }); return await say(`Đề xuất này đang ở trạng thái "${row.trang_thai}".`); }
      const { chon, pa } = readMon(row);
      if (!pa[no - 1]?.length) return await say(`Không có phương án ${no} trong đề xuất này.`);
      if (row.trang_thai === S.APPROVED && chon === no) return await say(pa.length > 1 ? `Phương án ${no} đang được chọn rồi.` : `Đề xuất này đang ở trạng thái "${row.trang_thai}".`);
      if (pressedAt >= slotOf(row)) return await say(`Đã qua giờ đăng ${slotText(slotOf(row))} nên đợt này không đăng nữa.`);
      await edit({ components: [] });
      await approve(row, no, by, { say, show: (o) => interaction.editReply(o) });
      if (row.trang_thai !== S.WAIT) await dropReminder(row.kenh, reminder);
    } catch (e) {
      console.error(`[FLASH] ${id}: ${short(e)}`);
      if ([S.WAIT, S.APPROVED].includes(row?.trang_thai)) await edit({ components: buttonsOf(row) });
      await say(`❌ Bot chưa làm được, chưa có gì thay đổi. Lỗi: ${short(e)}\nBấm lại để thử lần nữa.`);
    } finally { busy.delete(id); }
  }

  /** So phương án đã chọn với sổ: món còn đúng như bản đã xem nằm ở good, món đã bán hoặc vừa đổi nằm ở out kèm lý do */
  async function check(row, no) {
    const { chon, pa } = readMon(row), wanted = pa[(no || chon) - 1], { items, dropped } = await gather(wanted);
    const good = items.filter((x) => wanted.some((w) => w.mark === x.mark));
    return { items, dropped, good, out: [...dropped, ...items.filter((x) => !good.includes(x)).map((x) => ({ sku: x.sku, title: D.titleOf(x), why: "giá, thông tin hoặc ảnh vừa đổi" }))] };
  }

  async function approve(row, no, by, { say, show }) {
    const slot = slotOf(row), { pa } = readMon(row), { items, dropped, out } = await check(row, no);
    if (out.length) { // khác với bản đã xem ⇒ dựng lại cả bộ, phải xem lại
      const built = await build(pa, untilOf(row));
      if (!built.some((o) => o.story)) {
        await book.set(row, { trang_thai: S.SKIPPED, nguoi_bam: by, ghi_chu: "hết món" });
        return say(`Không còn món nào đăng được nên đợt này bỏ:\n${droppedText(built.flatMap((o) => o.dropped))}`.slice(0, 2000));
      }
      // Hiện bản mới TRƯỚC, ghi sổ SAU: Discord hỏng thì sổ vẫn giữ dấu cũ, lần bấm sau vẫn phải xem lại
      await show({ ...(await waitCard(row.id, slot, built)), attachments: [] });
      await book.set(row, { trang_thai: S.WAIT, mon: ledger(0, built.map((o) => o.items)) });
      await dropPreview(row.id);
      return say(`Chưa duyệt, vì có món vừa thay đổi:\n${droppedText(out)}\nBản mới ở trên, xem rồi bấm chọn lại.`);
    }
    for (const x of pa[no - 1]) x.vmark = items.find((y) => y.mark === x.mark)?.vmark; // video dựng từ bộ ảnh lúc này
    await book.set(row, { trang_thai: S.APPROVED, mon: ledger(no, pa), nguoi_bam: by, ghi_chu: "" });
    log(`${row.id}: ${by} đã chọn phương án ${no}, hẹn ${slotText(slot)}`);
    await show(approvedCard(row, slot, items, dropped, by)).catch((e) => { log(`không sửa được tin: ${short(e)}`); return say(`✅ Đã duyệt${pa.length > 1 ? ` phương án ${no}` : ""}. Bot tự đăng story lúc ${slotText(slot)}.`); });
    await dropPreview(row.id);
    const wanted = items.map(({ photo, ...x }) => x);
    filming = filming.then(() => preview(row.id, no, wanted)).catch((e) => console.error(`[FLASH] ${row.id}: video xem trước lỗi: ${short(e)}`));
  }

  /* ===== Video từng món ===== */
  const film = (it, until) => Vid().renderVideo(it, it.photos, until, (p) => retry(() => D.download(drive, p.id)));
  async function dropPreview(id) {
    const m = previews.get(id); previews.delete(id);
    if (m) await m.delete().catch((e) => log(`không gỡ được video cũ: ${short(e)}`));
  }
  /** Gửi video của phương án vừa chọn. Đổi ý giữa chừng thì thôi, lựa chọn mới có lượt dựng riêng. */
  async function preview(id, no, items) {
    const current = async () => { const row = await book.find(id); return row?.trang_thai === S.APPROVED && readMon(row).chon === no ? row : null; };
    const files = [], bad = [];
    for (const [i, it] of items.entries()) {
      const row = await current(); if (!row) return;
      try { files.push({ attachment: await film(it, untilOf(row)), name: `video-${i + 1}.mp4` }); }
      catch (e) { log(`${id}: chưa dựng được video ${it.sku}: ${short(e)}`); bad.push({ sku: it.sku, title: D.titleOf(it), why: short(e) }); }
    }
    const row = await current(); if (!row) return;
    const many = readMon(row).pa.filter((x) => x.length).length > 1;
    const text = [files.length && `🎬 Video từng món${many ? ` của phương án ${no}` : ""}, bot tự đăng ngay sau story lúc **${slotText(slotOf(row))}**. Không ưng thì bấm **Không đăng nữa** ở tin trên.`, bad.length && `Chưa dựng được video, tới giờ bot thử lại:\n${droppedText(bad)}`].filter(Boolean).join("\n\n");
    const m = await tell(await channel(row.kenh), text.slice(0, 2000), { files });
    if (await current()) { await dropPreview(id); previews.set(id, m); } else await m.delete().catch(() => {});
  }

  const videosDue = (row) => readMon(row).pa[0]?.some((x) => [V.WAIT, V.POSTING].includes(x.video));

  /**
   * Đăng video từng món, chạy ở lượt soát SAU khi story chung đã lên nên không bao giờ dính tới nó. Mỗi món ghi sổ trước khi
   * đăng: bot tắt giữa chừng thì món đó báo người xem, không đăng lại; các món còn lại đăng tiếp.
   */
  async function postVideos(row) {
    const last = videoFailed.get(row.id), until = untilOf(row), late = T.now() > slotOf(row).plus({ minutes: LATE_MIN });
    if (!late && last && T.now().toMillis() - last.at < TRY_GAP_MIN * 60000) return;
    const hold = `giữ ${me} ${T.now().toMillis()}`;
    await book.set(row, { ghi_chu: hold }); await T.gap(6000);
    const fresh = await book.find(row.id);
    if (fresh?.trang_thai !== S.POSTED || fresh.ghi_chu !== hold) return log(`${row.id}: bản bot khác đang lo video, thôi`);
    const mon = JSON.parse(fresh.mon), ch = await channel(row.kenh);
    const mark = async (x, video) => { const old = x.video; x.video = video; try { await book.set(row, { mon: JSON.stringify(mon) }); } catch (e) { x.video = old; throw e; } };
    const out = [], unsure = [];
    let error = null;

    for (const x of mon.filter((m) => m.video === V.POSTING)) { await mark(x, V.OFF); unsure.push({ sku: x.sku, why: "bot khởi động lại giữa lúc đăng" }); }
    const todo = mon.filter((m) => m.video === V.WAIT);
    if (late) for (const x of todo) { await mark(x, V.OFF); out.push({ sku: x.sku, why: last?.why || "bot không chạy lúc tới giờ" }); }
    else if (todo.length) try {
      if (isPaused()) throw new Error(`bot đang tạm dừng đăng cho ${shop.name}`);
      const { items, dropped } = await gather(todo.map(({ sku, was, sale }) => ({ sku, was, sale })));
      for (const x of todo) {
        const it = items.find((y) => y.mark === x.mark);
        if (!it || it.vmark !== x.vmark) { await mark(x, V.OFF); out.push(dropped.find((d) => d.sku === x.sku) || { sku: x.sku, title: it && D.titleOf(it), why: "giá, thông tin hoặc ảnh vừa đổi" }); continue; }
        try {
          const video = await film(it, until);
          await mark(x, V.POSTING); // ghi TRƯỚC khi đăng
          const id = await publish(video, true);
          await retry(() => mark(x, V.DONE)).catch((e) => log(`${row.id}: không ghi được sổ video ${x.sku}: ${short(e)}`));
          log(`${row.id}: đã đăng video ${x.sku} ${id}`);
        } catch (e) {
          if (x.video === V.POSTING && !e.notPosted) { await retry(() => mark(x, V.OFF)).catch(() => {}); unsure.push({ sku: x.sku, title: D.titleOf(it), why: short(e) }); continue; }
          if (x.video === V.POSTING) await retry(() => mark(x, V.WAIT));
          error = e; console.error(`[FLASH] ${row.id}: chưa đăng được video ${x.sku}, sẽ thử lại: ${short(e)}`);
        }
      }
    } catch (e) { error = e; console.error(`[FLASH] ${row.id}: chưa đăng được video, sẽ thử lại: ${short(e)}`); }

    if (error) videoFailed.set(row.id, { at: T.now().toMillis(), why: short(error) });
    await book.set(row, { ghi_chu: "" });
    const left = mon.some((x) => x.video === V.WAIT), done = mon.filter((x) => x.video === V.DONE).length;
    const lines = [];
    if (!left) { videoFailed.delete(row.id); if (done) lines.push(`✅ Đã đăng ${done} video story từng món.`); }
    if (out.length) lines.push(`⚠️ Video không đăng:\n${droppedText(out)}`);
    if (unsure.length) lines.push(`⚠️ **Không rõ video đã lên chưa**, mở Instagram xem giúp. Bot sẽ không tự đăng lại:\n${droppedText(unsure)}`);
    if (lines.length) await tell(ch, lines.join("\n\n").slice(0, 2000));
  }

  /* ===== Đăng ===== */
  async function upload(buf) {
    const id = `nen-${crypto.createHash("sha256").update(buf).digest("hex").slice(0, 32)}`; // cùng đường phục vụ với ảnh đổi nền
    await store.write("render", id, buf);
    return driveDirectDownloadUrl(id);
  }
  async function publish(buf, isVideo = false) {
    const who = { igUserId: shop.igUserId, pageToken: shop.pageToken };
    let creationId;
    try { creationId = await igCreateMediaContainerWithRetry({ ...who, [isVideo ? "videoUrl" : "imageUrl"]: await upload(buf), mediaType: "STORIES" }); await waitUntilFinished({ creationId, isVideo }); }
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
    const { chon, pa } = readMon(row), which = pa.filter((x) => x.length).length > 1 ? ` phương án ${chon}` : "";
    const mon = slim(good).map((x) => { const vmark = (pa[chon - 1] || []).find((p) => p.mark === x.mark)?.vmark; return vmark ? { ...x, vmark, video: V.WAIT } : x; }); // dấu bộ ảnh lúc DUYỆT, không phải lúc này
    const saved = await retry(() => book.set(row, { trang_thai: S.POSTED, mon: JSON.stringify(mon), ghi_chu: `story ${mediaId}` })).then(() => true, () => false);
    log(`${row.id}: đã đăng story ${mediaId}`);
    await closeMessage(row, `⚡ Flash sale ${shop.name}: ${row.nguoi_bam} đã duyệt${which}, story đã đăng, ${D.untilText(until)}.`);
    const lines = [`✅ Story flash sale ${shop.name} đã lên Instagram, ${D.untilText(until)}.${leftOut(out)}`];
    if (test) lines.push("Đây là bản đăng thử.");
    if (!saved) lines.push(`\n⚠️ Bot chưa ghi được sổ. Sửa giúp tab ${tab} dòng ${row.rowNum}: trạng thái thành "${S.POSTED}".`);
    await tell(ch, lines.join("\n"), out.length ? storyFile(story) : {});
  }

  /* ===== Soát định kỳ: tới giờ đăng, chưa ai duyệt, đợt hết giờ, đợt đang đăng thì bot tắt ===== */
  async function sweepRow(seen) {
    if (busy.has(seen.id)) return; // có người vừa bấm nút, để lượt sau
    let row = seen;
    if ([S.WAIT, S.APPROVED].includes(seen.trang_thai)) { // sổ có thể đã cũ vài giây: có người vừa chọn thì phải theo lựa chọn mới
      row = await book.find(seen.id);
      if (!row || busy.has(row.id)) return;
    }
    const now = T.now(), st = row.trang_thai;
    if (st === S.POSTING && !heldByOther(row)) {
      await book.set(row, { trang_thai: S.UNSURE, ghi_chu: "bot khởi động lại giữa lúc đăng" });
      await tell(await channel(row.kenh), "⚠️ Bot khởi động lại đúng lúc đang đăng flash sale nên **không rõ story đã lên chưa**. Mở Instagram xem giúp. Bot sẽ không tự đăng lại.");
    } else if (st === S.POSTED && videosDue(row) && !heldByOther(row)) {
      busy.add(row.id);
      try { await postVideos(row); } finally { busy.delete(row.id); }
    } else if (st === S.POSTED && row.het_luc && now >= untilOf(row)) {
      await book.set(row, { trang_thai: S.ENDED }); // chỉ khép sổ, không nhắn gì
    } else if (st === S.APPROVED && now >= slotOf(row) && !heldByOther(row)) {
      busy.add(row.id);
      try { await postDue(row); } finally { busy.delete(row.id); }
    } else if (st === S.WAIT && row.het_luc && now >= slotOf(row)) {
      const reminder = reminderOf(row.ghi_chu);
      await book.set(row, { trang_thai: S.SKIPPED, ghi_chu: "tới giờ chưa ai duyệt" });
      await dropReminder(row.kenh, reminder);
      await closeMessage(row, `⚡ Flash sale ${shop.name}: tới ${slotText(slotOf(row))} chưa ai duyệt nên không đăng.`);
    } else if (st === S.WAIT && row.het_luc && !row.ghi_chu && now >= slotOf(row).minus({ minutes: REMIND_MIN }) && DateTime.fromISO(row.tao_luc) < slotOf(row).minus({ minutes: REMIND_MIN })) {
      await book.set(row, { ghi_chu: "đã nhắc" });
      const m = await tell(await channel(row.kenh), `⏰ Story flash sale ${slotText(slotOf(row))} chưa ai duyệt. Muốn đăng thì bấm chọn ở tin xem trước.`, row.tin_nhan ? { reply: { messageReference: row.tin_nhan, failIfNotExists: false } } : {});
      const fresh = await book.find(row.id); // trong lúc gửi có thể có người vừa chọn
      if (fresh?.trang_thai === S.WAIT && !busy.has(row.id)) await book.set(fresh, { ghi_chu: `đã nhắc ${m.id}` });
      else await dropReminder(row.kenh, m.id);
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
  return { init, handle, onButton, receive, sweep: safeSweep, filmed: () => filming, T, book };
}

module.exports = { createFlashSale, PREFIX, PATH: "/flash-sale", S, surelyNotPosted, nextSlot, waitMs, slotText };
