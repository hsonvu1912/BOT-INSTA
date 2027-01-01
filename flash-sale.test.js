/**
 * Thử flash sale không cần mạng: Discord, Instagram, Google Sheets, Drive đều là đồ giả.
 * Chạy: node flash-sale.test.js   (phần vẽ ảnh thật được thay bằng ảnh giả để chạy nhanh)
 */
const path = require("path"), assert = require("assert"), { Readable } = require("stream");
const { DateTime } = require("luxon");
process.env.FLASH_SALE_TOKEN = "ma-thu"; process.env.FLASH_SALE_CHANNEL_ID = "kenh1";

const src = (f) => path.join(__dirname, "src", f);
const fake = (f, exports) => { const id = require.resolve(src(f)); require.cache[id] = { id, filename: id, loaded: true, exports }; };
const ig = { calls: [], fail: {} };
const igErr = (status, code) => Object.assign(new Error("ig"), status ? { response: { status, data: { error: { code, message: `lỗi ${code}` } } } } : {});
fake("ig.js", {
  igCreateMediaContainerWithRetry: async (p) => { const kind = p.videoUrl ? `VIDEO-${p.mediaType}` : p.mediaType || "POST"; ig.calls.push(["tao", kind, p]); if (ig.fail[`tao-${kind}`]) throw ig.fail[`tao-${kind}`]; return `c-${kind}`; },
  waitUntilFinished: async () => {},
  igPublishWithRetry: async ({ creationId }) => { ig.calls.push(["dang", creationId]); if (ig.wait) await ig.wait; if (ig.fail[`dang-${creationId}`]) throw ig.fail[`dang-${creationId}`]; return "m1"; },
});
fake("poster-cut.js", { getCut: async () => { throw new Error("không có"); } });
fake("render-store.js", { write: async () => {} });
fake("drive.js", { driveDirectDownloadUrl: (id) => `https://ig-media/${id}` });
const phim = { fail: null, n: 0 };
fake("flash-video.js", { renderVideo: async (it, photos, until, load) => { if (phim.fail?.(it)) throw new Error("ffmpeg hỏng"); phim.n++; for (const p of photos) await load(p); return Buffer.from(`video:${it.sku}:${photos.map((p) => p.id)}`); } });
let renders = 0;
fake("flash-image.js", { prepare: async () => ({ ratio: 1.25, span: [0, 1] }), renderStory: async (i, u) => Buffer.from(`story${++renders}${u.toISO()}`), renderSheet: async (l) => Buffer.from(`sheet:${l.map((o) => o.no).join(",")}`) });
const { createFlashSale, S, surelyNotPosted, nextSlot, waitMs, slotText } = require("./src/flash-sale");
const D = require("./src/flash-data");

const HEAD = ["Ngày", "", "Tình trạng", "", "Mô tả", "THƯƠNG HIỆU", "TÊN SẢN PHẨM"];
const kho = (sku, stock, brand, name, price, extra = {}) => { const r = Array(25).fill(""); r[24] = extra.sale || ""; r[2] = stock; r[5] = brand; r[6] = name; r[7] = extra.size || "d267mm"; r[8] = "Đĩa"; r[9] = extra.cond || "Như ảnh"; r[10] = "Gốm"; r[11] = sku; r[23] = price; return r; };
const TEXT = "**Virgil Abloh x Prospect Life Itself 2021**\n~~1.000.000đ~~ → **650.000đ** (giảm 35%)\nNằm kho 260 ngày · VIĐĨ09042601\n\n**Ikea Fryebo - 2014**\n~~800.000đ~~ → **520.000đ** (giảm 35%)\nNằm kho 226 ngày · IKĐÈ14052602\n\n**Áo thun** (Burger)\n~~900.000đ~~ → **500.000đ** (giảm 44%)\nNằm kho 200 ngày · BG1";

/** Bot không được nhắc ai sửa giá trong kho (user chốt 27/12) */
const khongNhacGia = (w) => { for (const m of w.sent) assert.ok(!/cột Y|giá sale|trên kho|trong kho/.test(m.content), m.content); };

function world() {
  ig.calls.length = 0; ig.fail = {}; ig.wait = null; phim.fail = null;
  const w = { stock: [kho("VIĐĨ09042601", "Còn hàng", "Virgil Abloh x Prospect", "Life Itself 2021", "1.000.000"), kho("IKĐÈ14052602", "Còn hàng", "Ikea", "Fryebo 2014", "800.000")], tab: null, sent: [], video: [], them: [], noPhoto: new Set() };
  const colOf = (a) => a.charCodeAt(0) - 65;
  const sheets = { spreadsheets: {
    get: async ({ spreadsheetId }) => ({ data: { sheets: (spreadsheetId === "KHO" ? ["THÁNG 12/2026", "TỔNG"] : ["QUEUE", ...(w.tab ? [w.test ? "FLASH_SALE_TEST" : "FLASH_SALE"] : [])]).map((title) => ({ properties: { title } })) } }),
    batchUpdate: async ({ requestBody }) => { w.tab = []; w.tabName = requestBody.requests[0].addSheet.properties.title; },
    values: {
      batchGet: async ({ ranges }) => { assert.deepEqual(ranges, ["'THÁNG 12/2026'!A:Y"]); return { data: { valueRanges: [{ values: [HEAD, ...w.stock] }] } }; },
      get: async () => ({ data: { values: w.tab.map((r) => [...r]) } }),
      update: async ({ requestBody }) => { w.tab[0] = requestBody.values[0]; },
      append: async ({ requestBody }) => { w.tab.push([...requestBody.values[0]]); },
      batchUpdate: async ({ requestBody }) => { if (w.sheetDown) throw new Error("sheet 503"); for (const d of requestBody.data) { const m = /!([A-Z])(\d+)$/.exec(d.range); w.tab[m[2] - 1][colOf(m[1])] = d.values[0][0]; } },
    },
  } };
  const drive = { files: {
    list: async ({ q }) => { const m = /name='([^']+)'/.exec(q); return { data: { files: m ? (w.noPhoto.has(m[1]) ? [] : [{ id: `f-${m[1]}`, name: m[1] }]) : [{ id: "v", name: "0.mp4" }, { id: "p10", name: "10.jpg" }, { id: "p2", name: "2.jpg" }, ...w.them] } }; },
    get: async ({ fileId }) => { w.cover = fileId; return { data: new Uint8Array([w.anh || 1]).buffer }; },
  } };
  const msg = (o) => { const m = { id: `t${w.sent.length + 1}`, ...(typeof o === "string" ? { content: o } : o), edit: async (p) => Object.assign(m, p), delete: async () => { m.deleted = true; } }; (/^(🎬|Chưa dựng được video)/.test(m.content) ? w.video : w.sent).push(m); return m; }; // tin video xem trước để riêng
  const channel = { id: "kenh1", send: async (o) => msg(o), messages: { fetch: async (id) => w.sent.find((m) => m.id === id) } };
  w.paused = false;
  w.make = (me) => { const f = createFlashSale({ client: { channels: { fetch: async () => channel } }, sheets, drive, queueSheetId: "Q", stockSheetId: "KHO", shop: { name: "MAUME", igUserId: "u", pageToken: "t" }, isPaused: () => w.paused, test: w.test, ...(me ? { me } : {}) }); f.T.now = () => w.now; f.T.gap = async () => { await w.onGap?.(); }; return f; };
  w.now = DateTime.fromISO("2026-12-28T11:12", { zone: "Asia/Ho_Chi_Minh" }); w.f = w.make();
  w.state = (i = 1) => w.tab?.[i]?.[2];
  w.press = async (act, id, f = w.f) => {
    const said = [], m = w.sent.find((x) => x.components?.length) || w.sent[0];
    let acked = false;
    await f.onButton({ customId: `flash:${act}:${id}`, channelId: w.from || "kenh1", user: { username: "son" }, deferUpdate: async () => { if (acked) throw new Error("đã nhận"); acked = true; }, editReply: async (p) => { if (w.noEdit && p.files) throw new Error("discord 500"); Object.assign(m, p); }, followUp: async (o) => said.push(o.content) });
    return said.join("\n");
  };
  w.at = (t, day = 28) => { const [hour, minute] = t.split(":").map(Number); w.now = w.now.set({ day, hour, minute }); };
  w.last = () => w.sent[w.sent.length - 1];
  /** Nhận đề xuất, duyệt, rồi nhảy tới giờ đăng */
  w.ready = async () => { await w.f.receive({ id: "a1", text: TEXT }); await w.press("duyet", "a1"); w.at("18:30"); };
  return w;
}
const dang = (id) => ig.calls.filter((c) => c[0] === "dang" && (c[1] === "c-VIDEO-STORIES") === id).map((c) => c[1]);
const posted = () => dang(false), postedVideos = () => dang(true);
const tests = [];
const test = (n, fn) => tests.push([n, fn]);

test("đọc đề xuất: đúng mã, đúng giá, bỏ món Burger, bỏ chữ lạ", () => {
  assert.deepEqual(D.parseProposal(TEXT), [{ sku: "VIĐĨ09042601", was: 1000000, sale: 650000 }, { sku: "IKĐÈ14052602", was: 800000, sale: 520000 }]);
  assert.deepEqual(D.parseProposal("**X**\n~~100.000đ~~ → **200.000đ** (giảm)\nghi chú · M1"), []);
  assert.deepEqual(D.parseProposal("Hôm nay không có món nào."), []);
});
test("giờ đăng: luôn 18:30 thứ 2, 4, 6; bot dậy đúng giờ, trong khung giờ đăng thì soát mỗi phút", () => {
  const t = (x) => DateTime.fromISO(x, { zone: "Asia/Ho_Chi_Minh" }), go = (x) => slotText(nextSlot(t(x)));
  assert.equal(go("2026-12-28T11:12"), "18:30 thứ 2, 28/12"); assert.equal(go("2026-12-28T18:30"), "18:30 thứ 4, 30/12"); assert.equal(go("2026-12-29T09:00"), "18:30 thứ 4, 30/12");
  assert.equal(go("2026-12-31T09:00"), "18:30 thứ 6, 1/1"); assert.equal(go("2027-01-01T19:00"), "18:30 thứ 2, 4/1"); assert.equal(go("2026-12-26T13:00"), "18:30 thứ 2, 28/12");
  assert.equal(waitMs(t("2026-12-28T11:12")), 600000); assert.equal(waitMs(t("2026-12-28T18:28")), 121000); assert.equal(waitMs(t("2026-12-28T18:30:01")), 60000); assert.equal(waitMs(t("2026-12-28T19:01")), 60000); assert.equal(waitMs(t("2026-12-28T19:05")), 600000); assert.equal(waitMs(t("2026-12-29T18:30")), 600000);
});
test("gửi xem trước kèm hai nút và giờ hẹn, chưa đăng gì, ảnh bìa là ảnh jpg đầu tiên", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT });
  assert.equal(w.state(), S.WAIT); assert.equal(w.sent.length, 1); assert.equal(w.cover, "p2"); assert.deepEqual(posted(), []);
  assert.deepEqual(w.sent[0].components[0].components.map((b) => b.label), ["Duyệt", "Bỏ qua"]); assert.deepEqual(w.sent[0].files.map((f) => f.name), ["story.jpg"]);
  assert.ok(w.sent[0].content.includes("18:30 thứ 2, 28/12")); assert.ok(String(w.sent[0].files[0].attachment).includes("2026-12-29T18:30"));
  assert.ok(w.sent[0].content.length <= 2000 && w.sent[0].content.includes("Virgil Abloh x Prospect Life Itself 2021: 650.000đ (giá gốc 1.000.000đ)"));
  await w.f.receive({ id: "a1", text: TEXT }); assert.equal(w.sent.length, 1);
});
test("duyệt xong chưa đăng ngay, đúng 18:30 mới đăng: chỉ story, một lần", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); w.at("14:00"); await w.press("duyet", "a1");
  assert.equal(w.state(), S.APPROVED); assert.ok(w.sent[0].content.includes("son đã duyệt")); assert.deepEqual(w.sent[0].components[0].components.map((b) => b.label), ["Không đăng nữa"]);
  w.at("18:29"); await w.f.sweep(); assert.deepEqual(ig.calls, []);
  w.at("18:30"); await w.f.sweep();
  assert.deepEqual(ig.calls.map((c) => c[1]), ["STORIES", "c-STORIES"]); assert.ok(!ig.calls[0][2].caption); assert.equal(w.state(), S.POSTED); assert.equal(w.tab[1][9], "story m1");
  assert.ok(w.last().content.includes("đã lên Instagram, đến 18:30 ngày 29/12")); khongNhacGia(w); assert.deepEqual(w.sent[0].components, []); assert.ok(w.sent[0].content.includes("story đã đăng"));
  w.at("18:31"); await w.f.sweep(); await w.make().sweep(); assert.equal(posted().length, 1); assert.ok((await w.press("duyet", "a1")).includes("ĐÃ ĐĂNG")); assert.equal(posted().length, 1);
});
test("chưa ai duyệt: nhắc một lần trước một tiếng, tới giờ thì khép lại, không đăng", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); w.at("17:20"); await w.f.sweep(); assert.equal(w.sent.length, 1);
  w.at("17:35"); await w.f.sweep(); await w.f.sweep(); assert.equal(w.sent.length, 2); assert.ok(w.sent[1].content.includes("chưa ai duyệt")); assert.equal(w.sent[1].reply.messageReference, "t1");
  w.at("18:30"); await w.f.sweep(); assert.equal(w.state(), S.SKIPPED); assert.deepEqual(w.sent[0].components, []); assert.deepEqual(posted(), []);
  w.at("18:40"); assert.ok((await w.press("duyet", "a1")).includes("BỎ QUA")); await w.f.sweep(); assert.deepEqual(posted(), []);
});
test("nhắc xong vẫn duyệt được; duyệt sau 18:30 thì không nhận", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); w.at("17:40"); await w.f.sweep(); await w.press("duyet", "a1"); w.at("18:30"); await w.f.sweep(); assert.equal(posted().length, 1);
  const v = world(); await v.f.receive({ id: "a1", text: TEXT }); v.at("18:31"); assert.ok((await v.press("duyet", "a1")).includes("Đã qua giờ")); assert.equal(v.state(), S.WAIT); await v.f.sweep(); assert.deepEqual(posted(), []);
});
test("Bỏ qua, hoặc duyệt rồi đổi ý: không đăng", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); await w.press("bo", "a1"); assert.equal(w.state(), S.SKIPPED); w.at("18:30"); await w.f.sweep(); assert.deepEqual(posted(), []);
  const v = world(); await v.f.receive({ id: "a1", text: TEXT }); await v.press("duyet", "a1"); await v.press("bo", "a1"); assert.equal(v.state(), S.SKIPPED); v.at("18:30"); await v.f.sweep(); assert.deepEqual(posted(), []);
});
test("lúc duyệt có món vừa bán, đổi giá, đổi chữ, đổi ảnh: đưa bản mới, phải duyệt lại", async () => {
  for (const doi of [(w) => (w.stock[1][2] = "Hết hàng"), (w) => (w.stock[0][23] = "900.000"), (w) => (w.stock[0][6] = "Tên khác"), (w) => (w.stock[0][9] = "Mẻ viền"), (w) => (w.anh = 2)]) {
    const w = world(); await w.f.receive({ id: "a1", text: TEXT }); doi(w);
    assert.ok((await w.press("duyet", "a1")).includes("Chưa duyệt")); assert.equal(w.state(), S.WAIT); assert.equal(w.sent[0].components[0].components.length, 2);
    await w.press("duyet", "a1"); assert.equal(w.state(), S.APPROVED);
  }
  const v = world(); await v.f.receive({ id: "a1", text: TEXT }); v.stock.forEach((r) => (r[2] = "Hết hàng")); await v.press("duyet", "a1"); assert.equal(v.state(), S.SKIPPED);
});
test("không hiện được bản mới thì sổ giữ dấu cũ: lần sau vẫn phải xem lại", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); w.stock[0][23] = "900.000"; w.noEdit = true;
  await w.press("duyet", "a1"); assert.equal(w.state(), S.WAIT);
  w.noEdit = false; assert.ok((await w.press("duyet", "a1")).includes("vừa đổi")); assert.equal(w.state(), S.WAIT); await w.press("duyet", "a1"); assert.equal(w.state(), S.APPROVED);
});
test("duyệt rồi mà tới giờ có món đã bán hoặc đổi giá: bỏ món đó, đăng món còn lại, có báo", async () => {
  for (const [doi, why] of [[(w) => (w.stock[1][2] = "Hết hàng"), "đã hết hàng"], [(w) => (w.stock[1][23] = "700.000"), "vừa đổi"]]) {
    const w = world(); await w.ready(); doi(w); await w.f.sweep(); assert.equal(posted().length, 1); assert.equal(w.state(), S.POSTED);
    const tin = w.last().content; assert.ok(tin.includes(why) && tin.includes("Ikea") && !tin.includes("Virgil")); khongNhacGia(w); assert.equal(w.last().files.length, 1);
    assert.equal(JSON.parse(w.tab[1][3]).length, 1);
  }
  const v = world(); await v.ready(); v.stock.forEach((r) => (r[2] = "Hết hàng")); await v.f.sweep(); assert.equal(v.state(), S.SKIPPED); assert.deepEqual(posted(), []); assert.ok(v.last().content.includes("không đăng"));
});
test("nhân viên điền sẵn giá flash vào kho trước giờ đăng: vẫn đăng đủ món", async () => {
  const w = world(); w.stock[0][24] = "900.000"; await w.f.receive({ id: "a1", text: TEXT }); await w.press("duyet", "a1"); w.stock[0][24] = "650.000"; w.stock[1][24] = "520.000"; w.at("18:30"); await w.f.sweep();
  assert.equal(posted().length, 1); assert.ok(!w.last().content.includes("Không đưa vào story"), w.last().content);
});
test("bấm từ kênh khác thì từ chối", async () => { const w = world(); await w.f.receive({ id: "a1", text: TEXT }); w.from = "kenh-khac"; for (const a of ["duyet", "bo"]) assert.ok((await w.press(a, "a1")).includes("Chỉ duyệt được")); assert.equal(w.state(), S.WAIT); });
test("mọi tin bot gửi đều không gọi tên ai; mã món có chữ lạ bị bỏ", async () => {
  const w = world(); w.stock[0][6] = "@everyone"; await w.f.receive({ id: "a1", text: TEXT }); w.at("17:40"); await w.f.sweep(); await w.press("duyet", "a1"); w.at("18:30"); w.stock[0][2] = "Hết hàng"; await w.f.sweep(); assert.equal(w.sent.length, 3);
  const v = world(); v.stock.forEach((r) => (r[2] = "Hết hàng")); await v.f.receive({ id: "a1", text: TEXT });
  for (const m of [...w.sent, ...v.sent]) assert.deepEqual(m.allowedMentions, { parse: [] });
  assert.deepEqual(D.parseProposal("**X**\n~~900.000đ~~ → **500.000đ** (giảm)\nNằm kho · <@123>"), []);
  assert.equal(D.parseProposal("**X**\n~~900.000đ~~ → **500.000đ** (giảm)\nNằm kho · L'KH26032600")[0].sku, "L'KH26032600");
});
test("cùng mẫu còn cái khác thì vẫn đăng", async () => {
  const w = world(); w.stock.push(kho("VIĐĨ09042602", "Còn hàng", "Virgil Abloh x Prospect", "Life Itself 2021", "1.000.000")); await w.ready(); w.stock[0][2] = "Hết hàng"; await w.f.sweep();
  assert.equal(posted().length, 1); assert.equal(JSON.parse(w.tab[1][3]).length, 2); assert.ok(!w.last().content.includes("Không đưa vào story"));
});
test("Instagram từ chối lúc 18:30: thử lại cách 5 phút, được thì thôi", async () => {
  const w = world(); await w.ready(); ig.fail["tao-STORIES"] = igErr(400, 9004); await w.f.sweep(); assert.equal(w.state(), S.APPROVED); assert.deepEqual(posted(), []); const n = ig.calls.length;
  w.at("18:32"); await w.f.sweep(); assert.equal(ig.calls.length, n); ig.fail = {}; w.at("18:36"); await w.f.sweep(); assert.equal(w.state(), S.POSTED); assert.equal(posted().length, 1);
});
test("lỗi mãi tới 19:00 thì thôi, báo kèm ảnh để đăng tay; bot tắt suốt khung giờ thì báo, không đăng muộn", async () => {
  const w = world(); await w.ready(); ig.fail["tao-STORIES"] = igErr(400, 9004); await w.f.sweep(); w.at("19:01"); await w.f.sweep(); await w.f.sweep();
  assert.equal(w.state(), S.FAILED); assert.ok(w.last().content.includes("lỗi 9004") && w.last().files.length === 1); assert.equal(w.sent.length, 2); assert.deepEqual(posted(), []);
  const v = world(); await v.ready(); v.at("21:00"); await v.make().sweep(); assert.equal(v.state(), S.FAILED); assert.ok(v.last().content.includes("không chạy lúc tới giờ")); assert.deepEqual(posted(), []);
  const u = world(); await u.ready(); u.at("18:40"); await u.make().sweep(); assert.equal(u.state(), S.POSTED);
});
test("đứt mạng đúng lúc đăng: KHÔNG RÕ, không đăng lại", async () => {
  const w = world(); await w.ready(); ig.fail["dang-c-STORIES"] = igErr(); await w.f.sweep(); assert.ok(w.last().content.includes("không rõ story đã lên chưa")); assert.equal(w.state(), S.UNSURE);
  ig.fail = {}; w.at("18:40"); await w.f.sweep(); assert.deepEqual(posted(), ["c-STORIES"]);
  assert.equal(surelyNotPosted(igErr(500, 2)), false); assert.equal(surelyNotPosted(igErr(400, 4)), true);
});
test("hai bản bot cùng chạy lúc 18:30: chỉ một bản đăng", async () => {
  const w = world(); await w.ready(); let cho = 0; w.onGap = () => new Promise((r) => { cho++; setTimeout(r, 20); });
  await Promise.all([w.make("aaaa").sweep(), w.make("bbbb").sweep()]); assert.equal(cho, 2); assert.equal(posted().length, 1); assert.equal(w.state(), S.POSTED);
  const v = world(); await v.ready(); let go; ig.wait = new Promise((r) => (go = r)); const a = v.make("aaaa").sweep(); await new Promise((r) => setTimeout(r, 20)); assert.equal(v.state(), S.POSTING);
  await v.make("bbbb").sweep(); assert.equal(v.state(), S.POSTING); go(); await a; assert.equal(posted().length, 1); assert.equal(v.state(), S.POSTED);
});
test("bản giữ chỗ bị tắt giữa chừng: bản sau đợi 10 phút rồi đăng thay", async () => {
  const w = world(); await w.ready(); w.tab[1][9] = `giữ cccc ${w.now.toMillis()}`; w.at("18:35"); await w.f.sweep(); assert.deepEqual(posted(), []); w.at("18:41"); await w.f.sweep(); assert.equal(posted().length, 1);
});
test("sổ hỏng thì không đăng", async () => { const w = world(); await w.ready(); w.sheetDown = true; await w.f.sweep(); assert.deepEqual(posted(), []); });
test("shop đang tạm dừng thì không đăng; mở lại kịp giờ thì đăng", async () => { const w = world(); await w.ready(); w.paused = true; await w.f.sweep(); assert.deepEqual(posted(), []); w.paused = false; w.at("18:36"); await w.f.sweep(); assert.equal(posted().length, 1); });
test("mỗi đợt một story: đề xuất mới cho đợt đã duyệt thì bỏ, đợt sau thì nhận; đề xuất cũ chưa bấm thì khép lại", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); await w.f.receive({ id: "a2", text: TEXT }); assert.equal(w.state(1), S.REPLACED); assert.deepEqual(w.sent[0].components, []); assert.equal(w.state(2), S.WAIT);
  await w.press("duyet", "a2"); await w.f.receive({ id: "a3", text: TEXT }); assert.equal(w.tab.length, 3); w.at("18:30"); await w.f.sweep(); assert.equal(posted().length, 1);
  w.at("11:12", 30); await w.f.receive({ id: "a4", text: TEXT }); assert.equal(w.state(3), S.WAIT); assert.ok(w.last().content.includes("18:30 thứ 4, 30/12"));
});
test("hết 24 giờ: chỉ khép sổ, không nhắn gì", async () => {
  const w = world(); await w.ready(); await w.f.sweep(); w.at("18:31"); await w.f.sweep(); const n = w.sent.length; w.at("18:20", 29); await w.f.sweep(); assert.equal(w.sent.length, n);
  w.at("18:31", 29); const g = w.make(); await g.sweep(); await g.sweep(); assert.equal(w.sent.length, n); assert.equal(w.state(), S.ENDED);
});
test("đợt 26/12 đăng kiểu cũ: khép sổ, không nhắn gì", async () => {
  const w = world(); await w.f.receive({ id: "a0", text: TEXT }); Object.assign(w.tab[1], { 2: S.POSTED, 6: "2026-12-27T13:30:00.000+07:00", 7: "https://www.instagram.com/p/x/" }); w.now = DateTime.fromISO("2026-12-27T13:35", { zone: "Asia/Ho_Chi_Minh" });
  const n = w.sent.length; await w.f.sweep(); assert.equal(w.state(), S.ENDED); assert.equal(w.sent.length, n);
});
test("bot tắt giữa lúc đăng: bật lại thì báo người, không đăng lại", async () => {
  const w = world(); await w.ready(); w.tab[1][2] = S.POSTING; await w.make().sweep(); assert.equal(w.state(), S.UNSURE); assert.deepEqual(posted(), []); assert.ok(w.last().content.includes("không rõ"));
});
test("đăng thử: sổ riêng", async () => {
  const w = world(); await w.f.receive({ id: "a0", text: TEXT }); assert.equal(w.tabName, "FLASH_SALE");
  const v = world(); v.test = true; v.f = v.make(); await v.ready(); assert.equal(v.tabName, "FLASH_SALE_TEST"); await v.f.sweep(); assert.equal(posted().length, 1); assert.ok(v.last().content.includes("bản đăng thử"));
  v.at("18:31"); await v.f.sweep(); const n = v.sent.length; v.at("18:31", 29); await v.f.sweep(); assert.equal(v.sent.length, n); assert.equal(v.state(), S.ENDED);
});
test("không món nào có ảnh: báo lý do, không có nút", async () => { const w = world(); w.noPhoto = { has: () => true }; await w.f.receive({ id: "a1", text: TEXT }); assert.ok(w.sent[0].content.includes("không có ảnh trên Drive")); assert.ok(!w.sent[0].components); });
test("cửa nhận: sai mã, sai kiểu, quá dài, chưa đặt biến đều bị từ chối", async () => {
  const w = world();
  const call = async (method, auth, body) => { const res = { end(m) { this.body = m; } }; await w.f.handle(Object.assign(Readable.from([Buffer.from(body)]), { method, headers: { authorization: auth } }), res); return res.statusCode; };
  const ok = JSON.stringify({ id: "a1", text: TEXT });
  assert.equal(await call("POST", "Bearer sai", ok), 403); assert.equal(await call("POST", undefined, ok), 403); assert.equal(await call("GET", "Bearer ma-thu", ok), 405);
  assert.equal(await call("POST", "Bearer ma-thu", "{"), 400); assert.equal(await call("POST", "Bearer ma-thu", JSON.stringify({ id: "../x", text: "" })), 400); assert.equal(await call("POST", "Bearer ma-thu", "x".repeat(30000)), 413); assert.equal(w.sent.length, 0);
  assert.equal(await call("POST", "Bearer ma-thu", ok), 202); assert.equal(w.sent.length, 1);
  delete process.env.FLASH_SALE_TOKEN; assert.equal(await call("POST", "Bearer ", ok), 404); process.env.FLASH_SALE_TOKEN = "ma-thu";
});
test("giá cũ lấy theo kho: đang sale, vừa hạ giá, điền sẵn giá flash, đã rẻ hơn", () => {
  const go = (price, sale) => D.matchStock([{ sku: "A1", was: 1000000, sale: 650000 }], D.parseTab([HEAD, kho("A1", "Còn hàng", "Ikea", "Fryebo", price, { sale })]));
  const cap = (r) => D.infoOf(r.ok).split("\n")[0];
  assert.equal(cap(go("1.000.000", "")), "Ikea Fryebo: 650.000đ (giá gốc 1.000.000đ)");
  assert.equal(cap(go("1.200.000", "900.000 ₫")), "Ikea Fryebo: 650.000đ (giá đang bán 900.000đ)");
  assert.equal(go("800.000", "").ok[0].was, 800000); assert.equal(go("1.000.000", "650.000").ok[0].was, 1000000);
  assert.equal(go("1.000.000", "600.000").ok.length, 0); assert.equal(go("650.000", "").ok.length, 0);
});
test("thông tin món: kích thước, tình trạng, tab kho kiểu cũ", () => {
  assert.equal(D.sizeText("d267mm"), "đường kính 267mm"); assert.equal(D.describe({ category: "Bình Hoa", material: "Kim loại, Thủy tinh, nhựa ABS", size: "", condition: "" }), "Bình hoa kim loại, thủy tinh, nhựa ABS."); assert.equal(D.sizeText("d381 x 685mm"), "đường kính 381 x 685mm"); assert.equal(D.describe({ category: "Đèn bàn", material: "Kim loại", size: "", condition: "Như ảnh, còn hộp,2x AA" }), "Đèn bàn kim loại. Còn hộp, 2x AA."); assert.equal(D.sizeText("Bình: 130 x 130 x 300mm\nCốc: "), "bình 130 x 130 x 300mm");
  assert.equal(D.describe({ category: "Đèn bàn", material: "Nhựa", size: "90 x 90 x 360mm", condition: "Như ảnh, không kèm pin (AA 1,2v)" }), "Đèn bàn nhựa, 90 x 90 x 360mm. Không kèm pin (AA 1,2v).");
  const r = Array(24).fill(""); r[2] = "Còn hàng"; r[4] = "Byon Carafe\n\nChất liệu: Thủy tinh\n\nPhân Loại: Cốc và Bình\n\nTình trạng: Như ảnh\n\nKích thước: 10mm"; r[11] = "BY1"; r[23] = "1.100.000";
  assert.deepEqual(D.parseTab([["Ngày"], r])[0], { sku: "BY1", stock: "Còn hàng", price: 1100000, salePrice: 0, brand: "", name: "Byon Carafe", size: "10mm", category: "Cốc và Bình", condition: "Như ảnh", material: "Thủy tinh" });
});

/* ===== Ba phương án ===== */
const mon = (ten, ma) => `**${ten}**\n~~1.000.000đ~~ → **600.000đ** (giảm 40%)\nNằm kho 200 ngày · ${ma}`;
const TEXT3 = [1, 2, 3].map((n) => `**Phương án ${n}**\n\n${mon(`A${n}`, `A${n}`)}\n\n${mon(`B${n}`, `B${n}`)}`).join("\n\n") + "\n\n**CH-1** (Burger)\n~~900.000đ~~ → **500.000đ** (giảm 44%)\nNằm kho 200 ngày\n\n**14 ngày qua:** đề xuất 6 món";
const world3 = async () => { const w = world(); w.stock = [1, 2, 3].flatMap((n) => ["A", "B"].map((c) => kho(`${c}${n}`, "Còn hàng", "Hãng", `Món dài ${c}${n}`, "1.000.000"))); await w.f.receive({ id: "a1", text: TEXT3 }); return w; };
const nut = (w) => w.sent[0].components[0]?.components.map((b) => b.label);
const daDang = (w) => JSON.parse(w.tab[1][3]).map((x) => x.sku);
test("ba phương án: đọc đúng nhóm, gửi một tin có ba nút chọn, chưa đăng gì", async () => {
  assert.deepEqual(D.parseOptions(TEXT3).map((o) => o.map((x) => x.sku)), [["A1", "B1"], ["A2", "B2"], ["A3", "B3"]]); assert.equal(D.parseOptions(TEXT).length, 1); assert.deepEqual(D.parseOptions("không có"), []);
  const w = await world3(); assert.equal(w.sent.length, 1); assert.deepEqual(nut(w), ["Đăng phương án 1", "Đăng phương án 2", "Đăng phương án 3", "Bỏ qua"]);
  assert.equal(String(w.sent[0].files[0].attachment), "sheet:1,2,3"); for (const m of ["A1", "B2", "B3"]) assert.ok(w.sent[0].content.includes(`Món dài ${m}: 600.000đ`)); assert.equal(w.state(), S.WAIT); assert.deepEqual(posted(), []);
  w.at("18:30"); await w.f.sweep(); assert.equal(w.state(), S.SKIPPED); assert.deepEqual(posted(), []);
});
test("chọn phương án nào thì đăng đúng phương án đó, một lần", async () => {
  for (const n of [1, 2, 3]) {
    const w = await world3(); await w.press(`duyet${n}`, "a1"); assert.equal(w.state(), S.APPROVED); assert.ok(w.sent[0].content.includes(`son đã chọn phương án ${n}`)); assert.equal(nut(w).length, 3); assert.ok(!nut(w).some((x) => x.includes(`phương án ${n}`)));
    w.at("18:30"); await w.f.sweep(); await w.f.sweep(); assert.equal(posted().length, 1); assert.deepEqual(daDang(w), [`A${n}`, `B${n}`]); assert.ok(w.sent[0].content.includes(`phương án ${n}`)); assert.deepEqual(w.sent[0].components, []);
  }
});
test("chọn rồi đổi sang phương án khác, hoặc bỏ", async () => {
  const w = await world3(); await w.press("duyet1", "a1"); assert.ok((await w.press("duyet1", "a1")).includes("đang được chọn")); await w.press("duyet3", "a1"); assert.ok(w.sent[0].content.includes("phương án 3")); w.at("18:30"); await w.f.sweep(); assert.equal(posted().length, 1); assert.deepEqual(daDang(w), ["A3", "B3"]);
  const v = await world3(); await v.press("duyet2", "a1"); await v.press("bo", "a1"); v.at("18:30"); await v.f.sweep(); assert.deepEqual(posted(), []);
  assert.ok((await (await world3()).press("duyet7", "a1")).includes("Không có phương án 7"));
});
test("phương án đã chọn có món vừa bán: dựng lại, chọn lại; phương án khác đổi thì không ảnh hưởng", async () => {
  const w = await world3(); w.stock[2][2] = "Hết hàng"; await w.press("duyet1", "a1"); assert.equal(w.state(), S.APPROVED);
  assert.ok((await w.press("duyet2", "a1")).includes("Chưa duyệt")); assert.equal(w.state(), S.WAIT); assert.equal(nut(w).length, 4); await w.press("duyet2", "a1"); w.at("18:30"); await w.f.sweep(); assert.deepEqual(daDang(w), ["B2"]);
  const v = await world3(); v.stock[2][2] = v.stock[3][2] = "Hết hàng"; await v.press("duyet2", "a1"); assert.deepEqual(nut(v), ["Đăng phương án 1", "Đăng phương án 3", "Bỏ qua"]); await v.press("duyet3", "a1"); v.at("18:30"); await v.f.sweep(); assert.deepEqual(daDang(v), ["A3", "B3"]);
});
test("đổi phương án mà Discord hỏng: giữ nguyên lựa chọn cũ", async () => {
  const w = await world3(); await w.press("duyet1", "a1"); w.stock[2][2] = "Hết hàng"; w.noEdit = true; await w.press("duyet2", "a1"); assert.equal(w.state(), S.APPROVED); w.at("18:30"); await w.f.sweep(); assert.deepEqual(daDang(w), ["A1", "B1"]);
});
test("sổ và nút kiểu cũ (một phương án) vẫn chạy sau khi cập nhật bot", async () => {
  for (const st of [S.WAIT, S.APPROVED]) {
    const w = world(); await w.f.receive({ id: "a1", text: TEXT }); w.tab[1][3] = JSON.stringify(JSON.parse(w.tab[1][3]).pa[0]); w.tab[1][2] = st;
    if (st === S.WAIT) await w.press("duyet", "a1"); w.at("18:30"); await w.f.sweep(); assert.equal(posted().length, 1); assert.equal(daDang(w).length, 2);
  }
});

/* ===== Tin nhắc và lựa chọn bấm sát giờ ===== */
/** Chen việc vào đúng lúc bot vừa đọc sổ xong */
const chen = (f, viec) => { const all = f.book.all; let xong = false; f.book.all = async () => { const r = await all(); if (!xong) { xong = true; await viec(); } return r; }; };
const nhac = (w) => w.sent.filter((m) => /chưa ai duyệt\. Muốn đăng/.test(m.content));
test("nhắc rồi mới chọn, hoặc bỏ, hoặc tới giờ không ai chọn: gỡ tin nhắc", async () => {
  for (const act of ["duyet2", "bo", ""]) {
    const w = await world3(); w.at("17:35"); await w.f.sweep(); await w.f.sweep(); assert.equal(nhac(w).length, 1); assert.ok(!nhac(w)[0].deleted);
    if (act) await w.press(act, "a1"); assert.equal(!!nhac(w)[0].deleted, !!act);
    w.at("18:30"); await w.f.sweep(); assert.ok(nhac(w)[0].deleted); assert.equal(w.state(), act === "duyet2" ? S.POSTED : S.SKIPPED); assert.equal(posted().length, act === "duyet2" ? 1 : 0);
  }
});
test("có món vừa đổi nên chưa duyệt được: giữ tin nhắc; gỡ hỏng thì vẫn duyệt", async () => {
  const w = await world3(); w.at("17:35"); await w.f.sweep(); w.stock[2][2] = "Hết hàng"; await w.press("duyet2", "a1"); assert.equal(w.state(), S.WAIT); assert.ok(!nhac(w)[0].deleted); await w.press("duyet2", "a1"); assert.equal(w.state(), S.APPROVED); assert.ok(nhac(w)[0].deleted);
  const v = await world3(); v.at("17:35"); await v.f.sweep(); nhac(v)[0].delete = async () => { throw new Error("discord 500"); }; await v.press("duyet1", "a1"); assert.equal(v.state(), S.APPROVED);
});
test("chọn đúng lúc bot đang soát sổ: không nhắc nhầm, không bỏ lỡ, đổi phương án thì theo phương án mới", async () => {
  const w = await world3(); w.at("17:35"); chen(w.f, () => w.press("duyet2", "a1")); await w.f.sweep(); assert.equal(nhac(w).length, 0);
  const v = await world3(); v.at("18:29"); chen(v.f, async () => { await v.press("duyet2", "a1"); v.at("18:30"); }); await v.f.sweep(); await v.f.sweep(); assert.equal(v.state(), S.POSTED); assert.deepEqual(daDang(v), ["A2", "B2"]);
  const u = await world3(); await u.press("duyet1", "a1"); u.at("18:29"); chen(u.f, async () => { await u.press("duyet3", "a1"); u.at("18:30"); }); await u.f.sweep(); await u.f.sweep(); assert.equal(posted().length, 1); assert.deepEqual(daDang(u), ["A3", "B3"]);
});
test("bấm trước 18:30 mà Discord trả lời sau 18:30: vẫn tính; hai bản bot thì bản chậm nhả chỗ", async () => {
  const bam = (w, f, defer) => f.onButton({ customId: "flash:duyet2:a1", channelId: "kenh1", user: { username: "son" }, deferUpdate: defer, editReply: async (p) => Object.assign(w.sent[0], p), followUp: async () => {} });
  const w = await world3(); w.at("18:29"); await bam(w, w.f, async () => { w.at("18:30"); await w.f.sweep(); }); assert.equal(w.state(), S.APPROVED); await w.f.sweep(); assert.equal(posted().length, 1); assert.equal(w.state(), S.POSTED);
  const v = await world3(); await bam(v, v.f, async () => { throw new Error("đã nhận"); }); assert.equal(v.state(), S.WAIT); await v.press("duyet2", "a1"); assert.equal(v.state(), S.APPROVED);
});

/* ===== Video từng món ===== */
const trangThaiVideo = (w) => JSON.parse(w.tab[1][3]).map((x) => x.video);
const xemVideo = (w) => w.video.filter((m) => !m.deleted);
test("chọn xong thì gửi video từng món để xem; tới giờ story chung lên trước, video lên ở lượt sau, mỗi món một lần", async () => {
  const w = await world3(); await w.press("duyet2", "a1"); await w.f.filmed(); assert.equal(xemVideo(w).length, 1); assert.deepEqual(w.video[0].files.map((f) => String(f.attachment)), ["video:A2:p2,p10", "video:B2:p2,p10"]); assert.ok(w.video[0].content.includes("phương án 2")); assert.deepEqual(w.video[0].allowedMentions, { parse: [] });
  w.at("18:30"); await w.f.sweep(); assert.equal(posted().length, 1); assert.deepEqual(postedVideos(), []); assert.deepEqual(trangThaiVideo(w), ["chờ", "chờ"]);
  w.at("18:31"); await w.f.sweep(); await w.f.sweep(); await w.make().sweep(); assert.equal(postedVideos().length, 2); assert.equal(posted().length, 1); assert.deepEqual(trangThaiVideo(w), ["đã đăng", "đã đăng"]); assert.ok(w.last().content.includes("Đã đăng 2 video"));
  for (const c of ig.calls.filter((x) => x[0] === "tao")) assert.equal(c[2].mediaType, "STORIES"); w.at("18:31", 29); await w.f.sweep(); assert.equal(w.state(), S.ENDED);
});
test("đổi phương án hoặc bỏ: gỡ video cũ, chỉ còn video của lựa chọn mới", async () => {
  const w = await world3(); await w.press("duyet1", "a1"); await w.f.filmed(); await w.press("duyet3", "a1"); await w.f.filmed(); assert.equal(xemVideo(w).length, 1); assert.ok(xemVideo(w)[0].content.includes("phương án 3")); await w.press("bo", "a1"); assert.equal(xemVideo(w).length, 0);
  const v = await world3(); await v.press("duyet1", "a1"); await v.press("duyet3", "a1"); await v.f.filmed(); assert.equal(xemVideo(v).length, 1); assert.ok(xemVideo(v)[0].content.includes("phương án 3"));
  await v.press("bo", "a1"); v.at("18:30"); await v.f.sweep(); v.at("18:31"); await v.f.sweep(); assert.deepEqual(ig.calls, []);
});
test("không dựng được video: vẫn duyệt, story chung vẫn lên; món kia vẫn có video, món lỗi thử lại tới 19:00 rồi báo một lần", async () => {
  const w = await world3(); phim.fail = (it) => it.sku === "A1"; await w.press("duyet1", "a1"); await w.f.filmed(); assert.equal(w.state(), S.APPROVED); assert.equal(w.video[0].files.length, 1); assert.ok(w.video[0].content.includes("ffmpeg hỏng"));
  w.at("18:30"); await w.f.sweep(); w.at("18:31"); await w.f.sweep(); assert.equal(posted().length, 1); assert.equal(postedVideos().length, 1); const n = w.sent.length; w.at("18:33"); await w.f.sweep(); w.at("18:37"); await w.f.sweep(); assert.equal(w.sent.length, n); assert.equal(postedVideos().length, 1);
  w.at("19:01"); await w.f.sweep(); await w.f.sweep(); assert.equal(w.sent.length, n + 1); assert.ok(w.last().content.includes("ffmpeg hỏng")); assert.equal(postedVideos().length, 1); assert.equal(w.state(), S.POSTED);
});
test("Instagram từ chối video: thử lại; đứt mạng lúc đăng hoặc bot tắt giữa chừng: báo người, không đăng lại", async () => {
  const toi = async () => { const w = world(); await w.ready(); await w.f.filmed(); await w.f.sweep(); w.at("18:31"); return w; };
  const w = await toi(); ig.fail["tao-VIDEO-STORIES"] = igErr(400, 9004); await w.f.sweep(); assert.deepEqual(trangThaiVideo(w), ["chờ", "chờ"]); ig.fail = {}; w.at("18:37"); await w.f.sweep(); assert.equal(postedVideos().length, 2);
  const v = await toi(); ig.fail["dang-c-VIDEO-STORIES"] = igErr(); await v.f.sweep(); ig.fail = {}; w.at("18:40"); await v.f.sweep(); await v.make().sweep(); assert.equal(postedVideos().length, 2); assert.ok(v.last().content.includes("Không rõ video")); assert.deepEqual(trangThaiVideo(v), ["không đăng", "không đăng"]);
  const u = await toi(); const m = JSON.parse(u.tab[1][3]); m[0].video = "đang đăng"; u.tab[1][3] = JSON.stringify(m); await u.make().sweep(); assert.equal(postedVideos().length, 1); assert.ok(u.last().content.includes("Không rõ video") && u.last().content.includes("Đã đăng 1 video"));
  const t = await toi(); t.sheetDown = true; await t.f.sweep(); assert.deepEqual(postedVideos(), []);
});
test("món vừa bán, hoặc bộ ảnh khác lúc duyệt: không đăng video món đó; hai bản bot chỉ một bản đăng", async () => {
  const w = world(); await w.ready(); await w.f.filmed(); await w.f.sweep(); w.stock[1][2] = "Hết hàng"; w.at("18:31"); await w.f.sweep(); assert.equal(postedVideos().length, 1); assert.ok(w.last().content.includes("đã hết hàng"));
  const v = world(); await v.ready(); await v.f.filmed(); v.them.push({ id: "p99", name: "99.jpg" }); await v.f.sweep(); assert.equal(posted().length, 1); v.at("18:31"); await v.f.sweep(); assert.deepEqual(postedVideos(), []); assert.ok(v.last().content.includes("vừa đổi"));
  const u = world(); await u.ready(); await u.f.filmed(); await u.f.sweep(); u.at("18:31"); u.onGap = () => new Promise((r) => setTimeout(r, 20)); await Promise.all([u.make("aaaa").sweep(), u.make("bbbb").sweep()]); assert.equal(postedVideos().length, 2);
});
test("video story không bao giờ thành Reel; nhiều ảnh thì lấy rải đều, ít ảnh thì chạy thêm vòng", async () => {
  const axios = require("axios"), create = axios.create, gui = []; axios.create = () => ({ post: async (u, p) => { gui.push(p.get("media_type")); throw igErr(400, 1000); } });
  const that = {}; const f = src("ig.js"); new Function("require", "module", "process", require("fs").readFileSync(f, "utf8"))(require, that, process); axios.create = create;
  await assert.rejects(that.exports.igCreateMediaContainerWithRetry({ igUserId: "u", pageToken: "t", videoUrl: "v", mediaType: "STORIES" })); assert.deepEqual(gui, ["STORIES"]);
  const V = {}; new Function("require", "module", "process", require("fs").readFileSync(src("flash-video.js"), "utf8"))((m) => (m === "./flash-image" ? {} : require(m)), V, process);
  const list = V.exports.spread(Array.from({ length: 43 }, (_, i) => i)); assert.equal(list.length, 10); assert.equal(list[0], 0); assert.equal(list[9], 42); assert.equal(new Set(list).size, 10); assert.equal(V.exports.loopsOf(3), 3); assert.equal(V.exports.loopsOf(8), 1);
});

(async () => {
  console.log = () => {}; console.error = () => {}; let fail = 0; const out = (s) => process.stdout.write(`${s}\n`);
  for (const [n, fn] of tests) { try { await fn(); out(`  OK   ${n}`); } catch (e) { fail++; out(`  LỖI  ${n}\n       ${String(e.stack).split("\n").slice(0, 6).join("\n       ")}`); } }
  out(`\n===== KET QUA: ${tests.length - fail} pass, ${fail} fail =====`); process.exit(fail ? 1 : 0);
})();
