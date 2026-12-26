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
  igCreateMediaContainerWithRetry: async (p) => { const kind = p.mediaType || "POST"; ig.calls.push(["tao", kind, p]); if (ig.fail[`tao-${kind}`]) throw ig.fail[`tao-${kind}`]; return `c-${kind}`; },
  waitUntilFinished: async () => {},
  igPublishWithRetry: async ({ creationId }) => { ig.calls.push(["dang", creationId]); if (ig.wait) await ig.wait; if (ig.fail[`dang-${creationId}`]) throw ig.fail[`dang-${creationId}`]; return "m1"; },
  igGetPermalink: async () => "https://instagram.com/p/x", isRateLimitError: (e) => e?.response?.data?.error?.code === 4,
});
fake("poster-cut.js", { getCut: async () => { throw new Error("không có"); } });
fake("render-store.js", { write: async () => {} });
fake("drive.js", { driveDirectDownloadUrl: (id) => `https://ig-media/${id}` });
let renders = 0;
fake("flash-image.js", { prepare: async () => ({ ratio: 1.25, span: [0, 1] }), renderPost: async (i, u) => Buffer.from(`post${++renders}${u.toISO()}`), renderStory: async (i, u) => Buffer.from(`story${renders}${u.toISO()}`) });
const { createFlashSale, S, surelyNotPosted } = require("./src/flash-sale");
const D = require("./src/flash-data");

const HEAD = ["Ngày", "", "Tình trạng", "", "Mô tả", "THƯƠNG HIỆU", "TÊN SẢN PHẨM"];
const kho = (sku, stock, brand, name, price, extra = {}) => { const r = Array(25).fill(""); r[24] = extra.sale || ""; r[2] = stock; r[5] = brand; r[6] = name; r[7] = extra.size || "d267mm"; r[8] = "Đĩa"; r[9] = extra.cond || "Như ảnh"; r[10] = "Gốm"; r[11] = sku; r[23] = price; return r; };
const TEXT = "**Virgil Abloh x Prospect Life Itself 2021**\n~~1.000.000đ~~ → **650.000đ** (giảm 35%)\nNằm kho 260 ngày · VIĐĨ09042601\n\n**Ikea Fryebo - 2014**\n~~800.000đ~~ → **520.000đ** (giảm 35%)\nNằm kho 226 ngày · IKĐÈ14052602\n\n**Áo thun** (Burger)\n~~900.000đ~~ → **500.000đ** (giảm 44%)\nNằm kho 200 ngày · BG1";

function world() {
  ig.calls.length = 0; ig.fail = {}; ig.wait = null;
  const w = { stock: [kho("VIĐĨ09042601", "Còn hàng", "Virgil Abloh x Prospect", "Life Itself 2021", "1.000.000"), kho("IKĐÈ14052602", "Còn hàng", "Ikea", "Fryebo 2014", "800.000")], tab: null, sent: [], noPhoto: new Set() };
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
    list: async ({ q }) => { const m = /name='([^']+)'/.exec(q); return { data: { files: m ? (w.noPhoto.has(m[1]) ? [] : [{ id: `f-${m[1]}`, name: m[1] }]) : [{ id: "v", name: "0.mp4" }, { id: "p10", name: "10.jpg" }, { id: "p2", name: "2.jpg" }] } }; },
    get: async ({ fileId }) => { w.cover = fileId; return { data: new Uint8Array([w.anh || 1]).buffer }; },
  } };
  const msg = (o) => { const m = { id: `t${w.sent.length + 1}`, ...(typeof o === "string" ? { content: o } : o), edit: async (p) => Object.assign(m, p) }; w.sent.push(m); return m; };
  const channel = { id: "kenh1", send: async (o) => msg(o), messages: { fetch: async (id) => w.sent.find((m) => m.id === id) } };
  w.paused = false;
  w.make = () => { const f = createFlashSale({ client: { channels: { fetch: async () => channel } }, sheets, drive, queueSheetId: "Q", stockSheetId: "KHO", shop: { name: "MAUME", igUserId: "u", pageToken: "t" }, isPaused: () => w.paused, test: w.test }); f.T.now = () => w.now; f.T.gap = async () => {}; return f; };
  w.now = DateTime.fromISO("2026-12-26T11:12", { zone: "Asia/Ho_Chi_Minh" }); w.f = w.make();
  w.state = (i = 1) => w.tab?.[i]?.[2];
  w.press = async (act, id, f = w.f) => {
    const said = [], m = w.sent.find((x) => x.components?.length) || w.sent[0];
    let acked = false;
    await f.onButton({ customId: `flash:${act}:${id}`, channelId: w.from || "kenh1", user: { username: "son" }, deferUpdate: async () => { if (acked) throw new Error("đã nhận"); acked = true; }, editReply: async (p) => { if (w.noEdit && p.files) throw new Error("discord 500"); Object.assign(m, p); }, followUp: async (o) => said.push(o.content) });
    return said.join("\n");
  };
  return w;
}
const posted = () => ig.calls.filter((c) => c[0] === "dang").map((c) => c[1]);
const tests = [];
const test = (n, fn) => tests.push([n, fn]);

test("đọc đề xuất: đúng mã, đúng giá, bỏ món Burger, bỏ chữ lạ", () => {
  assert.deepEqual(D.parseProposal(TEXT), [{ sku: "VIĐĨ09042601", was: 1000000, sale: 650000 }, { sku: "IKĐÈ14052602", was: 800000, sale: 520000 }]);
  assert.deepEqual(D.parseProposal("**X**\n~~100.000đ~~ → **200.000đ** (giảm)\nghi chú · M1"), []);
  assert.deepEqual(D.parseProposal("Hôm nay không có món nào."), []);
});
test("gửi xem trước kèm hai nút, chưa đăng gì, ảnh bìa là ảnh jpg đầu tiên", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT });
  assert.equal(w.state(), S.WAIT); assert.equal(w.sent.length, 1); assert.equal(w.cover, "p2"); assert.deepEqual(posted(), []);
  assert.deepEqual(w.sent[0].components[0].components.map((b) => b.label), ["Đăng", "Bỏ qua"]);
  assert.ok(w.sent[0].content.length <= 2000 && w.sent[0].content.includes("Virgil Abloh x Prospect Life Itself 2021: 650.000đ (giá gốc 1.000.000đ)"));
  await w.f.receive({ id: "a1", text: TEXT }); assert.equal(w.sent.length, 1);
});
test("bấm Đăng: bài + story, hết giờ tính từ lúc bấm, sổ ghi đủ", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); w.now = w.now.plus({ hours: 3, minutes: 5 });
  const said = await w.press("dang", "a1");
  assert.deepEqual(posted(), ["c-POST", "c-STORIES"]); assert.equal(w.state(), S.POSTED);
  assert.ok(ig.calls[0][2].caption.startsWith("Flash sale 24 giờ, đến 14:30 ngày 27/12.")); assert.ok(!ig.calls.find((c) => c[1] === "STORIES")[2].caption);
  assert.ok(said.includes("Bài và story đã lên") && said.includes("VIĐĨ09042601: 650.000đ")); assert.deepEqual(w.sent[0].components, []);
  const again = await w.press("dang", "a1"); assert.equal(posted().length, 2); assert.ok(again.includes("không đăng thêm"));
});
test("hai người cùng bấm: chỉ đăng một lần", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT });
  let go; ig.wait = new Promise((r) => (go = r));
  const a = w.press("dang", "a1"); await new Promise((r) => setTimeout(r, 20)); const b = await w.press("dang", "a1"); go(); await a;
  assert.ok(b.includes("đang đăng")); assert.deepEqual(posted(), ["c-POST", "c-STORIES"]);
});
test("Bỏ qua: không đăng", async () => { const w = world(); await w.f.receive({ id: "a1", text: TEXT }); await w.press("bo", "a1"); assert.equal(w.state(), S.SKIPPED); assert.deepEqual(posted(), []); });
test("một món vừa bán: không đăng, đưa bài mới cho xem lại; hết sạch thì thôi", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); w.stock[1][2] = "Hết hàng";
  const said = await w.press("dang", "a1"); assert.deepEqual(posted(), []); assert.ok(said.includes("đã hết hàng")); assert.equal(w.state(), S.WAIT); assert.equal(w.sent[0].components.length, 1);
  await w.press("dang", "a1"); assert.equal(posted().length, 2); assert.ok(!ig.calls[0][2].caption.includes("Ikea"));
  const v = world(); await v.f.receive({ id: "a1", text: TEXT }); v.stock.forEach((r) => (r[2] = "Hết hàng")); await v.press("dang", "a1"); assert.equal(v.state(), S.SKIPPED); assert.deepEqual(posted(), []);
});
test("giá, chữ hoặc ảnh đổi sau khi xem trước: không đăng, phải xem lại rồi mới đăng", async () => {
  for (const doi of [(w) => (w.stock[0][23] = "900.000"), (w) => (w.stock[0][6] = "Tên khác"), (w) => (w.stock[0][9] = "Mẻ viền"), (w) => (w.anh = 2)]) {
    const w = world(); await w.f.receive({ id: "a1", text: TEXT }); doi(w);
    const said = await w.press("dang", "a1"); assert.deepEqual(posted(), []); assert.ok(said.includes("vừa đổi")); assert.equal(w.state(), S.WAIT); assert.equal(w.sent[0].components.length, 1);
    await w.press("dang", "a1"); assert.equal(posted().length, 2);
  }
});
test("không hiện được bản mới thì sổ giữ dấu cũ: lần sau vẫn phải xem lại", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); w.stock[0][23] = "900.000"; w.noEdit = true;
  await w.press("dang", "a1"); assert.deepEqual(posted(), []); assert.equal(w.state(), S.WAIT);
  w.noEdit = false; assert.ok((await w.press("dang", "a1")).includes("vừa đổi")); assert.deepEqual(posted(), []);
  await w.press("dang", "a1"); assert.equal(posted().length, 2);
});
test("bấm từ kênh khác thì từ chối", async () => { const w = world(); await w.f.receive({ id: "a1", text: TEXT }); w.from = "kenh-khac"; for (const a of ["dang", "bo"]) assert.ok((await w.press(a, "a1")).includes("Chỉ duyệt được")); assert.deepEqual(posted(), []); assert.equal(w.state(), S.WAIT); });
test("mọi tin bot gửi đều không gọi tên ai; mã món có chữ lạ bị bỏ", async () => {
  const w = world(); w.stock[0][6] = "@everyone"; await w.f.receive({ id: "a1", text: TEXT }); await w.press("dang", "a1"); w.now = w.now.plus({ hours: 25 }); await w.f.sweep();
  const v = world(); v.stock.forEach((r) => (r[2] = "Hết hàng")); await v.f.receive({ id: "a1", text: TEXT });
  for (const m of [...w.sent, ...v.sent]) assert.deepEqual(m.allowedMentions, { parse: [] });
  assert.deepEqual(D.parseProposal("**X**\n~~900.000đ~~ → **500.000đ** (giảm)\nNằm kho · <@123>"), []);
  assert.equal(D.parseProposal("**X**\n~~900.000đ~~ → **500.000đ** (giảm)\nNằm kho · L'KH26032600")[0].sku, "L'KH26032600");
});
test("cùng mẫu còn cái khác thì vẫn đăng, ghi mã của cái còn", async () => {
  const w = world(); w.stock[0][2] = "Hết hàng"; w.stock.push(kho("VIĐĨ09042602", "Còn hàng", "Virgil Abloh x Prospect", "Life Itself 2021", "1.000.000"));
  await w.f.receive({ id: "a1", text: TEXT }); const said = await w.press("dang", "a1"); assert.ok(said.includes("VIĐĨ09042602: 650.000đ") && !said.includes("VIĐĨ09042601"));
});
test("Instagram từ chối trước khi đăng: nút còn nguyên, bấm lại được", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); ig.fail["tao-POST"] = igErr(400, 9004);
  const said = await w.press("dang", "a1"); assert.ok(said.includes("chưa có gì lên Instagram")); assert.equal(w.state(), S.WAIT); assert.equal(w.sent[0].components.length, 1); assert.deepEqual(posted(), []);
  ig.fail = {}; await w.press("dang", "a1"); assert.equal(w.state(), S.POSTED);
});
test("đứt mạng đúng lúc đăng: KHÔNG RÕ, không story, không đăng lại", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); ig.fail["dang-c-POST"] = igErr();
  const said = await w.press("dang", "a1"); assert.ok(said.includes("không rõ bài đã lên chưa")); assert.equal(w.state(), S.UNSURE);
  ig.fail = {}; await w.press("dang", "a1"); assert.deepEqual(posted(), ["c-POST"]);
  assert.equal(surelyNotPosted(igErr(500, 2)), false); assert.equal(surelyNotPosted(igErr(400, 4)), true);
});
test("story lỗi: bài vẫn tính là đã đăng, có báo", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); ig.fail["tao-STORIES"] = igErr(400, 100);
  const said = await w.press("dang", "a1"); assert.ok(said.includes("Story chưa lên được")); assert.equal(w.state(), S.POSTED);
});
test("sổ hỏng trước khi đăng thì không đăng", async () => { const w = world(); await w.f.receive({ id: "a1", text: TEXT }); w.sheetDown = true; await w.press("dang", "a1"); assert.deepEqual(posted(), []); });
test("shop đang tạm dừng thì không đăng", async () => { const w = world(); await w.f.receive({ id: "a1", text: TEXT }); w.paused = true; assert.ok((await w.press("dang", "a1")).includes("tạm dừng")); assert.deepEqual(posted(), []); assert.equal(w.state(), S.WAIT); });
test("2 ngày một đợt: hôm sau không gửi, hôm kia gửi; đề xuất cũ chưa bấm thì khép lại", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); await w.press("dang", "a1"); const n = w.sent.length;
  w.now = w.now.plus({ days: 1 }); await w.f.receive({ id: "a2", text: TEXT }); assert.equal(w.sent.length, n);
  w.now = w.now.plus({ days: 1 }).set({ hour: 9 }); await w.f.receive({ id: "a3", text: TEXT }); assert.equal(w.sent.length, n + 1); assert.equal(w.state(2), S.WAIT);
  w.now = w.now.plus({ days: 2 }); await w.f.receive({ id: "a4", text: TEXT }); assert.equal(w.state(2), S.REPLACED); assert.deepEqual(w.sent[n].components, []); assert.equal(w.state(3), S.WAIT);
});
test("hết 24 giờ: nhắc trả giá đúng một lần, kể cả sau khi bot khởi động lại", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); await w.press("dang", "a1"); const n = w.sent.length;
  await w.f.sweep(); assert.equal(w.sent.length, n); w.now = w.now.plus({ hours: 25 }); const g = w.make(); await g.sweep(); await g.sweep();
  assert.equal(w.sent.length, n + 1); assert.ok(w.sent[n].content.includes("đã hết 24 giờ") && w.sent[n].content.includes("IKĐÈ14052602")); assert.equal(w.state(), S.ENDED);
});
test("bot tắt giữa lúc đăng: bật lại thì báo người, không đăng lại", async () => {
  const w = world(); await w.f.receive({ id: "a1", text: TEXT }); w.tab[1][2] = S.POSTING; await w.make().sweep(); assert.equal(w.state(), S.UNSURE); assert.deepEqual(posted(), []); assert.ok(w.sent[1].content.includes("không rõ"));
});
test("đăng thử: sổ riêng, không nhắc sửa kho", async () => {
  const w = world(); await w.f.receive({ id: "a0", text: TEXT }); assert.equal(w.tabName, "FLASH_SALE");
  const v = world(); v.test = true; v.f = v.make(); await v.f.receive({ id: "a1", text: TEXT }); assert.equal(v.tabName, "FLASH_SALE_TEST");
  const said = await v.press("dang", "a1"); assert.equal(posted().length, 2); assert.ok(said.includes("bản đăng thử") && !said.includes("cột Y"));
  const n = v.sent.length; v.now = v.now.plus({ hours: 25 }); await v.f.sweep(); assert.equal(v.sent.length, n); assert.equal(v.state(), S.ENDED);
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
  const cap = (r) => D.captionOf(r.ok, DateTime.fromISO("2026-12-27T12:00")).split("\n")[2];
  assert.equal(cap(go("1.000.000", "")), "Ikea Fryebo: 650.000đ (giá gốc 1.000.000đ)");
  assert.equal(cap(go("1.200.000", "900.000 ₫")), "Ikea Fryebo: 650.000đ (giá đang bán 900.000đ)");
  assert.equal(go("800.000", "").ok[0].was, 800000); assert.equal(go("1.000.000", "650.000").ok[0].was, 1000000);
  assert.equal(go("1.000.000", "600.000").ok.length, 0); assert.equal(go("650.000", "").ok.length, 0);
});
test("lời bài: kích thước, tình trạng, tab kho kiểu cũ", () => {
  assert.equal(D.sizeText("d267mm"), "đường kính 267mm"); assert.equal(D.describe({ category: "Bình Hoa", material: "Kim loại, Thủy tinh, nhựa ABS", size: "", condition: "" }), "Bình hoa kim loại, thủy tinh, nhựa ABS."); assert.equal(D.sizeText("d381 x 685mm"), "đường kính 381 x 685mm"); assert.equal(D.describe({ category: "Đèn bàn", material: "Kim loại", size: "", condition: "Như ảnh, còn hộp,2x AA" }), "Đèn bàn kim loại. Còn hộp, 2x AA."); assert.equal(D.sizeText("Bình: 130 x 130 x 300mm\nCốc: "), "bình 130 x 130 x 300mm");
  assert.equal(D.describe({ category: "Đèn bàn", material: "Nhựa", size: "90 x 90 x 360mm", condition: "Như ảnh, không kèm pin (AA 1,2v)" }), "Đèn bàn nhựa, 90 x 90 x 360mm. Không kèm pin (AA 1,2v).");
  const r = Array(24).fill(""); r[2] = "Còn hàng"; r[4] = "Byon Carafe\n\nChất liệu: Thủy tinh\n\nPhân Loại: Cốc và Bình\n\nTình trạng: Như ảnh\n\nKích thước: 10mm"; r[11] = "BY1"; r[23] = "1.100.000";
  assert.deepEqual(D.parseTab([["Ngày"], r])[0], { sku: "BY1", stock: "Còn hàng", price: 1100000, salePrice: 0, brand: "", name: "Byon Carafe", size: "10mm", category: "Cốc và Bình", condition: "Như ảnh", material: "Thủy tinh" });
});

(async () => {
  console.log = () => {}; console.error = () => {}; let fail = 0; const out = (s) => process.stdout.write(`${s}\n`);
  for (const [n, fn] of tests) { try { await fn(); out(`  OK   ${n}`); } catch (e) { fail++; out(`  LỖI  ${n}\n       ${String(e.stack).split("\n").slice(0, 6).join("\n       ")}`); } }
  out(`\n===== KET QUA: ${tests.length - fail} pass, ${fail} fail =====`); process.exit(fail ? 1 : 0);
})();
