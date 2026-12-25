// node sorter.test.js — trang sắp xếp: link có chữ ký, ảnh bìa, ảnh đổi nền, ghi lịch, và bot đăng ĐÚNG thứ đã chọn.
// Instagram, Drive, Sheet, tool poster đều là đồ giả; sorter / plan / queue / media-server / publishJob là code thật.
const assert = require("assert");
const fs = require("fs");
const os = require("os");
const path = require("path");

const TMP = fs.mkdtempSync(path.join(os.tmpdir(), "sorter-test-"));
Object.assign(process.env, {
  RENDER_DIR: path.join(TMP, "kho"), PORT: "0", SHEET_ID_QUEUE: "Q", DISCORD_TOKEN: "x",
  IG_USER_ID_MAUME: "111", FB_PAGE_TOKEN_MAUME: "t", SHEET_ID_MAUME: "K", IG_USER_ID_BURGER: "222", FB_PAGE_TOKEN_BURGER: "t", SHEET_ID_BURGER: "K", PUBLIC_BASE_URL: "http://localhost", MEDIA_PROXY_TOKEN: "gia",
});
const SRC = path.join(__dirname, "src");
const posted = [];
const inject = (p, exports) => { const f = require.resolve(p); require.cache[f] = { id: f, filename: f, loaded: true, exports }; };
inject(path.join(SRC, "ig.js"), {
  igCreateMediaContainerWithRetry: async ({ imageUrl, videoUrl }) => { posted.push(imageUrl || videoUrl); return "c" + posted.length; },
  igCreateCarouselContainer: async () => "carousel", igPublishWithRetry: async () => "M1", igGetPermalink: async () => "https://ig/p/1",
  waitUntilFinished: async () => {}, waitAllUntilFinished: async () => {}, isRateLimitError: () => false,
});

const plan = require("./src/plan.js");
const store = require("./src/render-store.js");
const queue = require("./src/queue.js");
const { sorterUrl } = require("./src/sorter.js");
const { chay } = require("./web/dev/bot-gia.cjs");
const log = console.log;
console.log = () => {}; console.error = () => {};

let pass = 0, fail = 0;
const t = async (name, fn) => { try { await fn(); log(`  OK   ${name}`); pass++; } catch (e) { log(`  FAIL ${name}\n       ${String(e.message).split("\n").slice(0, 6).join("\n       ")}`); fail++; } };

const JPG = Buffer.concat([Buffer.from([0xff, 0xd8]), Buffer.alloc(3000, 7), Buffer.from([0xff, 0xd9])]);
const PNG = Buffer.concat([Buffer.from([0x89, 0x50, 0x4e, 0x47]), Buffer.alloc(200)]);
const MA = "nen-" + "a".repeat(32), MA2 = "nen-" + "b".repeat(32);

(async () => {
  const anh = path.join(TMP, "anh");
  for (const [sku, files] of Object.entries({ AAA1: ["1.jpg", "2.jpg", "10.jpg", "clip.mp4"], BBB2: ["1.jpg"], CCC3: ["1.jpg", "2.jpg"] })) {
    fs.mkdirSync(path.join(anh, sku), { recursive: true });
    for (const f of files) fs.writeFileSync(path.join(anh, sku, f), JPG);
    fs.writeFileSync(path.join(anh, sku, "1.cat.png"), PNG);
  }
  const PORT = 5291;
  process.env.PORT = String(PORT);
  process.env.POSTER_BASE_URL = `http://localhost:${PORT}/poster`;
  const bot = await chay(anh, { port: PORT, gio: Date.now() + 3600e3 });
  process.env.POSTER_BASE_URL = `http://localhost:${PORT}/poster`;
  const link = new URL(sorterUrl("THU"));
  const goi = (p, init, q = link.search) => fetch(`http://localhost:${PORT}/sap-xep/${p}${q}`, init);
  const post = async (p, body) => { const r = await goi(p, { method: "POST", body: JSON.stringify(body) }); return { status: r.status, ...(await r.json()) }; };
  const id = (p) => bot.ma(path.join(anh, p));
  const o = (r, c) => bot.bang[r - 1][c.charCodeAt(0) - 65];
  const dot = async () => (await goi("api/batch")).json();

  log("\n-- 1. Link và quyền --");
  await t("sai / thiếu chữ ký thì không đọc được gì", async () => {
    for (const q of ["?batch=THU", "?batch=THU&k=sai", link.search.replace("THU", "KHAC")]) assert.strictEqual((await goi("api/batch", {}, q)).status, 403);
  });
  await t("link không chứa mã bí mật của bot", () => assert(!sorterUrl("THU").includes("k=gia")));
  await t("ảnh ngoài đợt đăng: từ chối", async () => { for (const x of ["thumb", "photo", "video", "cut"]) assert.strictEqual((await goi(`api/${x}/FILE_LA`)).status, 404, x); });
  await t("không đọc được file ngoài thư mục giao diện", async () => { for (const p of ["..%2fsrc%2findex.js", "..%2f..%2fpackage.json", "%2e%2e/.env"]) assert((await goi(p)).status >= 400, p); });

  log("\n-- 2. Đọc đợt đăng --");
  await t("chưa có kế hoạch: ảnh đầu tiên làm bìa, video thứ hai, rồi các ảnh theo số", async () => {
    const d = await dot();
    assert.deepStrictEqual(d.posts.map((p) => p.sku), ["AAA1", "BBB2", "CCC3"]);
    assert.deepStrictEqual(d.posts[0].media.map((m) => m.name), ["1.jpg", "clip.mp4", "2.jpg", "10.jpg"]);
    assert(d.canCut && d.persistent && !d.posts[0].locked);
  });
  await t("video trả đúng khúc được hỏi (Safari bắt buộc)", async () => {
    const r = await goi(`api/video/${id("AAA1/clip.mp4")}`, { headers: { range: "bytes=0-99" } });
    assert.strictEqual(r.status, 206); assert.strictEqual((await r.arrayBuffer()).byteLength, 100);
    assert(/^bytes 0-99\/\d+$/.test(r.headers.get("content-range")));
  });
  await t("đường cắt: lấy từ tool poster, lần sau lấy từ đĩa; ảnh không cắt được thì báo lỗi đọc được", async () => {
    const r = await goi(`api/cut/${id("AAA1/1.jpg")}`); assert.strictEqual(r.status, 200); assert(store.has("cut", id("AAA1/1.jpg")));
    const x = await goi(`api/cut/${id("AAA1/2.jpg")}`); assert.strictEqual(x.status, 502); assert(/không tách được nền/.test((await x.json()).error));
  });

  log("\n-- 3. Lên lịch --");
  let keHoach = "";
  const bai = async (sua = {}) => (await dot()).posts.map((p) => ({ key: p.key, skip: false, order: p.media.map((m) => m.id), renders: {}, ui: { nen: null }, ...(p.locked ? { locked: true } : {}), ...sua[p.sku] }));
  await t("thiếu ảnh đổi nền trên bot: từ chối, sheet không đổi", async () => {
    const r = await post("api/save", { posts: await bai({ BBB2: { renders: { [id("BBB2/1.jpg")]: MA } } }) });
    assert.strictEqual(r.status, 409); assert.strictEqual(o(3, "J"), "DRAFT");
  });
  await t("nhận ảnh đổi nền: chỉ JPG nguyên vẹn, mã đúng dạng", async () => {
    assert.strictEqual((await goi(`api/render/${MA}`, { method: "PUT", body: JPG })).status, 200);
    assert.strictEqual((await goi(`api/render/${MA2}`, { method: "PUT", body: JPG })).status, 200);
    assert.strictEqual((await goi(`api/render/${MA}`, { method: "PUT", body: JPG.subarray(0, 2000) })).status, 400);
    assert.strictEqual((await goi(`api/render/abc`, { method: "PUT", body: JPG })).status, 400);
    assert.deepStrictEqual((await post("api/missing", { ids: [MA, "nen-" + "c".repeat(32), "../x"] })).missing, ["nen-" + "c".repeat(32)]);
  });
  await t("đổi thứ tự bài, đổi ảnh bìa, bỏ một bài: ghi đúng, trong một lệnh", async () => {
    const [a, b, c] = await bai({
      AAA1: { order: ["AAA1/2.jpg", "AAA1/clip.mp4", "AAA1/1.jpg", "AAA1/10.jpg"].map(id), renders: { [id("AAA1/2.jpg")]: MA } },
      BBB2: { skip: true },
    });
    const gio = [2, 3, 4].map((r) => o(r, "E"));
    bot.lenh.length = 0;
    const r = await post("api/save", { posts: [c, a, b] });
    assert.strictEqual(r.status, 200, r.error); assert.deepStrictEqual([r.kept, r.skipped], [2, 1]);
    assert.deepStrictEqual([o(4, "E"), o(2, "E"), o(3, "E")], gio, "giờ đăng phải theo thứ tự mới");
    assert.deepStrictEqual([o(2, "J"), o(3, "J"), o(4, "J")], ["PENDING", "CANCELLED", "PENDING"]);
    assert.strictEqual(o(2, "Q"), id("AAA1/2.jpg"));
    assert.strictEqual(o(1, "R"), "media_plan");
    assert.strictEqual(bot.lenh.filter(Array.isArray).length, 1);
    assert.deepStrictEqual(bot.daBao, ["THU"]);
  });
  await t("mở lại: còn nguyên lựa chọn; bài đã bỏ lấy lại được; đảo thứ tự lại được", async () => {
    const d = await dot();
    assert.deepStrictEqual(d.posts.map((p) => [p.sku, p.skipped, p.locked]), [["CCC3", false, false], ["AAA1", false, false], ["BBB2", true, false]]);
    assert.strictEqual(d.posts[1].media[0].name, "2.jpg"); assert.strictEqual(d.posts[1].renders[id("AAA1/2.jpg")], MA);
    const p = await bai({ AAA1: { renders: { [id("AAA1/2.jpg")]: MA }, order: d.posts[1].media.map((m) => m.id) } });
    const r = await post("api/save", { posts: p }); assert.strictEqual(r.kept, 3, r.error); assert.strictEqual(o(3, "J"), "PENDING");
    keHoach = o(2, "R");
  });
  await t("bài sắp tới giờ (dưới 2 phút) bị khoá; gửi sửa thì từ chối, gửi kèm 'locked' thì bỏ qua", async () => {
    const cu = o(4, "E"); bot.bang[3][4] = new Date(Date.now() + 60e3).toISOString();
    const d = await dot(); assert(d.posts.find((p) => p.sku === "CCC3").locked);
    const p = await bai(); assert.strictEqual((await post("api/save", { posts: p.map(({ locked: _l, ...x }) => x) })).status, 409);
    const truoc = [...bot.bang[3]];
    assert.strictEqual((await post("api/save", { posts: await bai() })).status, 200); assert.deepStrictEqual(bot.bang[3], truoc);
    bot.bang[3][4] = cu;
  });
  await t("sheet có người sửa trong lúc xếp (thêm / bớt bài): báo tải lại, không ghi gì", async () => {
    const p = await bai(); assert.strictEqual((await post("api/save", { posts: p.slice(1) })).status, 409);
    assert.strictEqual((await post("api/save", { posts: [...p, { key: "la", order: [] }] })).status, 409);
  });
  await t("giờ hẹn đã qua: dời cả loạt, giữ khoảng cách 5 phút, không đăng dồn", () => {
    const n = 1e12, m = 60e3;
    assert.deepStrictEqual(plan.liveSlots([n - 60 * m, n - 55 * m, n - 50 * m], n), [n + 2 * m, n + 7 * m, n + 12 * m]);
    assert.deepStrictEqual(plan.liveSlots([n - 5 * m, n + 30 * m], n), [n + 2 * m, n + 30 * m]);
    assert.deepStrictEqual(plan.liveSlots([n + 10 * m, n + 15 * m], n), [n + 10 * m, n + 15 * m]);
  });

  log("\n-- 4. Đăng đúng thứ đã chọn --");
  const { publishJob } = require("./src/index.js");
  const { clearBufferedFiles } = require("./src/media-server.js");
  const files = async (sku) => (await require("./src/drive.js").listMediaFiles(bot.drive, id(sku)));
  const dang = async (sku, cell) => { posted.length = 0; await publishJob({ shopKey: "MAUME", caption: "x", mediaFiles: await files(sku), drive: bot.drive, plan: plan.parsePlan(cell) }); return posted.map((u) => decodeURIComponent(new URL(u).pathname.split("/").pop())); };
  await t("ảnh bìa đã chọn lên đầu, bằng bản đổi nền; phần còn lại giữ thứ tự", async () => {
    assert.deepStrictEqual(await dang("AAA1", keHoach), [MA, id("AAA1/clip.mp4"), id("AAA1/1.jpg"), id("AAA1/10.jpg")]);
  });
  await t("không có kế hoạch, hoặc ô bị gõ bậy: ảnh bìa trước, video thứ hai", async () => {
    const cu = [id("AAA1/1.jpg"), id("AAA1/clip.mp4"), id("AAA1/2.jpg"), id("AAA1/10.jpg")];
    for (const c of ["", "abc", "{hong", '{"v":9}']) assert.deepStrictEqual(await dang("AAA1", c), cu, c);
  });
  await t("folder chỉ có video, hoặc nhiều video: không mất file nào", () => {
    const f = (...n) => n.map((name) => ({ id: name, name }));
    assert.deepStrictEqual(plan.defaultOrder(f("a.mp4", "b.mp4")).map((x) => x.id), ["a.mp4", "b.mp4"]);
    assert.deepStrictEqual(plan.defaultOrder(f("1.jpg", "2.jpg", "a.mp4", "b.mp4")).map((x) => x.id), ["1.jpg", "a.mp4", "b.mp4", "2.jpg"]);
  });
  await t("folder Drive đổi sau khi lên lịch: ảnh xoá thì bỏ, ảnh thêm thì xếp cuối", async () => {
    const f = [{ id: "a", name: "1.jpg" }, { id: "moi", name: "0.jpg" }];
    assert.deepStrictEqual(plan.orderedMedia(f, { order: ["xoa", "a"], renders: {} }).map((x) => x.mediaId), ["a", "moi"]);
  });
  await t("mất ảnh đổi nền: KHÔNG đăng bản khác, báo rõ lý do", async () => {
    fs.unlinkSync(path.join(process.env.RENDER_DIR, "render", MA));
    await assert.rejects(dang("AAA1", keHoach), /ảnh đã đổi nền không còn/); assert.strictEqual(posted.length, 0);
    bot.bang[1][17] = keHoach;
    assert((await dot()).posts.find((p) => p.sku === "AAA1").lost);
  });
  await t("dọn đĩa: chỉ xoá file quá 45 ngày", async () => {
    const cu = path.join(process.env.RENDER_DIR, "cut", id("AAA1/1.jpg")); fs.utimesSync(cu, 1, 1);
    await store.cleanup(); assert(!fs.existsSync(cu)); assert(store.has("render", MA2));
  });

  log("\n-- 5. Cất ảnh đổi nền vào folder riêng trên Drive (chạy thật file Apps Script) --");
  const DISK = path.join(process.env.RENDER_DIR, "render");
  const MA3 = "nen-" + "d".repeat(32), MA4 = "nen-" + "e".repeat(32);
  const gui = async (ma, sku = "AAA1") => { const r = await goi(`api/render/${ma}`, { method: "PUT", body: JPG }, `${link.search}&sku=${encodeURIComponent(sku)}`); return { status: r.status, ...(await r.json()) }; };
  const ten = () => [...bot.script.tep.values()].filter((f) => !f.rac).map((f) => f.ten);
  await t("Drive không nhận tài khoản dịch vụ lạ, không chia sẻ được: báo ngay lúc lên lịch, kèm email cần chia sẻ", async () => {
    process.env.DRIVE_SAVE_URL = `http://localhost:${PORT}/script`;
    process.env.GOOGLE_SERVICE_ACCOUNT_JSON_BASE64 = Buffer.from(JSON.stringify({ client_email: "ai-do@gmail.com" })).toString("base64");
    const r = await gui(MA3); assert.strictEqual(r.status, 502); assert(/chia sẻ folder đó cho ai-do@gmail.com/.test(r.error), r.error); assert.strictEqual(bot.script.chiaSe.size, 0);
    for (const f of bot.script.folder.values()) if (f.ten === "ảnh thay nền") f.rac = true;
    process.env.GOOGLE_SERVICE_ACCOUNT_JSON_BASE64 = Buffer.from(JSON.stringify({ client_email: "bot@du-an.iam.gserviceaccount.com" })).toString("base64");
  });
  await t("cất được, tên file có SKU, folder tự chia sẻ cho bot; gửi lại không tạo trùng; Google trục trặc một lượt thì tự thử lại", async () => {
    bot.script.hong = 1;
    for (const ma of [MA3, MA3, MA4]) assert.strictEqual((await gui(ma, "TRĐE0312/../x")).status, 200);
    assert.deepStrictEqual([...bot.script.chiaSe], ["bot@du-an.iam.gserviceaccount.com"]);
    assert.deepStrictEqual(ten().slice(-2), [`TRĐE0312x ${MA3}.jpg`, `TRĐE0312x ${MA4}.jpg`]);
    for (const f of bot.script.tep.values()) assert.strictEqual(bot.script.duongDan(f.folder).normalize("NFC"), "1. Ảnh/NỘI THẤT/ảnh thay nền");
    assert.strictEqual([...bot.script.folder.values()].filter((f) => f.ten === "ảnh thay nền" && !f.rac).length, 1);
  });
  await t("mở link bằng trình duyệt: báo OK; cài nhầm tài khoản (không có folder cha) thì nói rõ và không tạo folder ở chỗ khác", async () => {
    const mo = async () => (await fetch(process.env.DRIVE_SAVE_URL)).text();
    assert(/^OK\. .*1\. Ảnh \/ NỘI THẤT \/ ảnh thay nền/.test(await mo()));
    const khac = require("./web/dev/bot-gia.cjs").appsScriptGia(); khac.folder.get(khac.goc).ten = "Ảnh khác";
    const sv = require("http").createServer(khac.nhan).listen(PORT + 1); const cu = process.env.DRIVE_SAVE_URL; process.env.DRIVE_SAVE_URL = `http://localhost:${PORT + 1}/script`;
    const n = khac.folder.size, chu = await mo(), r = await gui(MA3); process.env.DRIVE_SAVE_URL = cu; sv.close();
    assert(/^CHƯA ĐƯỢC\. Không thấy folder 1\. Ảnh \/ NỘI THẤT/.test(chu), chu); assert.strictEqual(r.status, 502); assert(/tài khoản chủ folder/.test(r.error)); assert.strictEqual(khac.folder.size, n);
  });
  await t("cài bằng tài khoản chỉ có quyền XEM folder: mở link là biết ngay. Mở link trước rồi bot mới gửi: folder vẫn được chia sẻ", async () => {
    const khac = require("./web/dev/bot-gia.cjs").appsScriptGia(); khac.chiXem = true;
    const sv = require("http").createServer(khac.nhan).listen(PORT + 2); const u = `http://localhost:${PORT + 2}/script`;
    const mo = async () => (await fetch(u)).text(), chu = await mo(); assert(/^CHƯA ĐƯỢC\. Tài khoản cài script không có quyền/.test(chu), chu);
    khac.chiXem = false; assert(/^OK/.test(await mo())); assert.strictEqual(khac.chiaSe.size, 0);
    const r = await (await fetch(u, { method: "POST", body: JSON.stringify({ name: `A ${MA3}.jpg`, bot: "b@d.iam.gserviceaccount.com", data: JPG.toString("base64") }) })).json();
    sv.close(); assert(r.id, r.error); assert.deepStrictEqual([...khac.chiaSe], ["b@d.iam.gserviceaccount.com"]);
  });
  await t("bot khởi động lại, đĩa trắng: vẫn đăng đúng ảnh đổi nền, lấy từ Drive", async () => {
    const r = await post("api/save", { posts: await bai({ AAA1: { order: [id("AAA1/2.jpg")], renders: { [id("AAA1/2.jpg")]: MA3 } } }) });
    assert.strictEqual(r.status, 200, r.error);
    keHoach = bot.bang.find((x) => x[7] === "AAA1")[17]; assert(/^GD/.test(JSON.parse(keHoach).drive[MA3]));
    fs.rmSync(DISK, { recursive: true }); clearBufferedFiles([MA3]);
    delete require.cache[require.resolve("./src/render-store.js")]; // bản mới tinh: chưa biết ảnh nào nằm đâu
    const moi = require("./src/render-store.js"); assert.strictEqual(moi.driveId(MA3), undefined);
    moi.learn(plan.parsePlan(keHoach)); assert((await moi.readRender(bot.drive, MA3)).equals(JPG));
    assert.strictEqual((await dang("AAA1", keHoach))[0], MA3);
    assert(!(await dot()).posts.find((p) => p.sku === "AAA1").lost);
    assert.strictEqual((await goi(`api/render/${MA3}`)).status, 200);
  });
  await t("bạn xoá ảnh khỏi folder Drive: trang báo phải làm lại, bot không đăng bản khác", async () => {
    bot.script.tep.get(JSON.parse(keHoach).drive[MA3]).rac = true; clearBufferedFiles([MA3]);
    assert((await dot()).posts.find((p) => p.sku === "AAA1").lost);
    await assert.rejects(dang("AAA1", keHoach), /ảnh đã đổi nền không còn/); assert.strictEqual(posted.length, 0);
    assert.deepStrictEqual((await post("api/missing", { ids: [MA3, MA4] })).missing, [MA3]);
    assert.strictEqual((await gui(MA3)).status, 200); assert.deepStrictEqual((await post("api/missing", { ids: [MA3] })).missing, []);
  });
  await t("script sai link / chưa mở cho Anyone: báo lỗi đọc được, không lộ link", async () => {
    bot.script.hong = 99; const r = await gui(MA); bot.script.hong = 0;
    assert.strictEqual(r.status, 502); assert(/Who has access: Anyone/.test(r.error)); assert(!r.error.includes("/script"));
  });
  delete process.env.DRIVE_SAVE_URL;

  log("\n-- 6. Sheet cũ chưa có cột R --");
  await t("sheet chỉ 17 cột: bot vẫn đọc được; lần lưu đầu tự thêm cột; cột R có chủ thì báo, không đè", async () => {
    let cotSo = 17; const goiSheet = [];
    const gia = (r1) => ({ spreadsheets: {
      get: async () => ({ data: { sheets: [{ properties: { sheetId: 5, title: "QUEUE", gridProperties: { columnCount: cotSo } } }] } }),
      batchUpdate: async ({ requestBody }) => { goiSheet.push(requestBody.requests[0]); cotSo = 18; },
      values: {
        get: async ({ range }) => { if (/R/.test(range.split("!")[1]) && cotSo < 18) throw new Error(`Range (${range}) exceeds grid limits. Max rows: 1000, max columns: 17`); return { data: { values: range.endsWith("R1") ? (r1 ? [[r1]] : []) : [["created_at"], ["x"]] } }; },
        update: async ({ range, requestBody }) => goiSheet.push([range, requestBody.values[0][0]]),
      },
    } });
    assert.strictEqual((await queue.fetchAllJobs(gia(), { queueSheetId: "Q" })).items.length, 1);
    await queue.ensurePlanColumn(gia(), { queueSheetId: "Q" });
    assert.deepStrictEqual(goiSheet, [{ appendDimension: { sheetId: 5, dimension: "COLUMNS", length: 1 } }, ["QUEUE!R1", "media_plan"]]);
    await assert.rejects(queue.ensurePlanColumn(gia("ghi chú"), { queueSheetId: "Q" }), /đang dùng cho "ghi chú"/);
    assert.strictEqual(goiSheet.length, 2);
  });

  fs.rmSync(TMP, { recursive: true, force: true });
  log(`\n===== KET QUA: ${pass} pass, ${fail} fail =====`);
  process.exit(fail ? 1 : 0);
})().catch((e) => { log("SAP: " + e.stack); process.exit(1); });
