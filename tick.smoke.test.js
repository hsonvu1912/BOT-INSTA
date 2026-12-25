/**
 * Chay thu CA VONG TICK that cua src/index.js — 20/11/2026
 *
 * Moi thu ben ngoai la do gia: Instagram, Google Sheets/Drive, Discord, GitHub, cong cap token.
 * Rieng src/index.js, src/queue.js, src/utils.js va src/webDeploy.js la code THAT.
 * Muc dich: thay tan mat cac cho gan webDeploy khong lam hong viec dang bai, va drop xong thi
 * "Deploy & Cap nhat anh" duoc kich dung 1 lan.
 *
 * Chay:  node tick.smoke.test.js     (khong can env, khong goi mang, khong dang gi len dau ca)
 *
 * Hai phan: (1) goi thang ham tick() ma index.js xuat ra, qua nhieu tinh huong;
 * (2) tu goi lai chinh minh bang `node -r` de main() THAT chay tron duong khoi dong
 *     (login -> ready -> dang ky lenh -> webDeploy.init -> hen gio tick) voi do gia.
 */
const BOOT_MODE = process.env.SMOKE_BOOT === "1";
const path = require("path");
const assert = require("assert");
const { DateTime } = require("luxon");

for (const k of Object.keys(process.env)) if (/^(IG_USER_ID_|FB_PAGE_TOKEN_|SHEET_ID_|WEB_DEPLOY_|GH_DEPLOY_TOKEN|ALLOWED_CHANNEL_IDS)/.test(k)) delete process.env[k];
Object.assign(process.env, {
  DISCORD_TOKEN: "gia", SHEET_ID_QUEUE: "QUEUE_SHEET", DISCORD_GUILD_ID: "G",
  IG_USER_ID_MAUME: "111", FB_PAGE_TOKEN_MAUME: "tok-maume", SHEET_ID_MAUME: "KHO_MAUME",
  IG_USER_ID_BURGER: "222", FB_PAGE_TOKEN_BURGER: "tok-burger", SHEET_ID_BURGER: "KHO_BURGER",
  MEDIA_PROXY_TOKEN: "gia", PUBLIC_BASE_URL: "https://example.invalid", PORT: "0",
  MAUME_TOKEN_SECRET: "bi-mat-gia", DISCORD_ALERT_CHANNEL_ID: "ALERT",
});

const SRC = path.join(__dirname, "src");
function inject(file, exports) {
  const resolved = require.resolve(file);
  require.cache[resolved] = { id: resolved, filename: resolved, loaded: true, exports, children: [], paths: [] };
}

/* ---------- log: giu lai de soi, khong in ra cho do roi ---------- */
const logs = [];
const origLog = console.log;
console.log = (...a) => logs.push(a.join(" "));
console.error = (...a) => logs.push("ERR " + a.join(" "));
console.warn = (...a) => logs.push("WARN " + a.join(" "));
const say = (s) => origLog(s);

/* ---------- khong cho index.js tu hen gio: minh tu bam tick ---------- */
const intervals = [];
global.setInterval = (fn, ms) => { intervals.push({ fn, ms }); return 0; };

/* ---------- Google Sheets gia ---------- */
const COLS = "ABCDEFGHIJKLMNOPQR";
const Q = [["created_at", "requester_id", "requester_tag", "shop", "scheduled_time", "folder_url", "folder_id", "sku", "channel_id", "status", "attempts", "last_error", "ig_media_id", "ig_permalink", "published_at", "batch_id", "first_media_id", "media_plan"]];
const vn = (minutesFromNow) => DateTime.now().setZone("Asia/Ho_Chi_Minh").plus({ minutes: minutesFromNow }).toISO();
function addRow({ shop = "MAUME", sku, status = "PENDING", inMinutes = 60, batch = "", channel = "CH1", publishedMinAgo = null }) {
  Q.push([vn(-600 - Q.length), "U1", "user#1", shop, vn(inMinutes), "https://drive/f", "FOLDER_" + sku, sku, channel, status, "0", "", "", "", publishedMinAgo === null ? "" : vn(-publishedMinAgo), batch, "file1"]);
  return Q.length; // = rowNum
}
const setCell = (rowNum, colName, v) => { Q[rowNum - 1][Q[0].indexOf(colName)] = v; };
const cell = (rowNum, colName) => Q[rowNum - 1][Q[0].indexOf(colName)];

// Kho: bot doc range E:L => cot 0 = caption (E), cot 7 = ma (L)
const khoRow = (sku) => [`Caption cua ${sku}`, "", "", "", "", "", "", sku];
const KHO = {
  KHO_MAUME: [["NOI DUNG", "", "", "", "", "", "", "MA"], ...["AAA1", "BBB2", "DDD4", "EEE5", "FFF6", "GGG7", "HHH8"].map(khoRow)],
  KHO_BURGER: [],
};
// Burger doc F:I => cot 0 = ma, cot 3 = caption
KHO.KHO_BURGER = [["MA", "", "", "NOI DUNG"], ["CCC3", "", "", "Caption cua CCC3"]];
const khoWrites = [];
let queueReads = 0;
const fakeSheets = { spreadsheets: {
  get: async ({ fields }) => {
    if (fields && fields.includes("dataValidation")) return { data: { sheets: [{ data: [{ rowData: [{ values: [{ dataValidation: { condition: { type: "ONE_OF_LIST", values: [{ userEnteredValue: "Đã đăng" }, { userEnteredValue: "Chưa đăng" }] } } }] }] }] }] } };
    return { data: { sheets: [{ properties: { title: "Tháng 11/2026" } }, { properties: { title: "DASHBOARD" } }] } };
  },
  values: {
    get: async ({ range }) => {
      const one = /^QUEUE!A(\d+)$/.exec(range);
      if (one) return { data: { values: [[(Q[one[1] - 1] || [])[0] || ""]] } };
      if (range === "QUEUE!A:R") { queueReads++; return { data: { values: Q.map((r) => r.slice()) } }; }
      throw new Error("range la: " + range);
    },
    batchGet: async ({ spreadsheetId, ranges }) => ({ data: { valueRanges: ranges.map(() => ({ values: KHO[spreadsheetId] || [] })) } }),
    batchUpdate: async ({ requestBody }) => {
      for (const d of requestBody.data) { const m = /^QUEUE!([A-R])(\d+)$/.exec(d.range); Q[m[2] - 1][COLS.indexOf(m[1])] = d.values[0][0]; }
      return {};
    },
    update: async ({ spreadsheetId, range, requestBody }) => { khoWrites.push({ spreadsheetId, range, value: requestBody.values[0][0] }); return {}; },
    append: async () => ({}),
  },
} };

/* ---------- Instagram / Drive / media gia ---------- */
const igPublishes = [];
let mediaSeq = 0;
inject(path.join(SRC, "ig.js"), {
  igCreateMediaContainerWithRetry: async () => "container1",
  igCreateCarouselContainer: async () => "carousel1",
  igPublishWithRetry: async ({ igUserId }) => { const id = "MEDIA" + (++mediaSeq); igPublishes.push({ igUserId, id }); return id; },
  igGetPermalink: async ({ mediaId }) => `https://www.instagram.com/p/${mediaId}/`,
  waitUntilFinished: async () => {}, waitAllUntilFinished: async () => {},
  isRateLimitError: () => false,
});
inject(path.join(SRC, "drive.js"), {
  parseFolderIdFromUrl: (u) => u, getFolderName: async (_d, id) => String(id).replace("FOLDER_", "") + " ten gi do",
  deriveSkuFromFolderName: (n) => String(n).split(" ")[0],
  listMediaFiles: async () => [{ id: "file1", name: "a.jpg" }], listChildFolders: async () => [],
  driveDirectDownloadUrl: (id) => `https://example.invalid/media/${id}`,
});
inject(path.join(SRC, "media-server.js"), { createMediaHandler: () => (_req, res) => res.end(), prefetchFile: async () => {}, clearBufferedFiles: () => {} });
inject(path.join(SRC, "google.js"), { getClients: async () => ({ sheets: fakeSheets, drive: {} }) });
inject(path.join(SRC, "deploy-commands.js"), { commands: [], registerCommands: async () => 7 });
inject(path.join(__dirname, "tokenReminder.js"), { startTokenReminder: () => {}, registerTestTokenCommand: () => {}, handleTestTokenSlash: async () => {} });

/* ---------- Discord gia ---------- */
const sent = [];
class FakeClient {
  constructor() { this.handlers = {}; this.user = { tag: "GIA#0001", id: "999" }; this.ws = { ping: 1 }; this.channels = { fetch: async (id) => ({ send: async (m) => { sent.push({ id, text: typeof m === "string" ? m : m.content }); } }) }; }
  on(ev, cb) { (this.handlers[ev] = this.handlers[ev] || []).push(cb); return this; }
  async login() { for (const cb of this.handlers.ready || []) await cb(); return "ok"; }
}
inject("discord.js", { Client: FakeClient, GatewayIntentBits: { Guilds: 1 } });

/* ---------- GitHub + cong cap token gia (webDeploy la code THAT) ---------- */
const wd = require("./src/webDeploy.js");
const gh = { dispatches: [], broken: false, seq: 500 };
wd.__internal.T.sleep = async () => {};
wd.__internal.ax.defaults.adapter = async (config) => {
  const url = String(config.url); const method = String(config.method || "get").toUpperCase();
  if (gh.broken) throw Object.assign(new Error("socket hang up"), { code: "ECONNRESET" });
  const ok = (data, status = 200) => ({ status, data, headers: {}, config, statusText: "" });
  if (url.includes("/api/github-token")) return ok({ token: "ghs_gia" });
  if (method === "POST" && url.endsWith("/dispatches")) { const id = ++gh.seq; gh.dispatches.push({ id, body: typeof config.data === "string" ? JSON.parse(config.data) : config.data }); return ok({ workflow_run_id: id, html_url: "https://github.invalid/runs/" + id }); }
  if (/\/actions\/runs\/\d+\/jobs/.test(url)) return ok({ jobs: [{ steps: [{ name: "Fetch ALL data (products + images)", conclusion: "success" }] }] });
  if (/\/actions\/runs\/\d+$/.test(url)) return ok({ status: "completed", conclusion: "success" });
  if (/\/workflows\/[^/]+$/.test(url)) return ok({ name: "Deploy to Cloudflare Pages" });
  return ok({ workflow_runs: [] });
};

/* ---------- chay ---------- */
let pass = 0, fail = 0;
const step = async (name, fn) => { try { await fn(); say(`  OK   ${name}`); pass++; } catch (e) { say(`  FAIL ${name}\n       ${String(e.message).split("\n")[0]}`); fail++; } };
const turn = (n = 30) => new Promise((r) => { let i = 0; const f = () => (++i >= n ? r() : setImmediate(f)); f(); });
const flowsDone = async () => { for (let i = 0; i < 3000 && wd.__internal.activeFlows.size; i++) await turn(1); await turn(5); };
const texts = (ch) => sent.filter((m) => m.id === ch).map((m) => m.text);
const BAD = /UNHANDLED_REJECTION|UNCAUGHT_EXCEPTION|ReferenceError|is not defined|is not a function|Cannot read prop/;

// Tinh trang luc bot khoi dong: drop B1 con 1 bai cho, 1 bai Burger cho
const r2 = addRow({ sku: "AAA1", status: "SUCCESS", batch: "B1", publishedMinAgo: 5 });
const r3 = addRow({ sku: "BBB2", status: "PENDING", batch: "B1", inMinutes: 60 });
const r4 = addRow({ shop: "BURGER", sku: "CCC3", status: "PENDING", batch: "BB", inMinutes: 60, channel: "CH9" });

if (BOOT_MODE) {
  // Duoc nap bang `node -r` TRUOC src/index.js => main() that chay voi do gia. 1,5s sau soi log.
  setTimeout(() => {
    const need = [/Logged in as GIA#0001/, /\[BOOT\] BOT-INSTA/, /Registered 7 slash commands/, /\[WEBDEPLOY\] bật/, /kiểm tra mã: OK/, /Proxy :/];
    const missing = need.filter((re) => !logs.some((l) => re.test(l))).map(String);
    const bad = logs.filter((l) => BAD.test(l) || /^ERR /.test(l));
    const hasTick = intervals.some((x) => x.ms === 60000);
    const ok = !missing.length && !bad.length && hasTick && queueReads >= 1 && gh.dispatches.length === 0 && igPublishes.length === 0;
    origLog(JSON.stringify({ ok, missing, bad: bad.slice(0, 5), hasTick, queueReads, dispatches: gh.dispatches.length, published: igPublishes.length }));
    process.exit(ok ? 0 : 1);
  }, 1500);
  return;
}

(async () => {
  const { tick: realTick } = require("./src/index.js"); // main() KHONG chay khi duoc require
  const client = new FakeClient();
  const tick = async () => { await realTick({ client, sheets: fakeSheets, drive: {} }); await turn(10); };

  say("\n-- 1. Duong khoi dong THAT (main -> ready), do gia ben ngoai --");
  await step("bot khoi dong tron duong: login, dang ky lenh, webDeploy bat + thu ma OK, hen gio tick, tick dau khong dang gi", async () => {
    const { spawnSync } = require("child_process");
    const r = spawnSync(process.execPath, ["-r", __filename, path.join(SRC, "index.js")], { env: Object.assign({}, process.env, { SMOKE_BOOT: "1" }), encoding: "utf8", timeout: 30000 });
    const line = String(r.stdout || "").trim().split("\n").pop();
    assert.strictEqual(r.status, 0, "khoi dong hong: " + line + " " + String(r.stderr || "").slice(0, 300));
  });

  say("\n-- 2. Vong tick THAT cua bot, voi the gioi ben ngoai la do gia --");
  await step("tick khi chua toi gio bai nao: khong dang, khong kich deploy", async () => {
    wd.init({ client }); await turn(30);
    await tick(); await flowsDone();
    assert(queueReads >= 1, "tick khong doc QUEUE");
    assert.strictEqual(igPublishes.length, 0); assert.strictEqual(gh.dispatches.length, 0);
    assert(logs.some((l) => /\[WEBDEPLOY\] bật/.test(l)) && logs.some((l) => /kiểm tra mã: OK/.test(l)), "thieu log webDeploy");
  });

  await step("bai CUOI cua drop Mau Me toi gio => dang len IG, ghi so, ghi kho nhu cu", async () => {
    setCell(r3, "scheduled_time", vn(-1));
    await tick(); await flowsDone();
    assert.deepStrictEqual(igPublishes.map((p) => p.igUserId), ["111"]);
    assert.strictEqual(cell(r3, "status"), "SUCCESS");
    assert(cell(r3, "ig_media_id") && cell(r3, "ig_permalink") && cell(r3, "published_at"), "thieu ma bai/link/gio dang");
    assert.deepStrictEqual(khoWrites.map((w) => `${w.spreadsheetId} ${w.range} ${w.value}`), ["KHO_MAUME Tháng 11/2026!B3 Đã đăng"]);
    assert(texts("CH1").some((x) => /✅ Thành công/.test(x) && /BBB2/.test(x)), texts("CH1").join(" | "));
  });

  await step("...va NGAY SAU DO bot kich 'Deploy & Cap nhat anh' dung 1 lan (mode full, nhanh main)", async () => {
    assert.strictEqual(gh.dispatches.length, 1, "so lan kich: " + gh.dispatches.length);
    assert.deepStrictEqual(gh.dispatches[0].body, { ref: "main", inputs: { mode: "full" } });
    const t = texts("CH1");
    const iOk = t.findIndex((x) => /✅ Thành công/.test(x)), iStart = t.findIndex((x) => /Drop Màu Mè đã đăng xong/.test(x)), iDone = t.findIndex((x) => /Website đã cập nhật xong/.test(x));
    assert(iOk >= 0 && iStart > iOk && iDone > iStart, "thu tu tin sai: " + t.join(" | "));
    assert(/2 bài lên Instagram/.test(t[iStart]), t[iStart]);
  });

  await step("cac tick sau khong kich lai", async () => {
    await tick(); await tick(); await flowsDone();
    assert.strictEqual(gh.dispatches.length, 1);
  });

  await step("drop BURGER xong => dang binh thuong, KHONG dung toi web Mau Me", async () => {
    setCell(r4, "scheduled_time", vn(-1));
    await tick(); await flowsDone();
    assert.strictEqual(cell(r4, "status"), "SUCCESS");
    assert.strictEqual(igPublishes[igPublishes.length - 1].igUserId, "222");
    assert.strictEqual(gh.dispatches.length, 1);
  });

  await step("drop Mau Me bi huy not bai con lai (khong co bai nao 'vua dang') => tick sau van kich", async () => {
    addRow({ sku: "DDD4", status: "SUCCESS", batch: "B2", publishedMinAgo: 1 });
    const r6 = addRow({ sku: "EEE5", status: "PENDING", batch: "B2", inMinutes: 60 });
    await tick(); await flowsDone();
    assert.strictEqual(gh.dispatches.length, 1, "kich som khi dot con bai cho");
    setCell(r6, "status", "CANCELLED");
    await tick(); await flowsDone();
    assert.strictEqual(gh.dispatches.length, 2);
  });

  await step("bai le /ig_schedule (khong thuoc drop) => dang binh thuong, khong kich", async () => {
    const r = addRow({ sku: "HHH8", status: "PENDING", batch: "", inMinutes: -1 });
    await tick(); await flowsDone();
    assert.strictEqual(cell(r, "status"), "SUCCESS");
    assert.strictEqual(gh.dispatches.length, 2);
  });

  await step("go bien MAUME_TOKEN_SECRET => tinh nang tat, viec dang bai KHONG doi", async () => {
    const keep = process.env.MAUME_TOKEN_SECRET; delete process.env.MAUME_TOKEN_SECRET;
    try {
      const r = addRow({ sku: "FFF6", status: "PENDING", batch: "B3", inMinutes: -1 });
      await tick(); await flowsDone();
      assert.strictEqual(cell(r, "status"), "SUCCESS");
      assert.strictEqual(gh.dispatches.length, 2);
    } finally { process.env.MAUME_TOKEN_SECRET = keep; }
  });

  await step("GitHub + cong token sap hoan toan => bai van len IG, van ghi so; bot bao nguoi bam tay", async () => {
    gh.broken = true;
    const r = addRow({ sku: "GGG7", status: "PENDING", batch: "B4", inMinutes: -1, channel: "CH4" });
    await tick(); await flowsDone();
    gh.broken = false;
    assert.strictEqual(cell(r, "status"), "SUCCESS");
    assert(texts("CH4").some((x) => /✅ Thành công/.test(x)), "thieu tin thanh cong");
    assert(texts("CH4").some((x) => /CHƯA được cập nhật ảnh/.test(x) && /admin\.maume\.asia/.test(x)), texts("CH4").join(" | "));
  });

  await step("suot ca buoi: khong co loi roi tu do, khong tick nao bi bo, khong lo ma", async () => {
    const bad = logs.filter((l) => BAD.test(l) || /\[TICK\] Skipped/.test(l));
    assert.strictEqual(bad.length, 0, bad.join(" | "));
    assert.strictEqual(igPublishes.length, 5, "so bai len IG: " + igPublishes.length);
    assert(!logs.concat(sent.map((m) => m.text)).join("\n").includes("bi-mat-gia"), "lo ma trong log/tin");
  });

  say(`\n===== KET QUA: ${pass} pass, ${fail} fail =====`);
  if (fail) say("--- log cua bot ---\n" + logs.slice(-40).join("\n"));
  process.exit(fail ? 1 : 0);
})().catch((e) => { say("SMOKE SAP: " + (e && e.stack || e)); say(logs.slice(-30).join("\n")); process.exit(1); });
