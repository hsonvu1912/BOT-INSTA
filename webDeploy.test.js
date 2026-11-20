/**
 * Bo test cho src/webDeploy.js — 20/11/2026
 *
 * Chay:  node webDeploy.test.js
 * Khong can env, khong goi mang that: GitHub + cong cap token + Discord deu la do gia,
 * dong ho cung gia (T.sleep nhay thoi gian) nen ca luong 45 phut chay trong vai mili-giay.
 */
process.env.MAUME_TOKEN_SECRET = "bi-mat-test-0123456789abcdef";
process.env.DISCORD_ALERT_CHANNEL_ID = "ALERT";
delete process.env.GH_DEPLOY_TOKEN;

const assert = require("assert");
const wd = require("./src/webDeploy.js");
const { ax, T, batchState, activeFlows, evaluate, isOpenStatus, runFlow, resetForTest } = wd.__internal;

let pass = 0, fail = 0;
const t = (n, f) => { try { f(); console.log(`  OK   ${n}`); pass++; } catch (e) { console.log(`  FAIL ${n}\n       ${String(e.message).split("\n")[0]}`); fail++; } };
const ta = async (n, f) => { try { await f(); console.log(`  OK   ${n}`); pass++; } catch (e) { console.log(`  FAIL ${n}\n       ${String(e.message).split("\n")[0]}`); fail++; } };

/* ---------- dong ho gia ---------- */
let clock = Date.parse("2026-11-21T03:45:00Z"); // 10:45 VN
T.now = () => clock;
T.sleep = async (ms) => { clock += ms; };
const iso = (msAgo) => new Date(clock - msAgo).toISOString();
const MIN = 60000, H = 3600000;

/* ---------- bat log de soi bi mat ---------- */
const logs = [];
const origLog = console.log, origErr = console.error;
function captureLogs() { console.log = (...a) => { logs.push(a.join(" ")); }; console.error = (...a) => { logs.push(a.join(" ")); }; }
function releaseLogs() { console.log = origLog; console.error = origErr; }

/* ---------- Discord gia ---------- */
function fakeClient({ failSend = false } = {}) {
  const sent = [];
  return {
    sent,
    channels: { fetch: async (id) => ({ send: async (o) => { if (failSend) throw new Error("Missing Access"); sent.push({ id, text: o.content, mentions: o.allowedMentions }); } }) },
  };
}

/* ---------- GitHub + cong token gia ---------- */
// Moi khoa la mot hang doi phan hoi; phan tu cuoi duoc lap lai mai.
function backend(script) {
  const calls = [];
  const q = {};
  for (const k of Object.keys(script)) q[k] = Array.isArray(script[k]) ? script[k].slice() : [script[k]];
  const next = (k) => { const arr = q[k]; if (!arr || !arr.length) return { status: 500, data: { message: "khong co kich ban cho " + k } }; return arr.length > 1 ? arr.shift() : arr[0]; };
  ax.defaults.adapter = async (config) => {
    const url = String(config.url); const method = String(config.method || "get").toUpperCase();
    let key;
    if (url.includes("/api/github-token")) key = "token";
    else if (method === "POST" && url.endsWith("/dispatches")) key = "dispatch";
    else if (/\/actions\/runs\/\d+\/jobs/.test(url)) key = "jobs";
    else if (/\/actions\/runs\/\d+$/.test(url)) key = "run";
    else if (/\/workflows\/[^/]+\/runs\?/.test(url)) key = "list";
    else if (/\/workflows\/[^/]+$/.test(url)) key = "workflow";
    else key = "khac";
    calls.push({ key, method, url, auth: config.headers && (config.headers.Authorization || config.headers.authorization), secret: config.params && config.params.secret });
    const r = next(key);
    if (r && r.throwCode) { const e = new Error("socket hang up"); e.code = r.throwCode; throw e; }
    return { status: r.status, data: r.data, headers: r.headers || {}, config, statusText: "" };
  };
  const count = (k) => calls.filter((c) => c.key === k).length;
  return { calls, count };
}
const TOKEN_OK = { status: 200, data: { token: "ghs_tokengia" } };
const DISPATCH_200 = (id) => ({ status: 200, data: { workflow_run_id: id, html_url: `https://github.com/hsonvu1912/maume/actions/runs/${id}` } });
const RUN = (status, conclusion) => ({ status: 200, data: { status, conclusion: conclusion || null } });
const JOBS_FULL = { status: 200, data: { jobs: [{ steps: [{ name: "Fetch ALL data (products + images)", conclusion: "success" }] }] } };
const JOBS_PRODUCTS = { status: 200, data: { jobs: [{ steps: [{ name: "Fetch ALL data (products + images)", conclusion: "skipped" }] }] } };

const row = (rowNum, status, o = {}) => Object.assign({ rowNum, shop: "MAUME", batch_id: "B1", status, published_at: status === "SUCCESS" ? iso(2 * MIN) : "", channel_id: "CH1", sku: "SKU" + rowNum }, o);
const batch = (o = {}) => Object.assign({ batchId: "B1", shop: "MAUME", total: 3, open: 0, success: 3, gaveUp: 0, lastPublishedMs: clock - MIN, channelId: "CH1", viaRestart: false }, o);
const settle = async () => { for (let i = 0; i < 2000 && activeFlows.size; i++) await new Promise((r) => setImmediate(r)); assert.strictEqual(activeFlows.size, 0, "luong khong ket thuc"); };

(async () => {
  console.log("\n-- A. Trang thai nao con 'mo' --");
  t("DRAFT/PENDING/RUNNING/FAILED/RETRYING la mo", () => { for (const s of ["DRAFT", "PENDING", "RUNNING", "FAILED", "RETRYING (2/3)"]) assert(isOpenStatus(s), s); });
  t("SUCCESS/CANCELLED/CANCELLED_DUP/GIVE_UP/REPOSTED/chu go tay la da khep", () => { for (const s of ["SUCCESS", "CANCELLED", "CANCELLED_DUP", "GIVE_UP", "REPOSTED", "HUỶ", ""]) assert(!isOpenStatus(s), s); });

  console.log("\n-- B. Phat hien 'drop xong' --");
  resetForTest();
  t("con bai PENDING => chua kich", () => assert.strictEqual(evaluate([row(2, "SUCCESS"), row(3, "PENDING")]).length, 0));
  t("het bai mo => kich DUNG 1 lan", () => { const d = evaluate([row(2, "SUCCESS"), row(3, "SUCCESS")]); assert.strictEqual(d.length, 1); assert.strictEqual(d[0].viaRestart, false); assert.strictEqual(d[0].success, 2); });
  t("quet lai khong kich lan hai", () => assert.strictEqual(evaluate([row(2, "SUCCESS"), row(3, "SUCCESS")]).length, 0));
  resetForTest();
  t("bai le (khong batch) va shop khac bi bo qua", () => {
    evaluate([row(2, "PENDING", { batch_id: "" }), row(3, "PENDING", { shop: "BURGER", batch_id: "BB" })]);
    const d = evaluate([row(2, "SUCCESS", { batch_id: "" }), row(3, "SUCCESS", { shop: "BURGER", batch_id: "BB" })]);
    assert.strictEqual(d.length, 0); assert.strictEqual(batchState.size, 0);
  });
  resetForTest();
  t("bai cuoi GIVE_UP nhung da co bai len IG => van kich, dem 1 bai loi", () => {
    evaluate([row(2, "SUCCESS"), row(3, "FAILED")]);
    const d = evaluate([row(2, "SUCCESS"), row(3, "GIVE_UP")]);
    assert.strictEqual(d.length, 1); assert.strictEqual(d[0].gaveUp, 1); assert.strictEqual(d[0].success, 1);
  });
  resetForTest();
  t("ca dot bi huy (0 bai len IG) => khong kich", () => { evaluate([row(2, "PENDING"), row(3, "PENDING")]); assert.strictEqual(evaluate([row(2, "CANCELLED"), row(3, "CANCELLED")]).length, 0); });
  resetForTest();
  t("DRAFT chua bam Done giu dot o trang thai mo", () => assert.strictEqual(evaluate([row(2, "SUCCESS"), row(3, "DRAFT")]).length, 0));
  resetForTest();
  t("bot vua restart, bai cuoi dang 5 phut truoc => kich (viaRestart)", () => { const d = evaluate([row(2, "SUCCESS", { published_at: iso(5 * MIN) })]); assert.strictEqual(d.length, 1); assert.strictEqual(d[0].viaRestart, true); });
  resetForTest();
  t("bot vua restart, drop cu 2 ngay => KHONG kich (khong deploy lai chuyen cu)", () => assert.strictEqual(evaluate([row(2, "SUCCESS", { published_at: iso(48 * H) })]).length, 0));
  resetForTest();
  t("bot vua restart, 72 dot cu trong sheet => 0 lan kich", () => {
    const items = []; for (let b = 0; b < 72; b++) for (let i = 0; i < 15; i++) items.push(row(b * 100 + i, "SUCCESS", { batch_id: "OLD" + b, published_at: iso((b + 1) * 24 * H) }));
    assert.strictEqual(evaluate(items).length, 0);
  });
  resetForTest();
  t("bot vua restart, dong SUCCESS thieu published_at => khong kich bua", () => assert.strictEqual(evaluate([row(2, "SUCCESS", { published_at: "" })]).length, 0));
  resetForTest();
  t("dong mo bi bo quen roi don tay sau 7 tieng => khong deploy muon", () => { evaluate([row(2, "SUCCESS", { published_at: iso(7 * H) }), row(3, "DRAFT")]); assert.strictEqual(evaluate([row(2, "SUCCESS", { published_at: iso(7 * H) }), row(3, "CANCELLED")]).length, 0); });
  resetForTest();
  t("duong nhanh: bai vua dang trong tick (RAM con PENDING) duoc tinh la xong", () => {
    evaluate([row(2, "SUCCESS"), row(3, "PENDING")]);
    const d = evaluate([row(2, "SUCCESS"), row(3, "PENDING")], { publishedRowNums: new Set([3]), onlyBatchId: "B1" });
    assert.strictEqual(d.length, 1); assert.strictEqual(d[0].success, 2);
  });
  resetForTest();
  t("duong nhanh: con bai khac dang cho => chua kich", () => {
    const items = [row(2, "PENDING"), row(3, "PENDING")];
    evaluate(items);
    assert.strictEqual(evaluate(items, { publishedRowNums: new Set([2]), onlyBatchId: "B1" }).length, 0);
  });
  resetForTest();
  t("dot duoc mo lai (dang bu) roi xong lan nua => kich lai", () => {
    evaluate([row(2, "PENDING")]); assert.strictEqual(evaluate([row(2, "SUCCESS")]).length, 1);
    assert.strictEqual(evaluate([row(2, "SUCCESS"), row(3, "PENDING")]).length, 0);
    assert.strictEqual(evaluate([row(2, "SUCCESS"), row(3, "SUCCESS")]).length, 1);
  });
  resetForTest();
  t("kenh bao tin = kenh xuat hien nhieu nhat trong dot", () => {
    evaluate([row(2, "PENDING", { channel_id: "A" }), row(3, "PENDING", { channel_id: "B" }), row(4, "PENDING", { channel_id: "B" })]);
    const d = evaluate([row(2, "SUCCESS", { channel_id: "A" }), row(3, "SUCCESS", { channel_id: "B" }), row(4, "SUCCESS", { channel_id: "B" })]);
    assert.strictEqual(d[0].channelId, "B");
  });

  captureLogs();
  console.log = (...a) => { logs.push(a.join(" ")); };
  const say = (s) => origLog(s);

  say("\n-- C. Luong kich + theo doi --");
  const run = async (name, fn) => { await ta(name, fn); };
  const withLogs = async (name, fn) => { try { await fn(); origLog(`  OK   ${name}`); pass++; } catch (e) { origLog(`  FAIL ${name}\n       ${String(e.message).split("\n")[0]}`); fail++; } };

  await withLogs("binh thuong: kich 1 lan, cho queued -> in_progress -> xong, bao 2 tin", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, dispatch: DISPATCH_200(111), run: [RUN("queued"), RUN("in_progress"), RUN("completed", "success")], jobs: JOBS_FULL });
    const c = fakeClient();
    await runFlow(c, batch());
    assert.strictEqual(be.count("dispatch"), 1);
    const body = be.calls.find((x) => x.key === "dispatch");
    assert(body.url.endsWith("/repos/hsonvu1912/maume/actions/workflows/deploy-cloudflare.yml/dispatches"), body.url);
    assert.strictEqual(c.sent.length, 2, "so tin: " + c.sent.length);
    assert(/đã đăng xong/.test(c.sent[0].text) && /Deploy & Cập nhật ảnh/.test(c.sent[0].text), c.sent[0].text);
    assert(/đã cập nhật xong/.test(c.sent[1].text) && /runs\/111/.test(c.sent[1].text), c.sent[1].text);
    assert.strictEqual(c.sent[0].id, "CH1");
    assert.deepStrictEqual(c.sent[0].mentions, { parse: [] });
  });

  await withLogs("lenh dispatch gui dung mode=full tren nhanh main", async () => {
    resetForTest();
    let seen = null;
    backend({ token: TOKEN_OK, dispatch: DISPATCH_200(5), run: RUN("completed", "success"), jobs: JOBS_FULL });
    const orig = ax.defaults.adapter;
    ax.defaults.adapter = async (config) => { if (String(config.url).endsWith("/dispatches")) seen = typeof config.data === "string" ? JSON.parse(config.data) : config.data; return orig(config); };
    await runFlow(fakeClient(), batch());
    assert.deepStrictEqual(seen, { ref: "main", inputs: { mode: "full" } });
  });

  await withLogs("API doi cu tra 204 khong kem id => tu do run cua Bot, bo qua run cua nguoi", async () => {
    resetForTest();
    const created = new Date(clock).toISOString();
    const be = backend({ token: TOKEN_OK, dispatch: { status: 204, data: "" },
      list: { status: 200, data: { workflow_runs: [
        { id: 900, actor: { type: "User", login: "hsonvu1912" }, created_at: created, html_url: "u900", status: "queued" },
        { id: 901, actor: { type: "Bot", login: "maume-auto-deploy[bot]" }, created_at: created, html_url: "https://x/901", status: "queued" }] } },
      run: RUN("completed", "success"), jobs: JOBS_FULL });
    const c = fakeClient();
    await runFlow(c, batch());
    assert(be.calls.some((x) => x.key === "run" && /runs\/901$/.test(x.url)), "khong theo doi run 901");
    assert(/x\/901/.test(c.sent[1].text), c.sent[1].text);
  });

  await withLogs("dong ho may bot lech 5 phut so voi GitHub => van do dung run (dung gio GitHub)", async () => {
    resetForTest();
    const ghNow = clock - 5 * MIN; // GitHub "cham" hon may bot 5 phut
    const be = backend({ token: TOKEN_OK, dispatch: { status: 204, data: "", headers: { date: new Date(ghNow).toUTCString() } },
      list: { status: 200, data: { workflow_runs: [
        { id: 800, actor: { type: "Bot" }, created_at: new Date(ghNow - 3 * MIN).toISOString(), html_url: "https://x/800", status: "completed" },
        { id: 801, actor: { type: "Bot" }, created_at: new Date(ghNow + 2000).toISOString(), html_url: "https://x/801", status: "queued" }] } },
      run: RUN("completed", "success"), jobs: JOBS_FULL });
    const c = fakeClient();
    await runFlow(c, batch());
    assert(be.calls.some((x) => x.key === "run" && /runs\/801$/.test(x.url)), "khong theo doi run 801: " + be.calls.filter((x) => x.key === "run").map((x) => x.url).join(","));
    assert(/x\/801/.test(c.sent[1].text), c.sent[1].text);
  });

  await withLogs("run hien cham (lan do thu 4 moi thay) => van bat duoc", async () => {
    resetForTest();
    const created = new Date(clock).toISOString();
    const empty = { status: 200, data: { workflow_runs: [] } };
    backend({ token: TOKEN_OK, dispatch: { status: 204, data: "" },
      list: [empty, empty, empty, { status: 200, data: { workflow_runs: [{ id: 810, actor: { type: "Bot" }, created_at: created, html_url: "https://x/810", status: "queued" }] } }],
      run: RUN("completed", "success"), jobs: JOBS_FULL });
    const c = fakeClient();
    await runFlow(c, batch());
    assert(/x\/810/.test(c.sent[1].text), c.sent[1].text);
  });

  await withLogs("204 va khong tim thay run => bao da gui lenh nhung khong theo doi duoc", async () => {
    resetForTest();
    backend({ token: TOKEN_OK, dispatch: { status: 204, data: "" }, list: { status: 200, data: { workflow_runs: [] } } });
    const c = fakeClient();
    await runFlow(c, batch());
    assert.strictEqual(c.sent.length, 2);
    assert(/không tìm được lần chạy/.test(c.sent[1].text), c.sent[1].text);
  });

  await withLogs("BAY 1: run bi the cho (cancelled) => kich lai, xong thi noi ro da kich lai", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, dispatch: [DISPATCH_200(1), DISPATCH_200(2)], run: [RUN("queued"), RUN("completed", "cancelled"), RUN("in_progress"), RUN("completed", "success")], jobs: JOBS_FULL });
    const c = fakeClient();
    await runFlow(c, batch());
    assert.strictEqual(be.count("dispatch"), 2);
    assert(/kích lại 1 lần/.test(c.sent[c.sent.length - 1].text), c.sent[c.sent.length - 1].text);
    assert(/runs\/2/.test(c.sent[c.sent.length - 1].text));
  });

  await withLogs("bi huy mai => dung sau 6 lan, bao nguoi bam tay", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, dispatch: DISPATCH_200(7), run: RUN("completed", "cancelled") });
    const c = fakeClient();
    await runFlow(c, batch());
    assert.strictEqual(be.count("dispatch"), 6);
    const last = c.sent[c.sent.length - 1].text;
    assert(/CHƯA được cập nhật ảnh/.test(last) && /bị huỷ 6 lần/.test(last) && /admin\.maume\.asia/.test(last), last);
  });

  await withLogs("deploy that bai (failure) => bao loi kem link, khong kich lai", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, dispatch: DISPATCH_200(8), run: RUN("completed", "failure") });
    const c = fakeClient();
    await runFlow(c, batch());
    assert.strictEqual(be.count("dispatch"), 1);
    assert(/CHƯA được cập nhật ảnh/.test(c.sent[1].text) && /failure/.test(c.sent[1].text) && /runs\/8/.test(c.sent[1].text), c.sent[1].text);
  });

  await withLogs("ma sai (cong tra 401) => bao ro, KHONG goi GitHub, khong thu lai vo ich", async () => {
    resetForTest();
    const be = backend({ token: { status: 401, data: { error: "Unauthorized" } } });
    const c = fakeClient();
    await runFlow(c, batch());
    assert.strictEqual(be.count("token"), 1); assert.strictEqual(be.count("dispatch"), 0);
    assert(/MAUME_TOKEN_SECRET sai/.test(c.sent[1].text), c.sent[1].text);
  });

  await withLogs("cong admin tra trang loi HTML (1102) 2 lan roi on => van chay", async () => {
    resetForTest();
    const be = backend({ token: [{ status: 200, data: "<html>Worker exceeded resource limits</html>" }, { status: 503, data: "<html>" }, TOKEN_OK], dispatch: DISPATCH_200(9), run: RUN("completed", "success"), jobs: JOBS_FULL });
    const c = fakeClient();
    await runFlow(c, batch());
    assert.strictEqual(be.count("token"), 3); assert.strictEqual(be.count("dispatch"), 1);
    assert(/đã cập nhật xong/.test(c.sent[1].text));
  });

  await withLogs("BAY 2: token het han giua chung (GitHub 401) => lay token moi roi di tiep", async () => {
    resetForTest();
    const be = backend({ token: [TOKEN_OK, { status: 200, data: { token: "ghs_tokenmoi" } }], dispatch: DISPATCH_200(10), run: [{ status: 401, data: { message: "Bad credentials" } }, RUN("completed", "success")], jobs: JOBS_FULL });
    const c = fakeClient();
    await runFlow(c, batch());
    assert.strictEqual(be.count("token"), 2);
    const runCalls = be.calls.filter((x) => x.key === "run");
    assert.strictEqual(runCalls[1].auth, "Bearer ghs_tokenmoi");
    assert(/đã cập nhật xong/.test(c.sent[1].text));
  });

  await withLogs("mat mang vai lan khi theo doi => van cho duoc toi luc xong", async () => {
    resetForTest();
    backend({ token: TOKEN_OK, dispatch: DISPATCH_200(11), run: [{ throwCode: "ECONNRESET" }, { throwCode: "ETIMEDOUT" }, { status: 502, data: "" }, RUN("completed", "success")], jobs: JOBS_FULL });
    const c = fakeClient();
    await runFlow(c, batch());
    assert(/đã cập nhật xong/.test(c.sent[1].text), c.sent[1].text);
  });

  await withLogs("mat lien lac han voi GitHub => bao nguoi, khong treo mai", async () => {
    resetForTest();
    backend({ token: TOKEN_OK, dispatch: DISPATCH_200(12), run: { throwCode: "ECONNRESET" } });
    const c = fakeClient();
    await runFlow(c, batch());
    assert(/mất liên lạc/.test(c.sent[1].text), c.sent[1].text);
  });

  await withLogs("Discord khong gui duoc => luong van kich deploy, khong nem loi", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, dispatch: DISPATCH_200(13), run: RUN("completed", "success"), jobs: JOBS_FULL });
    await runFlow(fakeClient({ failSend: true }), batch());
    assert.strictEqual(be.count("dispatch"), 1);
  });

  await withLogs("GitHub tu choi (404/422) => 1 lan goi, bao ma loi", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, dispatch: { status: 404, data: { message: "Not Found" } } });
    const c = fakeClient();
    await runFlow(c, batch());
    assert.strictEqual(be.count("dispatch"), 1);
    assert(/HTTP 404/.test(c.sent[1].text), c.sent[1].text);
  });

  await withLogs("GitHub 502 roi 200 => tu thu lai", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, dispatch: [{ status: 502, data: "" }, DISPATCH_200(14)], run: RUN("completed", "success"), jobs: JOBS_FULL });
    const c = fakeClient();
    await runFlow(c, batch());
    assert.strictEqual(be.count("dispatch"), 2);
    assert(/đã cập nhật xong/.test(c.sent[1].text));
  });

  await withLogs("qua 45 phut chua xong => bao nguoi", async () => {
    resetForTest();
    backend({ token: TOKEN_OK, dispatch: DISPATCH_200(15), run: RUN("in_progress") });
    const c = fakeClient();
    await runFlow(c, batch());
    assert(/vẫn chưa xong/.test(c.sent[1].text), c.sent[1].text);
  });

  await withLogs("run xong nhung KHONG quet anh (theo doi nham loai) => khong bao 'xong' gia", async () => {
    resetForTest();
    backend({ token: TOKEN_OK, dispatch: DISPATCH_200(16), run: RUN("completed", "success"), jobs: JOBS_PRODUCTS });
    const c = fakeClient();
    await runFlow(c, batch());
    assert(/CHƯA được cập nhật ảnh/.test(c.sent[1].text) && /không phải loại quét ảnh/.test(c.sent[1].text), c.sent[1].text);
  });

  await withLogs("tin mo dau neu ro so bai len IG va so bai loi", async () => {
    resetForTest();
    backend({ token: TOKEN_OK, dispatch: DISPATCH_200(17), run: RUN("completed", "success"), jobs: JOBS_FULL });
    const c = fakeClient();
    await runFlow(c, batch({ success: 21, gaveUp: 1, total: 22 }));
    assert(/21 bài lên Instagram/.test(c.sent[0].text) && /1 bài lỗi/.test(c.sent[0].text) && /Màu Mè/.test(c.sent[0].text), c.sent[0].text);
  });

  say("\n-- D. Bot restart giua chung --");
  const listWith = (r) => ({ status: 200, data: { workflow_runs: r ? [Object.assign({ actor: { type: "Bot" }, created_at: new Date(clock).toISOString(), html_url: "https://x/" + r.id }, r)] : [] } });

  await withLogs("ban truoc da kich va deploy da XONG => im lang, khong kich, khong nhan tin", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, list: listWith({ id: 50, status: "completed", conclusion: "success" }) });
    const c = fakeClient();
    await runFlow(c, batch({ viaRestart: true }));
    assert.strictEqual(be.count("dispatch"), 0); assert.strictEqual(c.sent.length, 0);
  });

  await withLogs("ban truoc da kich, deploy DANG chay => theo doi tiep, bao xong, khong kich lai", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, list: listWith({ id: 51, status: "in_progress", conclusion: null }), run: RUN("completed", "success"), jobs: JOBS_FULL });
    const c = fakeClient();
    await runFlow(c, batch({ viaRestart: true }));
    assert.strictEqual(be.count("dispatch"), 0);
    assert.strictEqual(c.sent.length, 1); assert(/đã cập nhật xong/.test(c.sent[0].text) && /x\/51/.test(c.sent[0].text), c.sent[0].text);
  });

  await withLogs("run cua ban truoc bi huy => kich moi", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, list: listWith({ id: 52, status: "completed", conclusion: "cancelled" }), dispatch: DISPATCH_200(53), run: RUN("completed", "success"), jobs: JOBS_FULL });
    await runFlow(fakeClient(), batch({ viaRestart: true }));
    assert.strictEqual(be.count("dispatch"), 1);
  });

  await withLogs("chua ai kich (bot chet truoc khi kip) => kich", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, list: listWith(null), dispatch: DISPATCH_200(54), run: RUN("completed", "success"), jobs: JOBS_FULL });
    await runFlow(fakeClient(), batch({ viaRestart: true }));
    assert.strictEqual(be.count("dispatch"), 1);
  });

  await withLogs("khong hoi duoc GitHub luc restart => van kich (thua con hon thieu)", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, list: { throwCode: "ECONNRESET" }, dispatch: DISPATCH_200(55), run: RUN("completed", "success"), jobs: JOBS_FULL });
    await runFlow(fakeClient(), batch({ viaRestart: true }));
    assert.strictEqual(be.count("dispatch"), 1);
  });

  say("\n-- E. Cong vao cua index.js --");
  await withLogs("reconcile: drop vua xong => 1 lan deploy; quet lai + afterPublish khong kich trung", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, dispatch: DISPATCH_200(60), run: RUN("completed", "success"), jobs: JOBS_FULL });
    const c = fakeClient();
    wd.reconcile({ client: c, items: [row(2, "SUCCESS"), row(3, "PENDING")] });
    wd.afterPublish({ client: c, items: [row(2, "SUCCESS"), row(3, "PENDING")], publishedRowNums: new Set([3]), job: row(3, "PENDING") });
    wd.reconcile({ client: c, items: [row(2, "SUCCESS"), row(3, "SUCCESS")] });
    wd.reconcile({ client: c, items: [row(2, "SUCCESS"), row(3, "SUCCESS")] });
    await settle();
    assert.strictEqual(be.count("dispatch"), 1);
    assert.strictEqual(c.sent.length, 2);
  });

  await withLogs("hai drop xong sat nhau => gop, chi 1 lan deploy (khong tu huy run cua nhau)", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, dispatch: DISPATCH_200(61), run: [RUN("in_progress"), RUN("in_progress"), RUN("completed", "success")], jobs: JOBS_FULL });
    const c = fakeClient();
    const a = [row(2, "PENDING"), row(12, "PENDING", { batch_id: "B2", channel_id: "CH2" })];
    wd.reconcile({ client: c, items: a });
    wd.reconcile({ client: c, items: [row(2, "SUCCESS"), row(12, "SUCCESS", { batch_id: "B2", channel_id: "CH2" })] });
    await settle();
    assert.strictEqual(be.count("dispatch"), 1);
    assert(c.sent.some((m) => m.id === "CH2" && /đang được cập nhật ảnh sẵn/.test(m.text)), JSON.stringify(c.sent.map((m) => m.id)));
    assert(c.sent.some((m) => m.id === "CH2" && /Website đã cập nhật xong/.test(m.text)), "kenh cua drop duoc gop khong nhan tin ket qua");
    assert(c.sent.some((m) => m.id === "CH1" && /Website đã cập nhật xong/.test(m.text)), "kenh cua drop dau khong nhan tin ket qua");
  });

  await withLogs("bai le khong batch => afterPublish khong lam gi", async () => {
    resetForTest();
    const be = backend({ token: TOKEN_OK, dispatch: DISPATCH_200(62) });
    wd.afterPublish({ client: fakeClient(), items: [row(2, "PENDING", { batch_id: "" })], publishedRowNums: new Set([2]), job: row(2, "PENDING", { batch_id: "" }) });
    await settle();
    assert.strictEqual(be.calls.length, 0);
  });

  await withLogs("du lieu rac (items null, job thieu) => khong nem loi", async () => {
    resetForTest();
    backend({});
    wd.reconcile({ client: fakeClient(), items: null });
    wd.reconcile({ client: null, items: [{}] });
    wd.afterPublish({ client: fakeClient(), items: undefined, publishedRowNums: null, job: null });
    wd.afterPublish({});
    await settle();
  });

  await withLogs("thieu ma => tinh nang TAT han: khong goi mang, khong nhan tin", async () => {
    resetForTest();
    const keep = process.env.MAUME_TOKEN_SECRET; delete process.env.MAUME_TOKEN_SECRET;
    try {
      const be = backend({ token: TOKEN_OK, dispatch: DISPATCH_200(63) });
      const c = fakeClient();
      assert.strictEqual(wd.isEnabled(), false);
      wd.init({ client: c });
      wd.reconcile({ client: c, items: [row(2, "SUCCESS", { published_at: iso(MIN) })] });
      wd.afterPublish({ client: c, items: [row(2, "PENDING")], publishedRowNums: new Set([2]), job: row(2, "PENDING") });
      await settle(); await new Promise((r) => setImmediate(r));
      assert.strictEqual(be.calls.length, 0); assert.strictEqual(c.sent.length, 0);
      assert(logs.some((l) => /TẮT/.test(l)), "khong log TAT");
    } finally { process.env.MAUME_TOKEN_SECRET = keep; }
  });

  await withLogs("init: thu ma luc khoi dong, OK thi log; goi 2 lan chi thu 1 lan", async () => {
    resetForTest(); logs.length = 0;
    const be = backend({ token: TOKEN_OK, workflow: { status: 200, data: { name: "Deploy to Cloudflare Pages" } } });
    const c = fakeClient();
    wd.init({ client: c }); wd.init({ client: c });
    for (let i = 0; i < 50; i++) await new Promise((r) => setImmediate(r));
    assert.strictEqual(be.count("workflow"), 1);
    assert(logs.some((l) => /kiểm tra mã: OK/.test(l)), logs.join(" | "));
    assert.strictEqual(c.sent.length, 0);
  });

  await withLogs("init: ma hong => bao kenh canh bao NGAY luc khoi dong (khong doi toi ngay drop)", async () => {
    resetForTest(); logs.length = 0;
    backend({ token: { status: 401, data: {} } });
    const c = fakeClient();
    wd.init({ client: c });
    for (let i = 0; i < 50; i++) await new Promise((r) => setImmediate(r));
    assert.strictEqual(c.sent.length, 1); assert.strictEqual(c.sent[0].id, "ALERT");
    assert(/KHÔNG hoạt động/.test(c.sent[0].text) && /MAUME_TOKEN_SECRET sai/.test(c.sent[0].text), c.sent[0].text);
  });

  await withLogs("init: cong admin nghen luc khoi dong roi on lai => KHONG bao dong oan", async () => {
    resetForTest(); logs.length = 0;
    backend({ token: [{ status: 503, data: "<html>1102</html>" }, { status: 503, data: "" }, { status: 503, data: "" }, TOKEN_OK], workflow: { status: 200, data: {} } });
    const c = fakeClient();
    wd.init({ client: c });
    for (let i = 0; i < 80; i++) await new Promise((r) => setImmediate(r));
    assert(logs.some((l) => /kiểm tra mã: OK/.test(l)), logs.join(" | "));
    assert.strictEqual(c.sent.length, 0, "bao dong oan: " + JSON.stringify(c.sent));
  });

  await withLogs("init: cong admin sap han => thu 3 dot roi moi bao", async () => {
    resetForTest(); logs.length = 0;
    const be = backend({ token: { status: 503, data: "" } });
    const c = fakeClient();
    wd.init({ client: c });
    for (let i = 0; i < 200; i++) await new Promise((r) => setImmediate(r));
    assert.strictEqual(be.count("token"), 9, "so lan goi cong: " + be.count("token"));
    assert.strictEqual(c.sent.length, 1); assert(/KHÔNG hoạt động/.test(c.sent[0].text));
  });

  await withLogs("goi khong tham so (wd.init(), wd.reconcile(), wd.afterPublish()) => khong nem loi", async () => {
    resetForTest(); backend({ token: TOKEN_OK, workflow: { status: 200, data: {} } });
    wd.reconcile(); wd.afterPublish(); wd.init();
    wd.reconcile(null); wd.afterPublish(null); wd.reconcile(42); wd.afterPublish("x");
    for (let i = 0; i < 30; i++) await new Promise((r) => setImmediate(r));
  });

  say("\n-- F. Bi mat khong duoc lo --");
  await withLogs("ma va token khong xuat hien trong log lan tin Discord o MOI kich ban loi", async () => {
    resetForTest(); logs.length = 0;
    const all = [];
    for (const script of [
      { token: { throwCode: "ECONNRESET" } },
      { token: { status: 500, data: "x" } },
      { token: TOKEN_OK, dispatch: { throwCode: "ETIMEDOUT" } },
      { token: TOKEN_OK, dispatch: { status: 403, data: { message: "Resource not accessible by integration" } } },
      { token: TOKEN_OK, dispatch: DISPATCH_200(70), run: RUN("completed", "failure") },
    ]) {
      resetForTest(); backend(script);
      const c = fakeClient(); await runFlow(c, batch()); all.push(...c.sent.map((m) => m.text));
    }
    const blob = logs.join("\n") + "\n" + all.join("\n");
    assert(!blob.includes(process.env.MAUME_TOKEN_SECRET), "LO MA trong log/tin nhan");
    assert(!blob.includes("ghs_tokengia"), "LO TOKEN trong log/tin nhan");
    assert(all.length >= 10, "thieu tin: " + all.length);
  });

  releaseLogs();
  console.log(`\n===== KET QUA: ${pass} pass, ${fail} fail =====`);
  process.exit(fail ? 1 : 0);
})().catch((e) => { releaseLogs(); console.error("TEST SAP:", e); process.exit(1); });
