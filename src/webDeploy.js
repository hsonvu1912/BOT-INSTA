/**
 * webDeploy — tự chạy "Deploy & Cập nhật ảnh" cho maume.asia khi một drop đăng xong (20/11/2026)
 *
 * VÌ SAO CÓ FILE NÀY: ảnh sản phẩm mới chỉ lên website khi có người bấm nút "Deploy & Cập nhật
 * ảnh" trên admin (workflow deploy-cloudflare.yml mode=full — mode DUY NHẤT quét Drive). Tháng
 * 11/2026 web deploy 189 lần: 188 lần mode products (sheet kho tự gọi, KHÔNG quét ảnh) và đúng
 * 1 lần full (16/11, bấm tay) ⇒ ảnh của drop 14/11 hai ngày sau mới lên web. Bot biết chính xác
 * lúc drop hết bài chờ, nên bot bấm hộ.
 *
 * HAI BẪY ĐÃ ĐO — đừng gỡ phần xử lý:
 *  1. Nhóm concurrency "deploy-maume" của GitHub chỉ giữ MỘT run đang chờ. Run full đang chờ sẽ
 *     bị lần dispatch kế tiếp HUỶ và thế chỗ — mà sheet kho tự dispatch 5 phút sau MỖI lần sheet
 *     đổi, kể cả lần bot ghi "Đã đăng". ⇒ phải theo dõi run và kích lại khi conclusion=cancelled.
 *  2. Token lấy từ cổng admin là installation token 1 giờ, cổng cache tới 50 phút ⇒ có thể chỉ
 *     còn sống ~10 phút, trong khi theo dõi kéo dài tới 45 phút. Gặp 401 thì lấy token mới.
 * (Bẫy thứ ba — run products xếp hàng sau run full rồi đè ảnh bằng dữ liệu cũ — đã sửa ở phía
 *  workflow: mọi mode đều pull dữ liệu mới nhất trước khi chạy.)
 *
 * NGUYÊN TẮC: cả file này là "việc phụ". Không hàm public nào được ném lỗi ra ngoài — một lỗi ở
 * đây KHÔNG được phép chạm vào việc đăng bài của tick. Thiếu mã thì cả tính năng tự tắt.
 */

const axios = require("axios");

function env(name, fallback = "") {
  const v = process.env[name];
  return v && String(v).trim() ? String(v).trim() : fallback;
}

const REPO = env("WEB_DEPLOY_REPO", "hsonvu1912/maume");
const WORKFLOW = env("WEB_DEPLOY_WORKFLOW", "deploy-cloudflare.yml");
const TOKEN_ENDPOINT = env("WEB_DEPLOY_TOKEN_ENDPOINT", "https://admin.maume.asia/api/github-token");
const GITHUB_API = "https://api.github.com";
// "full" = nút "Deploy & Cập nhật ảnh". "products" KHÔNG quét ảnh — biến WEB_DEPLOY_MODE chỉ để
// chạy thử đường truyền mà không làm lộ ảnh; production không đặt. Lỡ đặt nhầm thì bước soát
// ranImageScan() sẽ báo "không phải loại quét ảnh" chứ không báo xong giả.
const DEPLOY_MODE = env("WEB_DEPLOY_MODE", "full");
const ADMIN_HINT = "admin.maume.asia";

// Website maume.asia chỉ đọc sheet kho Màu Mè ⇒ mặc định chỉ shop MAUME.
const SHOPS = new Set(env("WEB_DEPLOY_SHOPS", "MAUME").split(",").map((s) => s.trim()).filter(Boolean));
const SHOP_LABEL = { MAUME: "Màu Mè", BURGER: "Burger", AO: "Áo", TEST: "Test" };

const HTTP_TIMEOUT_MS = 20 * 1000;
const TOKEN_CACHE_MS = 5 * 60 * 1000; // ngắn có chủ đích, xem bẫy 2
const TOKEN_RETRY_WAITS_MS = [3000, 10000, 30000];
const DISPATCH_RETRY_WAITS_MS = [2000, 5000, 15000];
const POLL_MS = 30 * 1000;
const MONITOR_MAX_MS = 45 * 60 * 1000; // run full ~12 phút + có thể xếp hàng sau run khác
const MAX_POLL_ERRORS = 10; // liên tiếp
const MAX_DISPATCHES = 6; // 1 lần đầu + 5 lần kích lại khi bị thế chỗ
const REDISPATCH_WAIT_MS = 20 * 1000;
// Thử mã lúc khởi động: worker admin gói Free thỉnh thoảng nghẽn (lỗi 1102) ⇒ thử vài lần cách
// xa nhau rồi mới báo động, kẻo mỗi lần bot restart lại báo oan.
const BOOT_PROBE_WAITS_MS = [60 * 1000, 180 * 1000];
// Đo thật 20/11/2026: run mới xuất hiện trong danh sách ~7 giây sau lệnh dispatch. Chờ tối đa ~1 phút.
const FIND_RUN_TRIES = 12;
const FIND_RUN_WAIT_MS = 5000;
// Bot restart ngay sau bài cuối: lần quét đầu thấy drop "đã xong sẵn". Chỉ coi là việc của mình
// nếu bài cuối mới đăng trong khoảng này — không thì mỗi lần restart sẽ deploy lại cho drop cũ.
const RESTART_WINDOW_MS = 20 * 60 * 1000;
// Đợt có dòng mở bị bỏ quên nhiều ngày rồi mới được dọn tay: không deploy muộn cho chuyện cũ.
const MAX_AGE_MS = 6 * 60 * 60 * 1000;

const ax = axios.create({ timeout: HTTP_TIMEOUT_MS, validateStatus: () => true });

// Gom vào 1 object để test thay được đồng hồ (không phải chờ thật 45 phút).
const T = {
  now: () => Date.now(),
  sleep: (ms) => new Promise((r) => setTimeout(r, ms)),
};

function isEnabled() {
  return !!(env("MAUME_TOKEN_SECRET") || env("GH_DEPLOY_TOKEN"));
}

// CHỈ trả mã lỗi/câu ngắn. Tuyệt đối không log nguyên object lỗi của axios: nó mang theo
// config (URL kèm ?secret=, header Authorization) — bot crosspost từng lộ token đúng kiểu này.
function short(e) {
  const s = (e && (e.code || e.message)) || String(e);
  return String(s).replace(/\s+/g, " ").slice(0, 160);
}

function log(msg) { console.log(`[WEBDEPLOY] ${msg}`); }
function logErr(msg) { console.error(`[WEBDEPLOY] ${msg}`); }

/* ===================== Phát hiện "drop xong" ===================== */

// Dòng còn có thể dẫn tới một bài đăng. Mọi trạng thái khác (SUCCESS, CANCELLED, CANCELLED_DUP,
// GIVE_UP, REPOSTED, chữ gõ tay…) tick không bao giờ đụng tới nữa ⇒ coi là đã khép.
function isOpenStatus(status) {
  const s = String(status || "").trim();
  return s === "DRAFT" || s === "PENDING" || s === "RUNNING" || s === "FAILED" || s.startsWith("RETRYING");
}

function summarizeBatches(items, publishedRowNums) {
  const map = new Map();
  for (const j of items || []) {
    const batchId = String(j.batch_id || "").trim();
    const shop = String(j.shop || "").trim();
    if (!batchId || !SHOPS.has(shop)) continue; // bài lẻ (không batch) không phải "drop"
    let b = map.get(batchId);
    if (!b) {
      b = { batchId, shop, total: 0, open: 0, success: 0, gaveUp: 0, lastPublishedMs: 0, channelCount: new Map() };
      map.set(batchId, b);
    }
    b.total++;
    // Bài vừa đăng trong chính tick này: sheet đã ghi SUCCESS nhưng `items` trong RAM còn cũ.
    const justNow = !!(publishedRowNums && publishedRowNums.has(j.rowNum));
    const status = justNow ? "SUCCESS" : String(j.status || "").trim();
    if (isOpenStatus(status)) b.open++;
    else if (status === "SUCCESS") {
      b.success++;
      const t = justNow ? T.now() : Date.parse(j.published_at);
      if (!Number.isNaN(t) && t > b.lastPublishedMs) b.lastPublishedMs = t;
    } else if (status === "GIVE_UP") b.gaveUp++;
    const ch = String(j.channel_id || "").trim();
    if (ch) b.channelCount.set(ch, (b.channelCount.get(ch) || 0) + 1);
  }
  for (const b of map.values()) {
    b.channelId = [...b.channelCount.entries()].sort((x, y) => y[1] - x[1]).map((x) => x[0])[0] || "";
  }
  return map;
}

// batchId -> "open" | "done". Chỉ trong RAM: restart thì dựng lại từ sheet ở lần quét đầu.
const batchState = new Map();

/**
 * Trả về các drop VỪA chuyển sang "hết bài chờ" và có ít nhất 1 bài lên IG.
 * `viaRestart` = process này chưa từng thấy drop đó còn mở (bot vừa khởi động lại).
 */
function evaluate(items, { publishedRowNums = null, onlyBatchId = null } = {}) {
  const now = T.now();
  const due = [];
  for (const b of summarizeBatches(items, publishedRowNums).values()) {
    if (onlyBatchId && b.batchId !== onlyBatchId) continue;
    const prev = batchState.get(b.batchId);
    if (b.open > 0) { batchState.set(b.batchId, "open"); continue; } // gồm cả đợt được mở lại
    if (prev === "done") continue;
    batchState.set(b.batchId, "done");
    if (b.success === 0) continue; // cả đợt bị huỷ: không có gì mới cho web
    const age = b.lastPublishedMs ? now - b.lastPublishedMs : null;
    if (prev === "open") {
      if (age !== null && age > MAX_AGE_MS) {
        log(`batch=${b.batchId} khép muộn (bài cuối cách ${Math.round(age / 3600000)}h) — không deploy`);
        continue;
      }
      due.push({ ...b, viaRestart: false });
    } else if (age !== null && age <= RESTART_WINDOW_MS) {
      due.push({ ...b, viaRestart: true });
    }
  }
  return due;
}

/* ===================== GitHub ===================== */

let tokenCache = { token: "", at: 0 };

async function getToken({ force = false } = {}) {
  if (!force && tokenCache.token && T.now() - tokenCache.at < TOKEN_CACHE_MS) return tokenCache.token;
  const secret = env("MAUME_TOKEN_SECRET");
  const direct = env("GH_DEPLOY_TOKEN");
  let lastErr = Object.assign(new Error("thiếu MAUME_TOKEN_SECRET"), { fatal: true });
  if (secret) {
    for (let i = 0; i < TOKEN_RETRY_WAITS_MS.length; i++) {
      try {
        const r = await ax.get(TOKEN_ENDPOINT, { params: { secret } });
        if (r.status === 200 && r.data && typeof r.data.token === "string" && r.data.token) {
          tokenCache = { token: r.data.token, at: T.now() };
          return tokenCache.token;
        }
        if (r.status === 401) {
          // Sai mã: thử lại bao nhiêu lần cũng vậy.
          lastErr = Object.assign(new Error("cổng cấp token từ chối (MAUME_TOKEN_SECRET sai)"), { fatal: true });
          break;
        }
        // Worker admin gói Free hay trả trang lỗi 1102 (HTML) khi quá CPU ⇒ thử lại.
        lastErr = new Error(`cổng cấp token trả lời lạ (HTTP ${r.status})`);
      } catch (e) {
        lastErr = new Error(`không gọi được cổng cấp token (${short(e)})`);
      }
      if (i < TOKEN_RETRY_WAITS_MS.length - 1) await T.sleep(TOKEN_RETRY_WAITS_MS[i]);
    }
    if (direct) logErr(`${lastErr.message} — chuyển sang GH_DEPLOY_TOKEN`);
  }
  if (direct) {
    tokenCache = { token: direct, at: T.now() };
    return direct;
  }
  throw lastErr;
}

async function gh(method, path, data) {
  let res = null;
  for (let attempt = 0; attempt < 2; attempt++) {
    const token = await getToken({ force: attempt > 0 });
    try {
      res = await ax.request({
        method, url: GITHUB_API + path, data,
        headers: {
          Authorization: `Bearer ${token}`,
          Accept: "application/vnd.github+json",
          "User-Agent": "bot-insta-webdeploy",
        },
      });
    } catch (e) {
      throw new Error(`không kết nối được GitHub (${short(e)})`); // short(): không kéo theo header/URL
    }
    if (res.status !== 401) break; // 401 = token hết hạn giữa chừng (bẫy 2) → lấy mới, thử 1 lần
  }
  return res;
}

function ghMessage(res) {
  const m = res && res.data && typeof res.data === "object" ? res.data.message : "";
  return `HTTP ${res ? res.status : "?"}${m ? " " + String(m).slice(0, 120) : ""}`;
}

function runUrl(id) { return `https://github.com/${REPO}/actions/runs/${id}`; }

// Đo thật 20/11/2026: lệnh dispatch trả 204 KHÔNG kèm id run (dù tài liệu GitHub ghi 200 kèm
// workflow_run_id) ⇒ tự dò run vừa tạo mới là đường chính, không phải đường dự phòng. Run do
// token GitHub App tạo có actor kiểu "Bot"; run do sheet kho tạo (PAT) là "User" ⇒ không lẫn.
async function findRecentBotRun(sinceMs, { tries = FIND_RUN_TRIES, pick = "first" } = {}) {
  for (let i = 0; i < tries; i++) {
    try {
      const res = await gh("GET", `/repos/${REPO}/actions/workflows/${WORKFLOW}/runs?event=workflow_dispatch&per_page=15`);
      if (res.status === 200 && res.data && Array.isArray(res.data.workflow_runs)) {
        const mine = res.data.workflow_runs
          .filter((r) => r && r.actor && r.actor.type === "Bot" && Date.parse(r.created_at) >= sinceMs - 15000)
          .sort((a, b) => Date.parse(a.created_at) - Date.parse(b.created_at));
        const r = pick === "last" ? mine[mine.length - 1] : mine[0];
        if (r) return { id: r.id, html_url: r.html_url || runUrl(r.id), status: r.status, conclusion: r.conclusion };
      }
    } catch (e) { /* thử lại ở vòng sau */ }
    if (i < tries - 1) await T.sleep(FIND_RUN_WAIT_MS);
  }
  return null;
}

async function dispatchOnce() {
  const sentAt = T.now();
  const res = await gh("POST", `/repos/${REPO}/actions/workflows/${WORKFLOW}/dispatches`, {
    ref: "main", inputs: { mode: DEPLOY_MODE },
  });
  if (res.status === 200 || res.status === 201 || res.status === 204) {
    const id = res.data && typeof res.data === "object" ? res.data.workflow_run_id : null;
    if (id) return { id, html_url: res.data.html_url || runUrl(id) };
    // Mốc thời gian lấy theo đồng hồ của GitHub (header Date) chứ không theo đồng hồ máy bot:
    // created_at của run là giờ GitHub, máy bot lệch giờ thì so với giờ mình sẽ dò trượt.
    const serverNow = Date.parse((res.headers && res.headers.date) || "");
    const found = await findRecentBotRun(Number.isNaN(serverNow) ? sentAt : serverNow);
    return found || { id: null, html_url: `https://github.com/${REPO}/actions` };
  }
  // 4xx (sai quyền, sai tên workflow…) thử lại vô ích; 5xx là GitHub trục trặc nhất thời.
  throw Object.assign(new Error(`GitHub từ chối lệnh deploy (${ghMessage(res)})`), { fatal: res.status < 500 });
}

// Thử lại POST khi lỗi mạng/5xx có thể sinh 2 run full — vô hại (run sau chỉ xếp hàng chạy thêm
// 12 phút), còn KHÔNG thử lại thì mất hẳn lần cập nhật ảnh. Chọn thừa hơn thiếu.
async function dispatchWithRetry() {
  let lastErr;
  for (let i = 0; i <= DISPATCH_RETRY_WAITS_MS.length; i++) {
    try {
      return await dispatchOnce();
    } catch (e) {
      lastErr = e;
      if (e.fatal || i === DISPATCH_RETRY_WAITS_MS.length) break;
      await T.sleep(DISPATCH_RETRY_WAITS_MS[i]);
    }
  }
  throw lastErr;
}

/** Chờ run chạy xong. Trả { conclusion } | { timedOut: true } | { lost: true }. */
async function waitForRun(run) {
  const started = T.now();
  let errors = 0;
  while (T.now() - started < MONITOR_MAX_MS) {
    await T.sleep(POLL_MS);
    try {
      const res = await gh("GET", `/repos/${REPO}/actions/runs/${run.id}`);
      if (res.status === 200 && res.data) {
        errors = 0;
        if (res.data.status === "completed") return { conclusion: String(res.data.conclusion || "") };
        continue;
      }
      errors++;
    } catch (e) {
      errors++;
    }
    if (errors >= MAX_POLL_ERRORS) return { lost: true };
  }
  return { timedOut: true };
}

// Phòng khi theo dõi nhầm run: run full thì bước "Fetch ALL data" phải chạy, không phải skipped.
async function ranImageScan(run) {
  try {
    const res = await gh("GET", `/repos/${REPO}/actions/runs/${run.id}/jobs?per_page=10`);
    const steps = res.status === 200 && res.data && res.data.jobs && res.data.jobs[0] ? res.data.jobs[0].steps || [] : [];
    const step = steps.find((s) => String(s.name || "").startsWith("Fetch ALL data"));
    if (!step) return null; // không biết
    return step.conclusion === "success";
  } catch (e) {
    return null;
  }
}

/* ===================== Discord ===================== */

// Gửi cho mọi kênh của luồng hiện tại: drop được gộp vào sau cũng phải biết kết quả cuối.
async function notifyAll(client, channels, text) {
  const ids = [...new Set([...channels].map((c) => String(c || "")))];
  for (const id of ids.length ? ids : [""]) await notify(client, id, text);
}

async function notify(client, channelId, text) {
  const ids = [...new Set([channelId, env("DISCORD_ALERT_CHANNEL_ID")].filter(Boolean))];
  for (const id of ids) {
    try {
      const ch = await client.channels.fetch(id);
      if (!ch) continue;
      // allowedMentions rỗng: câu lỗi của GitHub đi thẳng vào tin, đừng để nó ping được ai.
      await ch.send({ content: String(text).slice(0, 1900), allowedMentions: { parse: [] } });
      return true;
    } catch (e) {
      logErr(`gửi Discord kênh ${id} lỗi: ${short(e)}`);
    }
  }
  return false;
}

function failText(reason, url) {
  return `❌ **Website CHƯA được cập nhật ảnh** — ${reason}.\n` +
    `👉 Vào ${ADMIN_HINT} bấm **Deploy & Cập nhật ảnh** giúp.` + (url ? `\n<${url}>` : "");
}

/* ===================== Luồng chính ===================== */

const activeFlows = new Set(); // batchId của luồng đang chạy (rỗng = rảnh)
let currentFlow = null;        // { channels: Set<kênh Discord> } của luồng đó

async function runFlow(client, batch, ctx = { channels: new Set([batch.channelId]) }) {
  const tell = (text) => notifyAll(client, ctx.channels, text);
  const tag = `batch=${batch.batchId}`;
  const label = SHOP_LABEL[batch.shop] || batch.shop;
  let run = null;
  let dispatches = 0;
  const startedAt = T.now();
  try {
    // Bot vừa restart: có thể bản trước đã kích rồi (hoặc đã có người bấm tay). Kích lần nữa chỉ tốn
    // thêm 12 phút deploy và làm kênh Discord rối ⇒ thấy run sẵn thì theo dõi tiếp, không kích.
    if (batch.viaRestart && batch.lastPublishedMs) {
      const prev = await findRecentBotRun(batch.lastPublishedMs, { tries: 1, pick: "last" }).catch(() => null);
      if (prev && prev.status === "completed" && prev.conclusion === "success") {
        log(`${tag} sau restart: run ${prev.id} đã xong từ trước — không làm gì`);
        return;
      }
      if (prev && prev.status !== "completed") {
        run = prev;
        log(`${tag} sau restart: run ${prev.id} đang chạy — theo dõi tiếp, không kích lại`);
      }
      // run cũ bị huỷ/lỗi ⇒ rơi xuống dưới, kích mới như thường
    }
    if (!run) {
      await tell(
        `🌐 **Drop ${label} đã đăng xong** — ${batch.success} bài lên Instagram` +
        (batch.gaveUp ? `, ${batch.gaveUp} bài lỗi không đăng được` : "") +
        `. Bot đang chạy **Deploy & Cập nhật ảnh** cho website (thường khoảng 12 phút), xong sẽ báo lại.`);
      run = await dispatchWithRetry();
      dispatches = 1;
      log(`${tag} đã kích deploy mode=${DEPLOY_MODE} run=${run.id || "?"} (${batch.success}/${batch.total} bài)`);
    }

    for (;;) {
      if (!run.id) {
        await tell(
          `⚠️ Đã gửi lệnh **Deploy & Cập nhật ảnh** nhưng bot không tìm được lần chạy để theo dõi. ` +
          `Khoảng 15 phút nữa xem lại web; chưa có ảnh thì bấm nút trên ${ADMIN_HINT}.\n<${run.html_url}>`);
        return;
      }
      const st = await waitForRun(run);

      if (st.conclusion === "success") {
        const mins = Math.max(1, Math.round((T.now() - startedAt) / 60000));
        const scanned = await ranImageScan(run);
        if (scanned === false) {
          logErr(`${tag} run ${run.id} xong nhưng KHÔNG quét ảnh`);
          await tell(failText("lần deploy vừa xong không phải loại quét ảnh", run.html_url));
          return;
        }
        log(`${tag} XONG run=${run.id} ${mins}p dispatches=${dispatches}`);
        await tell(
          `✅ **Website đã cập nhật xong** — ảnh của drop ${label} đã lên maume.asia (mất ${mins} phút).` +
          (dispatches > 1 ? ` Bot phải kích lại ${dispatches - 1} lần vì bị lần deploy khác thế chỗ.` : "") +
          `\n<${run.html_url}>`);
        return;
      }

      if (st.conclusion === "cancelled") {
        // Bẫy 1: bị lần dispatch khác thế chỗ khi đang xếp hàng.
        if (dispatches >= MAX_DISPATCHES) {
          logErr(`${tag} bị huỷ ${dispatches} lần — dừng`);
          await tell(failText(`lệnh deploy bị huỷ ${dispatches} lần liên tiếp`, run.html_url));
          return;
        }
        log(`${tag} run ${run.id} bị huỷ (bị thế chỗ) — kích lại lần ${dispatches + 1}`);
        await T.sleep(REDISPATCH_WAIT_MS);
        run = await dispatchWithRetry();
        dispatches++;
        continue;
      }

      const reason = st.timedOut ? `sau ${Math.round(MONITOR_MAX_MS / 60000)} phút lần deploy vẫn chưa xong`
        : st.lost ? "bot mất liên lạc với GitHub khi đang theo dõi lần deploy"
        : `lần deploy kết thúc với trạng thái "${st.conclusion || "không rõ"}"`;
      logErr(`${tag} run=${run.id} KHÔNG xong: ${reason}`);
      await tell(failText(reason, run.html_url));
      return;
    }
  } catch (e) {
    logErr(`${tag} lỗi: ${short(e)}`);
    await tell(failText(short(e), run && run.html_url)).catch(() => {});
  }
}

// Mỗi lúc chỉ MỘT luồng. Hai luồng cùng dispatch sẽ tự huỷ run của nhau (bẫy 1) cho tới khi
// cạn số lần thử. Gộp là an toàn vì mode full quét MỌI folder Drive, không riêng drop nào —
// folder của drop thứ hai có sẵn từ trước khi bot đăng nó.
function startFlows(client, due) {
  for (const batch of due) {
    if (currentFlow) {
      currentFlow.channels.add(batch.channelId);
      log(`batch=${batch.batchId} xong trong lúc đang cập nhật web — gộp vào lần chạy hiện tại`);
      notify(client, batch.channelId,
        `🌐 **Drop ${SHOP_LABEL[batch.shop] || batch.shop} đã đăng xong** — website đang được cập nhật ảnh sẵn trong lần chạy hiện tại, xong bot báo lại.`).catch(() => {});
      continue;
    }
    const ctx = { channels: new Set([batch.channelId]) };
    currentFlow = ctx;
    activeFlows.add(batch.batchId);
    runFlow(client, batch, ctx)
      .catch((e) => logErr(`batch=${batch.batchId} lỗi ngoài dự kiến: ${short(e)}`))
      .finally(() => { activeFlows.delete(batch.batchId); if (currentFlow === ctx) currentFlow = null; });
  }
}

/* ===================== API cho index.js ===================== */

/** Gọi ở ĐẦU mỗi tick với `items` vừa đọc từ sheet. Bắt mọi trường hợp, chậm tối đa 1 tick. */
function reconcile(args) {
  try {
    const { client, items } = args || {};
    if (!isEnabled()) return;
    startFlows(client, evaluate(items));
  } catch (e) {
    logErr(`reconcile lỗi: ${short(e)}`);
  }
}

/** Gọi NGAY sau khi một bài đăng xong: nếu đó là bài mở cuối cùng của drop thì kích luôn. */
function afterPublish(args) {
  try {
    const { client, items, publishedRowNums, job } = args || {};
    if (!isEnabled()) return;
    const batchId = String((job && job.batch_id) || "").trim();
    if (!batchId) return;
    startFlows(client, evaluate(items, { publishedRowNums, onlyBatchId: batchId }));
  } catch (e) {
    logErr(`afterPublish lỗi: ${short(e)}`);
  }
}

let _inited = false;

async function bootProbe(client) {
  let lastErr = null;
  for (let i = 0; i <= BOOT_PROBE_WAITS_MS.length; i++) {
    try {
      const res = await gh("GET", `/repos/${REPO}/actions/workflows/${WORKFLOW}`);
      if (res.status === 200) { log("kiểm tra mã: OK"); return; }
      lastErr = Object.assign(new Error(`không đọc được workflow (${ghMessage(res)})`), { fatal: res.status < 500 });
    } catch (e) {
      lastErr = e;
    }
    if (lastErr.fatal || i === BOOT_PROBE_WAITS_MS.length) break;
    await T.sleep(BOOT_PROBE_WAITS_MS[i]);
  }
  logErr(`kiểm tra mã THẤT BẠI: ${short(lastErr)}`);
  await notify(client, "", `⚠️ **Tự cập nhật ảnh web sau drop đang KHÔNG hoạt động** — ${short(lastErr)}.`);
}

/** Log trạng thái lúc khởi động + thử mã ngay, để mã hỏng lộ ra TRƯỚC ngày drop chứ không phải giữa drop. */
function init(args) {
  try {
    const { client } = args || {};
    if (_inited) return; // index.js dùng client.on("ready") — ready có thể bắn lại sau reconnect
    _inited = true;
    if (!isEnabled()) {
      log("TẮT (thiếu MAUME_TOKEN_SECRET) — drop xong sẽ không tự cập nhật web");
      return;
    }
    log(`bật: shop [${[...SHOPS].join(", ")}] hết bài chờ → ${REPO} ${WORKFLOW} mode=${DEPLOY_MODE}`);
    bootProbe(client).catch((e) => logErr(`kiểm tra mã lỗi ngoài dự kiến: ${short(e)}`));
  } catch (e) {
    logErr(`init lỗi: ${short(e)}`);
  }
}

module.exports = {
  init,
  reconcile,
  afterPublish,
  isEnabled,
  // cho test và cho lần chạy thử bằng tay
  __internal: {
    ax, T, batchState, activeFlows, evaluate, summarizeBatches, isOpenStatus, runFlow, getToken,
    dispatchOnce, findRecentBotRun, waitForRun, gh,
    resetForTest() { batchState.clear(); activeFlows.clear(); currentFlow = null; tokenCache = { token: "", at: 0 }; _inited = false; },
  },
};
