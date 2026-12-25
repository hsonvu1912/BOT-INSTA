// Chạy THẬT src/sorter.js với Drive, Sheet, tool poster GIẢ, để làm giao diện tại máy: node web/dev/bot-gia.cjs <thư mục ảnh>
// Thư mục ảnh: mỗi thư mục con là một bài, tên thư mục = SKU; ảnh .jpg / .mp4, đường cắt đặt cạnh: <tên>.cat.png
// (thiếu đường cắt ⇒ giả lập tool poster lỗi). Trang: http://localhost:5241/sap-xep/?batch=THU&k=… (in ra lúc chạy).
const fs = require('fs');
const http = require('http');
const path = require('path');

const PORT = +process.env.PORT || 5241;
Object.assign(process.env, { MEDIA_PROXY_TOKEN: 'gia', PUBLIC_BASE_URL: `http://localhost:${PORT}`, POSTER_BASE_URL: `http://localhost:${PORT}/poster` });
process.env.POSTER_APP_PASSWORD ??= 'gia';
const SRC = path.join(__dirname, '../../src');
const { createSorter, sorterUrl, PREFIX } = require(path.join(SRC, 'sorter.js'));

/** Drive + Sheet giả trên một thư mục ảnh. */
function theGioiGia(goc, { gio = Date.now() + 3600e3 } = {}) {
  const ma = (p) => Buffer.from(path.relative(goc, p)).toString('base64url');
  const tep = (id) => path.join(goc, Buffer.from(id, 'base64url').toString());
  const muc = fs.readdirSync(goc).filter((d) => fs.statSync(path.join(goc, d)).isDirectory()).sort();
  const vn = (t) => new Date(t + 7 * 3600e3).toISOString().replace('Z', '+07:00');
  const COT = ['created_at', 'requester_id', 'requester_tag', 'shop', 'scheduled_time', 'folder_url', 'folder_id', 'sku', 'channel_id', 'status', 'attempts', 'last_error', 'ig_media_id', 'ig_permalink', 'published_at', 'batch_id', 'first_media_id'];
  const bang = [COT, ...muc.map((d, i) => [vn(Date.now() + i), '1', 'thu', 'MAUME', vn(gio + i * 300e3), '', ma(path.join(goc, d)), d, 'CH1', 'DRAFT', '0', '', '', '', '', 'THU', ''])];
  const cot = (c) => c.charCodeAt(0) - 65;
  const lenh = [];
  const ghi = (range, v) => { const [, c, r] = /!([A-Z])(\d+)$/.exec(range); (bang[r - 1] ??= [])[cot(c)] = v; };
  const sheets = { spreadsheets: { values: {
    get: async ({ range }) => {
      const m = /!([A-Z])(\d+)?(?::([A-Z])(\d+)?)?$/.exec(range);
      const rows = m[2] ? [bang[m[2] - 1] ?? []] : bang;
      return { data: { values: rows.map((r) => Array.from(r.slice(cot(m[1]), cot(m[3] ?? m[1]) + 1), (x) => x ?? '')) } };
    },
    update: async ({ range, requestBody }) => { lenh.push(range); ghi(range, requestBody.values[0][0]); },
    batchUpdate: async ({ requestBody }) => { lenh.push(requestBody.data.map((d) => d.range)); for (const d of requestBody.data) ghi(d.range, d.values[0][0]); },
  } } };
  const kieu = (f) => (/\.mp4$/i.test(f) ? 'video/mp4' : 'image/jpeg');
  const drive = { files: {
    list: async ({ q }) => {
      const d = tep(/'([^']+)' in parents/.exec(q)[1]);
      const f = fs.readdirSync(d).filter((x) => /\.(jpe?g|mp4)$/i.test(x));
      return { data: { files: f.map((name) => ({ id: ma(path.join(d, name)), name, mimeType: kieu(name) })) } };
    },
    get: async ({ fileId, alt }, opt) => {
      const f = tep(fileId);
      if (alt !== 'media') return { data: { id: fileId, name: path.basename(f), mimeType: kieu(f), size: String(fs.statSync(f).size) } };
      const size = fs.statSync(f).size;
      if (opt?.responseType !== 'stream') return { status: 200, headers: {}, data: fs.readFileSync(f) };
      const m = /bytes=(\d+)-(\d*)/.exec(opt?.headers?.Range ?? '');
      const tu = m ? +m[1] : 0, den = m && m[2] ? Math.min(+m[2], size - 1) : size - 1;
      return { status: m ? 206 : 200, headers: { 'content-length': String(den - tu + 1), ...(m && { 'content-range': `bytes ${tu}-${den}/${size}` }) }, data: fs.createReadStream(f, { start: tu, end: den }) };
    },
  } };
  const poster = (req, res) => {
    const m = /^\/poster\/api\/cut\/([\w-]+)/.exec(req.url);
    if (!m) { res.setHeader('set-cookie', 'poster_auth=abc123; Path=/'); res.statusCode = 303; return res.end(); }
    if (!/poster_auth=abc123/.test(req.headers.cookie ?? '')) { res.statusCode = 401; return res.end('{}'); }
    const f = tep(m[1]).replace(/\.\w+$/, '.cat.png');
    if (!fs.existsSync(f)) { res.statusCode = 502; return res.end('{}'); }
    setTimeout(() => { res.setHeader('content-type', 'image/png'); fs.createReadStream(f).pipe(res); }, 250);
  };
  return { sheets, drive, poster, bang, lenh, ma };
}

async function chay(goc, opt = {}) {
  const g = theGioiGia(path.resolve(goc), opt);
  const daBao = [];
  const sorter = createSorter({ sheets: g.sheets, drive: g.drive, queueSheetId: 'S', shopName: () => 'Màu Mè', onSaved: async (b) => { daBao.push(b); } });
  const sv = http.createServer((req, res) => {
    const u = new URL(req.url, 'http://x');
    if (u.pathname.startsWith('/poster/')) return g.poster(req, res);
    if (u.pathname === '/bang') { res.setHeader('content-type', 'application/json'); return res.end(JSON.stringify({ bang: g.bang, lenh: g.lenh, daBao })); }
    if (u.pathname.startsWith(PREFIX)) return sorter.handle(req, res, u);
    res.statusCode = 404; res.end();
  });
  await new Promise((ok) => sv.listen(opt.port ?? PORT, ok));
  return { ...g, sv, daBao, url: sorterUrl('THU') };
}

module.exports = { chay };
if (require.main === module) chay(process.argv[2]).then(({ url }) => console.log(url));
