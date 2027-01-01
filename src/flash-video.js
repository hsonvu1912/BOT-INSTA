/**
 * flash-video — mỗi món flash sale một video story 9:16 chạy lần lượt các ảnh của món (user chốt 1/1/2027).
 * Vẽ từng khung bằng flash-image rồi ghép bằng ffmpeg. Thông số theo yêu cầu của Instagram cho video story:
 * MP4, H.264, yuv420p, 30 hình/giây, tiếng AAC (để trống), moov ở đầu, không có edit list, 3–60 giây.
 */
const fsp = require("fs/promises");
const os = require("os");
const path = require("path");
const { execFile } = require("child_process");
const { renderSlide } = require("./flash-image");

const MAX_PHOTOS = 10; // món nhiều ảnh quá thì lấy rải đều, kẻo video dài không ai xem hết
const HOLD = 0.8; // giây mỗi ảnh
const MIN_SECONDS = 6; // món ít ảnh thì chạy thêm vòng

function ffmpegPath() {
  if (process.env.FFMPEG_PATH) return process.env.FFMPEG_PATH;
  try { return require.resolve("@ffmpeg-installer/linux-x64/ffmpeg"); } catch { return "ffmpeg"; }
}
const run = (args) => new Promise((ok, no) => execFile(ffmpegPath(), args, { timeout: 120000, maxBuffer: 1 << 20 }, (e, _, err) =>
  (e ? no(new Error(`không ghép được video: ${String(err || e.message).trim().split("\n").pop().slice(0, 200)}`)) : ok())));

/** Lấy tối đa max phần tử, rải đều, luôn có phần tử đầu */
const spread = (list, max = MAX_PHOTOS) => (list.length <= max ? list : Array.from({ length: max }, (_, i) => list[Math.round((i * (list.length - 1)) / (max - 1))]));
const loopsOf = (n) => Math.ceil(MIN_SECONDS / (n * HOLD) - 1e-9);

/** @param photos danh sách ảnh của món  @param load (ảnh) → Buffer. Tải và vẽ từng ảnh một cho đỡ tốn RAM. */
async function renderVideo(item, photos, until, load) {
  const dir = await fsp.mkdtemp(path.join(os.tmpdir(), "flash-video-"));
  try {
    const names = [];
    for (const [i, p] of spread(photos).entries()) {
      const name = `${i}.jpg`;
      await fsp.writeFile(path.join(dir, name), await renderSlide(item, await load(p), until));
      names.push(name);
    }
    if (!names.length) throw new Error("món không có ảnh");
    const order = Array.from({ length: loopsOf(names.length) }, () => names).flat(), total = order.length * HOLD;
    const list = order.map((n) => `file '${n}'\nduration ${HOLD}`).join("\n");
    await fsp.writeFile(path.join(dir, "list.txt"), `${list}\nfile '${order[order.length - 1]}'\n`);
    const out = path.join(dir, "out.mp4");
    await run(["-y", "-v", "error", "-f", "concat", "-i", path.join(dir, "list.txt"), "-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo",
      "-vf", "fps=30,scale=1080:1920:out_color_matrix=bt709:out_range=tv,format=yuv420p", "-t", String(total),
      "-c:v", "libx264", "-preset", "veryfast", "-crf", "20", "-maxrate", "5M", "-bufsize", "10M", "-profile:v", "high", "-bf", "0", "-g", "30", "-threads", "2",
      "-colorspace", "bt709", "-color_primaries", "bt709", "-color_trc", "bt709", "-color_range", "tv",
      "-c:a", "aac", "-b:a", "64k", "-use_editlist", "0", "-movflags", "+faststart", out]);
    return await fsp.readFile(out);
  } finally { await fsp.rm(dir, { recursive: true, force: true }).catch(() => {}); }
}

module.exports = { renderVideo, spread, loopsOf, HOLD, MAX_PHOTOS };
