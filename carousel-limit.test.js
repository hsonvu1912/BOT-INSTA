// Chạy: node carousel-limit.test.js — giới hạn số file mỗi bài (Drive giả, không gọi mạng)
const assert = require("assert");
const { listMediaFiles } = require("./src/drive");

const drive = (names) => ({ files: { list: async () => ({ data: { files: names.map((name, i) => ({ id: "f" + i, name })) } }) } });
const jpgs = (n) => Array.from({ length: n }, (_, i) => `SKU (${i + 1}).jpg`);

(async () => {
  for (const n of [1, 10, 11, 20]) {
    assert.strictEqual((await listMediaFiles(drive(jpgs(n)), "x")).length, n);
  }
  await assert.rejects(listMediaFiles(drive(jpgs(21)), "x"), /21 ảnh\/video.*tối đa 20/);
  // video tính chung vào 20; file không phải jpg/mp4 thì không tính
  await assert.rejects(listMediaFiles(drive([...jpgs(20), "a.mp4"]), "x"), /tối đa 20/);
  assert.strictEqual((await listMediaFiles(drive([...jpgs(19), "a.mp4", "ghi chu.txt", "b.png"]), "x")).length, 20);
  await assert.rejects(listMediaFiles(drive(["a.png"]), "x"), /không có file/);
  console.log("OK: carousel-limit");
})().catch((e) => { console.error(e); process.exit(1); });
