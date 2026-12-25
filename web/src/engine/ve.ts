// MÁY VẼ (WebGL2): nạp ảnh gốc + đường cắt + kết quả phân tích, vẽ ra ảnh nền mới ở cỡ bất kỳ.
import { hexTuyenTinh, MA_LOAI, type Loai, type Van } from './chatlieu';
import type { Cua } from './khung';
import { doSang } from './luoi';
import type { AnhSang } from './anhsang';
import type { PhanTichGon } from './goigon';
import { bangPhoiCanh } from './phoicanh';
import { FS, VS } from './shader';

export interface KieuVe {
  loai: Loai;
  mau: string;
  mau2: string;
  mau3: string;
  /** khi loai = 'anh': ảnh bề mặt nào (phải nạp trước bằng napVan) */
  van?: Van;
  /** null = phông liền (sàn cong lên tường, cùng chất liệu); có màu = mặt bàn + tường trơn màu này */
  tuong: string | null;
  /** góc máy chúc xuống, độ */
  goc: number;
  /** cỡ vân, 1 = mặc định */
  coVan: number;
  /** độ đậm bóng, 1 = như ảnh gốc */
  bong: number;
  /** 0–1: kéo màu ám của phông trắng về trung tính */
  canTrang: number;
  /** 0–1: đưa sáng món đồ về cùng một mức trên mọi ảnh */
  canSang: number;
  /** món đồ có phần thuỷ tinh trong: nhìn xuyên ra nền mới (chỗ đục như chân kim loại vẫn giữ nguyên) */
  thuyTinh: boolean;
  /** hạt giống vân */
  hat: number;
}

export interface Goi {
  /** RGB = ảnh gốc, A = đường cắt */
  anh: WebGLTexture;
  phong: WebGLTexture;
  quanh: WebGLTexture;
  gan: WebGLTexture;
  duc: WebGLTexture;
  w: number;
  h: number;
  pt: PhanTichGon;
  /** bản đồ ánh sáng đèn trong kính có màu, chỉ có khi cần */
  sang?: { t: WebGLTexture; khung: AnhSang['khung'] };
}

export class MayVe {
  readonly gl: WebGL2RenderingContext;
  private prog: WebGLProgram;
  private vt = new Map<string, WebGLUniformLocation | null>();
  private mat: WebGLTexture;
  private van = new Map<string, { t: WebGLTexture; ti: number }>();
  readonly coMax: number;

  constructor(readonly canvas: OffscreenCanvas | HTMLCanvasElement) {
    const gl = canvas.getContext('webgl2', {
      alpha: false,
      antialias: false,
      depth: false,
      preserveDrawingBuffer: true,
      powerPreference: 'high-performance',
    }) as WebGL2RenderingContext | null;
    if (!gl) throw new Error('Trình duyệt này không hỗ trợ WebGL2 — hãy dùng Chrome, Edge hoặc Safari 17 trở lên.');
    this.gl = gl;
    this.coMax = gl.getParameter(gl.MAX_TEXTURE_SIZE) as number;
    const dich = (kieu: number, src: string) => {
      const s = gl.createShader(kieu)!;
      gl.shaderSource(s, src);
      gl.compileShader(s);
      if (!gl.getShaderParameter(s, gl.COMPILE_STATUS)) throw new Error('Shader: ' + gl.getShaderInfoLog(s));
      return s;
    };
    const p = gl.createProgram()!;
    gl.attachShader(p, dich(gl.VERTEX_SHADER, VS));
    gl.attachShader(p, dich(gl.FRAGMENT_SHADER, FS));
    gl.bindAttribLocation(p, 0, 'aPos');
    gl.linkProgram(p);
    if (!gl.getProgramParameter(p, gl.LINK_STATUS)) throw new Error('Shader: ' + gl.getProgramInfoLog(p));
    this.prog = p;
    gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
    gl.bufferData(gl.ARRAY_BUFFER, new Float32Array([-1, -1, 3, -1, -1, 3]), gl.STATIC_DRAW);
    gl.enableVertexAttribArray(0);
    gl.vertexAttribPointer(0, 2, gl.FLOAT, false, 0, 0);
    this.mat = this.texture(gl.NEAREST, gl.NEAREST);
  }

  private u(ten: string) {
    if (!this.vt.has(ten)) this.vt.set(ten, this.gl.getUniformLocation(this.prog, ten));
    return this.vt.get(ten)!;
  }

  private texture(min: number, mag: number, lap: 'kep' | 'lap' | 'guong' = 'kep'): WebGLTexture {
    const gl = this.gl;
    const t = gl.createTexture()!;
    gl.bindTexture(gl.TEXTURE_2D, t);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, min);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, mag);
    const boc = lap === 'lap' ? gl.REPEAT : lap === 'guong' ? gl.MIRRORED_REPEAT : gl.CLAMP_TO_EDGE;
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, boc);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, boc);
    return t;
  }

  private tuDuLieu(du: ArrayBufferView, w: number, h: number, trong: number, dinh: number, mip = false): WebGLTexture {
    const gl = this.gl;
    const t = this.texture(mip ? gl.LINEAR_MIPMAP_LINEAR : gl.LINEAR, gl.LINEAR);
    gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
    gl.texImage2D(gl.TEXTURE_2D, 0, trong, w, h, 0, dinh, gl.UNSIGNED_BYTE, du);
    if (mip) gl.generateMipmap(gl.TEXTURE_2D);
    return t;
  }

  /** `anh` = kết quả `tronAnh`; cỡ nào cũng được (nhỏ để xem trước, cỡ gốc để xuất). */
  nap(anh: { w: number; h: number; du: Uint8ClampedArray }, pt: PhanTichGon): Goi {
    const gl = this.gl;
    return {
      anh: this.tuDuLieu(new Uint8Array(anh.du.buffer, anh.du.byteOffset, anh.du.byteLength), anh.w, anh.h, gl.SRGB8_ALPHA8, gl.RGBA, true),
      phong: this.tuDuLieu(pt.phong, pt.w, pt.h, gl.SRGB8_ALPHA8, gl.RGBA),
      quanh: this.tuDuLieu(pt.quanh.du, pt.quanh.w, pt.quanh.h, gl.R8, gl.RED),
      gan: this.tuDuLieu(pt.gan.du, pt.gan.w, pt.gan.h, gl.SRGB8_ALPHA8, gl.RGBA),
      duc: this.tuDuLieu(pt.duc.du, pt.duc.w, pt.duc.h, gl.RGBA8, gl.RGBA),
      w: anh.w,
      h: anh.h,
      pt,
    };
  }

  napSang(g: Goi, s: AnhSang): void {
    if (g.sang) this.gl.deleteTexture(g.sang.t);
    g.sang = { t: this.tuDuLieu(s.du, s.canh, s.canh, this.gl.RGBA8, this.gl.RGBA), khung: s.khung };
  }

  xa(g: Goi): void {
    for (const t of [g.anh, g.phong, g.quanh, g.gan, g.duc, g.sang?.t]) if (t) this.gl.deleteTexture(t);
  }

  coVan(url: string): boolean {
    return this.van.has(url);
  }

  /** Nạp ảnh bề mặt. Ảnh có sẵn vốn lặp liền mạch; ảnh tự chụp (url '') thì lật gương để không lộ mối nối. */
  napVan(url: string, anh: ImageBitmap): void {
    const cu = this.van.get(url);
    if (cu) this.gl.deleteTexture(cu.t);
    const gl = this.gl;
    const t = this.texture(gl.LINEAR_MIPMAP_LINEAR, gl.LINEAR, url ? 'lap' : 'guong');
    gl.texImage2D(gl.TEXTURE_2D, 0, gl.SRGB8_ALPHA8, gl.RGBA, gl.UNSIGNED_BYTE, anh);
    gl.generateMipmap(gl.TEXTURE_2D);
    this.van.set(url, { t, ti: anh.height / anh.width });
  }

  /** `xemGoc` = vẽ ảnh gốc qua đúng khung nhìn này (để so trước – sau). */
  ve(g: Goi, kieu: KieuVe, cua: Cua, rong: number, cao: number, xemGoc = false): void {
    const { gl } = this;
    const { pt } = g;
    if (this.canvas.width !== rong) this.canvas.width = rong;
    if (this.canvas.height !== cao) this.canvas.height = cao;
    gl.viewport(0, 0, rong, cao);
    gl.useProgram(this.prog);
    const ti = cao / rong;
    const tam = ((pt.hop.y1 - cua.y) / cua.h) * ti;
    const xTam = ((pt.hop.x0 + pt.hop.x1) / 2 - cua.x) / cua.w;
    const caoDo = ((pt.hop.y1 - pt.hop.y0) / cua.h) * ti;
    const ban = kieu.tuong !== null && kieu.goc < 80;
    // mép bàn: món dẹt thì nằm hẳn trên đỉnh món, món cao thì chạy ngang sau lưng món
    const lui = caoDo < 0.3 ? caoDo + 0.1 : Math.min(0.36, Math.max(0.24, caoDo * 0.45));
    const yChan = ban ? Math.max(ti * 0.16, tam - lui) : tam - 0.36;

    const nut = (don: number, ten: string, t: WebGLTexture | null) => {
      gl.activeTexture(gl.TEXTURE0 + don);
      gl.bindTexture(gl.TEXTURE_2D, t);
      gl.uniform1i(this.u(ten), don);
    };
    nut(0, 'uAnh', g.anh);
    nut(2, 'uPhong', g.phong);
    nut(3, 'uQuanh', g.quanh);
    nut(4, 'uMat', this.mat);
    const bang = bangPhoiCanh({ ti, yDay: tam, yChan, goc: kieu.goc, phong: 1 / cua.w });
    gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA32F, 1, bang.length / 4, 0, gl.RGBA, gl.FLOAT, bang);
    const van = kieu.loai === 'anh' && kieu.van ? this.van.get(kieu.van.url) : undefined;
    nut(5, 'uVan', van?.t ?? g.anh);
    gl.uniform4f(this.u('uVanK'), van?.ti ?? 1, kieu.van?.xoay ? 1 : 0, kieu.van?.gat ?? 1, kieu.van?.min ?? 0);
    gl.uniform1f(this.u('uVanMau'), kieu.van?.nhuom ? 1 : 0);
    nut(6, 'uGan', g.gan);
    nut(7, 'uDuc', g.duc);
    gl.uniform1f(this.u('uBac'), Math.max(0, Math.log2(g.w / 150)));

    const L = Math.max(0.05, doSang(...pt.mauPhong));
    // phông trắng thật phản xạ khoảng 80% ánh sáng ⇒ đó là mức sáng đích
    const sang = Math.pow(Math.min(1.7, Math.max(0.75, 0.8 / L)), pt.bongThat ? kieu.canSang : 0);
    const can = pt.mauPhong.map((c) => sang * Math.pow(Math.min(1.35, Math.max(0.74, L / Math.max(c, 0.02))), pt.bongThat ? kieu.canTrang : 0));

    gl.uniform4f(this.u('uCua'), cua.x, cua.y, cua.w, cua.h);
    gl.uniform2f(this.u('uCo'), rong, cao);
    gl.uniform1f(this.u('uTi'), ti);
    gl.uniform1f(this.u('uTiAnh'), g.h / g.w);
    gl.uniform2f(this.u('uBuoc'), 0.5 / g.w, 0.5 / g.h);
    gl.uniform1i(this.u('uChat'), kieu.loai === 'anh' && !van ? 0 : MA_LOAI[kieu.loai]);
    gl.uniform3fv(this.u('uMau'), hexTuyenTinh(kieu.mau));
    gl.uniform3fv(this.u('uMau2'), hexTuyenTinh(kieu.mau2));
    gl.uniform3fv(this.u('uMau3'), hexTuyenTinh(kieu.mau3));
    gl.uniform3fv(this.u('uTuong'), hexTuyenTinh(kieu.tuong ?? kieu.mau));
    gl.uniform1f(this.u('uBan'), ban ? 1 : 0);
    gl.uniform1f(this.u('uYChan'), yChan);
    gl.uniform1f(this.u('uTam'), tam);
    gl.uniform1f(this.u('uXTam'), xTam);
    gl.uniform1f(this.u('uCoVan'), kieu.coVan * (van ? kieu.van!.rong : 1));
    gl.uniform1f(this.u('uGoc'), kieu.hat);
    gl.uniform1f(this.u('uDen'), pt.huongDen);
    gl.uniform1f(this.u('uBong'), kieu.bong);
    gl.uniform3f(this.u('uCan'), can[0], can[1], can[2]);
    gl.uniform1f(this.u('uHat'), 0.35);
    gl.uniform1f(this.u('uTrong'), kieu.thuyTinh ? 1 : 0);
    gl.uniform1f(this.u('uNet'), Math.min(4, Math.max(1, 0.3 / Math.max(0.03, pt.netKinh))));
    gl.uniform3fv(this.u('uKinh'), pt.sacKinh);
    nut(8, 'uSang', g.sang?.t ?? g.duc);
    gl.uniform4fv(this.u('uSangK'), g.sang?.khung ?? [0, 0, 0, 0]);
    gl.uniform1f(this.u('uXemGoc'), xemGoc ? 1 : 0);
    gl.drawArrays(gl.TRIANGLES, 0, 3);
  }
}
