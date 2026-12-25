const an=(()=>{const a=new Float32Array(256);for(let t=0;t<256;t++){const n=t/255;a[t]=n<=.04045?n/12.92:Math.pow((n+.055)/1.055,2.4)}return a})(),on=(a,t,n)=>.2126*a+.7152*t+.0722*n,en=(a,t,n)=>a<t?t:a>n?n:a;function N(a,t,n){const o=en((n-a)/(t-a),0,1);return o*o*(3-2*o)}const H="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_",S=(a,t)=>(H.indexOf(a[t])*64+H.indexOf(a[t+1]))/4095,hn=a=>(/^[tx][\w-]{6,}(\.[tx][\w-]{6,})*$/.test(a)?a.split("."):[]).map(t=>{const n=[];for(let o=3;o+3<t.length;o+=4)n.push([S(t,o),S(t,o+2)]);return{them:t[0]==="t",r:S(t,1),diem:n}});function cn(a,t,n,o){const h=hn(o);if(!h.length)return null;const u=new Uint8Array(t*n),r=new Uint8Array(t*n);for(const{them:e,r:i,diem:l}of h){const p=Math.max(1.5,i*t),L=l.map(([s,m])=>[s*t,m*n]);let[b,w,T,A]=[t,n,-1,-1],g=null;const c=(s,m)=>{const x=Math.max(1,p*.12);let[f,U,k,M]=[0,0,0,0],G=!0;for(let C=-1;C<=1;C++)for(let R=-1;R<=1;R++){const D=Math.round(s+R*x),B=Math.round(m+C*x);if(D<0||B<0||D>=t||B>=n)continue;const y=(B*t+D)*4;f+=a[y],U+=a[y+1],k+=a[y+2],M++;const _=(2*a[y]+5*a[y+1]+a[y+2])/8;g&&(Math.abs(_-g[0])>30||Math.hypot(a[y]-_-g[1],a[y+2]-_-g[2])>12)&&(G=!1)}if(!M)return;const P=(2*f+5*U+k)/(8*M);(!g||G)&&(g=[P,f/M-P,k/M-P]);const[$,nn,tn]=g,V=Math.max(0,Math.floor(s-p)),F=Math.min(t-1,Math.ceil(s+p)),X=Math.max(0,Math.floor(m-p)),Y=Math.min(n-1,Math.ceil(m+p));b=Math.min(b,V),T=Math.max(T,F),w=Math.min(w,X),A=Math.max(A,Y);for(let C=X;C<=Y;C++)for(let R=V;R<=F;R++){const D=C*t+R;if(r[D]===255)continue;const B=Math.hypot(R-s,C-m)/p;if(B>=1)continue;const y=D*4,_=(2*a[y]+5*a[y+1]+a[y+2])/8,O=Math.max(Math.abs(_-$)/56,Math.hypot(a[y]-_-nn,a[y+2]-_-tn)/24);if(O>=1)continue;const z=255*(1-N(.6,1,O))*(1-N(.86,1,B));z>r[D]&&(r[D]=z)}},v=p*.3;L.forEach(([s,m],x)=>{if(!x)return c(s,m);const[f,U]=L[x-1],k=Math.max(1,Math.ceil(Math.hypot(s-f,m-U)/v));for(let M=1;M<=k;M++)c(f+(s-f)*M/k,U+(m-U)*M/k)});for(let s=w;s<=A;s++)for(let m=s*t+b;m<=s*t+T;m++){const x=r[m];if(!x)continue;r[m]=0;const f=m*4+3;e?(a[f]=Math.max(a[f],x),u[m]=Math.min(u[m],255-x)):(a[f]=Math.min(a[f],255-x),u[m]=Math.max(u[m],x))}}return u}function Q(a,t,n){const h=new OffscreenCanvas(t,n).getContext("2d",{willReadFrequently:!0});return h.imageSmoothingEnabled=!0,h.imageSmoothingQuality="high",h.drawImage(a,0,0,t,n),h.getImageData(0,0,t,n).data}function J(a,t,n,o){const h=Math.min(1,n/a.width),u=Math.max(8,Math.round(a.width*h)),r=Math.max(8,Math.round(a.height*h)),e=Q(a,u,r),i=Q(t,u,r);for(let l=3;l<e.length;l+=4)e[l]=i[l];return{w:u,h:r,du:e,xoa:cn(e,u,r,o)}}const un={giay:0,lanh:1,terrazzo:2,anh:3},rn=a=>{const t=/^#?([0-9a-f]{6})$/i.exec(a.trim()),n=t?parseInt(t[1],16):13421772;return[n>>16&255,n>>8&255,n&255]},I=a=>rn(a).map(t=>an[t]),mn=1.7;function gn(a,t=1024){const n=new Float32Array(t*4),o=a.ti/(t-1),h=a.goc>=80,u=Math.min(a.goc,80)*Math.PI/180,r=1/Math.sin(u),e=mn*a.phong*Math.tan(u),i=a.yDay-e,l=Math.max(a.yChan,i+e*.12),p=e/(l-i),L=.1,b=c=>{if(h)return 1;const v=c-i>.001?e/(c-i):1e3;return Math.pow(Math.pow(v,-7)+Math.pow(p*1.02,-7),-1/7)},w=c=>h?0:1-N(l-L,l+L,c),T=c=>{if(h)return 1;const v=b(c),s=w(c);return r*v*v*(1-s)+v*s},A=Math.round(a.yDay/o),g=new Float64Array(t);for(let c=A+1;c<t;c++)g[c]=(g[c-1]??0)+T((c-.5)*o)*o;for(let c=Math.min(A,t)-1;c>=0;c--)g[c]=(g[c+1]??0)-T((c+.5)*o)*o;for(let c=0;c<t;c++){const v=c*o;n[c*4]=b(v)/a.phong,n[c*4+1]=g[c]/a.phong,n[c*4+2]=w(v),n[c*4+3]=T(v)/a.phong}return n}const sn=`#version 300 es
in vec2 aPos; out vec2 vUv;
void main(){ vUv = vec2(aPos.x*.5+.5, .5-aPos.y*.5); gl_Position = vec4(aPos,0.,1.); }`,fn=`#version 300 es
precision highp float; precision highp int; precision highp sampler2D;
in vec2 vUv; out vec4 ra;

uniform sampler2D uAnh, uPhong, uQuanh, uMat, uVan, uGan, uDuc;
uniform float uBac;       // bậc thu nhỏ của ảnh để biết đang ở vùng mép / sợi mảnh
uniform vec4 uCua;        // khung nhìn trên ảnh gốc: x, y, rộng, cao (tỉ lệ 0–1)
uniform vec2 uCo;         // cỡ ảnh ra (px)
uniform float uTi;        // cao / rộng
uniform float uTiAnh;     // cao / rộng của ảnh gốc
uniform vec2 uBuoc;       // 1 / cỡ ảnh gốc (px)
uniform int uChat;        // loại chất liệu
uniform vec3 uMau, uMau2, uMau3; // màu nền (tuyến tính)
uniform vec3 uTuong;      // màu tường (khi có bàn + tường)
uniform float uBan;       // 1 = bàn + tường, 0 = phông liền
uniform float uYChan;     // vị trí mép bàn / chân tường, đơn vị = bề rộng ảnh
uniform float uTam;       // y chân món đồ, cùng đơn vị
uniform float uXTam;      // x tâm món đồ
uniform float uCoVan;     // cỡ vân (1 = mặc định)
uniform float uGoc;       // hạt giống vân
uniform float uDen;       // hướng đèn −1…1
uniform float uBong;      // độ đậm bóng (1 = như thật)
uniform vec3 uCan;        // hệ số cân sáng / cân trắng cho món đồ
uniform float uHat;       // màu nền hắt lên món đồ
uniform float uXemGoc;    // 1 = chỉ vẽ ảnh gốc
uniform float uTrong;     // 1 = đồ thuỷ tinh trong suốt
uniform float uNet;       // nhấn nét kính: 1 = kính dày rõ nét sẵn, tới 4 = thành mỏng gần như vô hình
uniform vec3 uKinh;       // màu riêng của kính: lượng hút từng kênh ở chỗ dày (0 = kính không màu)
uniform vec4 uVanK;       // ảnh bề mặt: cao/rộng, xoay 90° (0/1), độ tương phản vân, kiểu chi tiết mịn (0 không, 1 thớ gỗ, 2 vữa)
uniform float uVanMau;    // 1 = nhuộm vân theo uMau, 0 = giữ nguyên màu ảnh bề mặt

float sang(vec3 c){ return dot(c,vec3(.2126,.7152,.0722)); }

// ── nhiễu ──
uvec2 tron(uvec2 v){ v=v*1664525u+1013904223u; v.x+=v.y*1664525u; v.y+=v.x*1664525u; v^=v>>16u; v.x+=v.y*1664525u; v.y+=v.x*1664525u; v^=v>>16u; return v; }
vec2 bam2(vec2 p){ uvec2 v=tron(uvec2(ivec2(floor(p))+ivec2(32768))); return vec2(v)/4294967295.; }
float bam(vec2 p){ return bam2(p).x; }
float nhieu(vec2 p){ vec2 i=floor(p), f=fract(p); f=f*f*f*(f*(f*6.-15.)+10.);
  return mix(mix(bam(i),bam(i+vec2(1,0)),f.x), mix(bam(i+vec2(0,1)),bam(i+vec2(1,1)),f.x), f.y); }
// fbm có khử răng cưa: tầng nào mịn hơn 1 pixel thì tắt dần. fw = cỡ một pixel theo đơn vị vân.
float may(vec2 p, vec2 fw, int tang){ float s=0., a=.5, t=0.; mat2 m=mat2(.8,.6,-.6,.8); float f=1.;
  for(int i=0;i<8;i++){ if(i>=tang) break; float k=1.-smoothstep(.3,.75,f*max(fw.x,fw.y)); s+=a*mix(.5,nhieu(p),k); t+=a; a*=.5; p=m*p*2.03+17.3; f*=2.03; }
  return s/t; }

// ── chất liệu: trả về màu; cao = độ lồi lõm (để đèn quét tạo khối) ──
struct Chat { vec3 mau; float cao; };

Chat giay(vec2 p, vec2 fw){
  float hat = may(p*420., fw*420., 2)-.5, xo = may(p*vec2(60.,90.), fw*90., 4)-.5;
  return Chat(uMau*(1.+.016*xo+.028*hat), .00012*hat);
}
Chat lanh(vec2 p, vec2 fw){
  const float F=330.;
  p += .0016*(vec2(may(p*9.,fw*9.,3), may(p*9.+40.,fw*9.,3))-.5);
  vec2 u=p*F, i=floor(u), f=fract(u);
  // mỗi sợi một độ dày, một sắc; dọc theo sợi thay đổi chậm (sợi lanh thô không đều)
  float dx=.62+.76*nhieu(vec2(i.x*7.1, u.y*.045)), dy=.62+.76*nhieu(vec2(u.x*.045, i.y*5.3+90.));
  float sx=1.-pow(abs(2.*f.x-1.),2.2)/dx, sy=1.-pow(abs(2.*f.y-1.),2.2)/dy;
  bool tren = mod(i.x+i.y,2.)<1.;
  float c = tren ? max(sx, sy*.55) : max(sy, sx*.55);
  float sac = tren ? nhieu(vec2(i.x*3.7,u.y*.03)+7.) : nhieu(vec2(u.x*.03,i.y*4.1)+31.);
  float ro = 1.-smoothstep(.28,.62,F*max(fw.x,fw.y));
  float vet = nhieu(vec2(p.x*3.,p.y*F*.35))*.5+nhieu(vec2(p.x*F*.35,p.y*3.))*.5-.5; // sợi thô nhìn từ xa
  float roVet = 1.-smoothstep(.3,.8,F*.35*max(fw.x,fw.y));
  float nep = may(p*vec2(1.7,2.6)+3., fw*2.6, 3)-.5;
  float s = mix(.80, .52+.50*clamp(c,0.,1.), ro) * mix(1., .86+.28*sac, ro);
  return Chat(uMau*s*1.22*(1.+.16*vet*roVet+.05*nep), .0006*clamp(c,0.,1.)*ro + .010*nep);
}
Chat terrazzo(vec2 p, vec2 fw){
  vec3 m=uMau*(1.+.05*(may(p*140.,fw*140.,3)-.5)+.06*(may(p*3.,fw*3.,4)-.5));
  for(int l=0;l<4;l++){
    float F=l==0?20.:l==1?34.:l==2?62.:120., tl=l==0?.30:l==1?.38:l==2?.42:.40; vec2 u=p*F+float(l)*19.7, o=floor(u);
    float d1=9.,d2=9.; vec2 id=vec2(0.);
    for(int y=-1;y<=1;y++) for(int x=-1;x<=1;x++){ vec2 c=o+vec2(x,y); vec2 h=bam2(c+float(l)*71.); vec2 e=c+.2+.6*h-u;
      float g=6.28*h.y; e=mat2(cos(g),sin(g),-sin(g),cos(g))*e*vec2(.8+.5*h.x,1.25-.4*h.x);
      float d=max(max(abs(e.x)*.95+abs(e.y)*.42,abs(e.y)*1.05),dot(e,vec2(-.62,.78))); if(d<d1){d2=d1;d1=d;id=c;} else if(d<d2) d2=d; }
    vec2 h=bam2(id+300.+float(l)*13.); float co=step(h.x,tl); float mep=min(.22+.16*h.y-d1,(d2-d1)*.6);
    float a=co*smoothstep(-.5*F*fw.x,.5*F*fw.x+.012,mep)*(1.-smoothstep(.35,.9,F*fw.x));
    float k=fract(h.y*7.3+h.x*3.1);
    vec3 hc=k<.30?uMau2:k<.55?uMau3:k<.75?mix(uMau3,vec3(.86,.84,.80),.75):k<.9?mix(uMau2,uMau,.55):mix(uMau3,vec3(.05),.6);
    m=mix(m,hc*(.86+.28*may(u*2.2,vec2(F*fw.x*2.2),3)),a*.90);
  }
  return Chat(m,0.);
}
Chat anhVan(vec2 p, vec2 fw){
  // vân gỗ mặc định chạy ngang ảnh; ảnh quét dọc thì xoay
  vec2 u=mix(p,vec2(p.y,-p.x),uVanK.y), g=mix(fw,fw.yx,uVanK.y);
  vec2 uk=vec2(u.x,u.y/uVanK.x), gk=vec2(g.x,g.y/uVanK.x);
  vec3 t=textureGrad(uVan,uk,vec2(gk.x,0.),vec2(0.,gk.y)).rgb;
  vec3 tb=textureLod(uVan,vec2(.5),12.).rgb;
  vec3 k=t/max(tb,vec3(.01)); vec3 nhuom=uMau*pow(max(k,vec3(.02)),vec3(uVanK.z));
  vec3 m=mix(t,nhuom,uVanMau); float cao=0.;
  if(uVanK.w>1.5){                              // vữa: hạt mịn + mây loang rất nhẹ
    float hat=may(p*260.,fw*260.,3)-.5, may1=may(p*2.3+3.,fw*2.3,5)-.5;
    m*=1.+.10*hat+.14*may1; cao=.00030*hat+.0016*sang(k);
  } else if(uVanK.w>.5){                        // gỗ: thớ mảnh và lỗ mạch dọc theo thớ, thứ mà ảnh quét 512 px không giữ được
    float so=may(vec2(p.x*7.,p.y*330.),vec2(fw.x*7.,fw.y*330.),3)-.5;
    float mach=smoothstep(.62,.82,may(vec2(p.x*22.,p.y*620.),vec2(fw.x*22.,fw.y*620.),2))*(1.-smoothstep(.3,.8,620.*fw.y));
    m*=(1.+.20*so)*(1.-.20*mach);
  }
  return Chat(m,cao);
}
Chat chat(vec2 p, vec2 fw){
  if(uChat==1) return lanh(p,fw); if(uChat==2) return terrazzo(p,fw); if(uChat==3) return anhVan(p,fw);
  return giay(p,fw);
}
Chat chatCoKhoi(vec2 p, vec2 fw, out float khoi){
  Chat c=chat(p,fw); khoi=1.;
  if(uChat==1||(uChat==3&&uVanK.w>1.5)){ // đèn quét nghiêng ⇒ chỗ lồi sáng, chỗ lõm tối
    float e=max(max(fw.x,fw.y)*1.2,.0008);
    float hx=chat(p+vec2(e,0.),fw).cao-c.cao, hy=chat(p+vec2(0.,e),fw).cao-c.cao;
    khoi=clamp(1.+(hx*-uDen*1.0+hy*.7)/e*.55, .72, 1.28);
  }
  return c;
}

vec3 veSrgb(vec3 c){ return mix(c*12.92, 1.055*pow(max(c,vec3(1e-6)),vec3(1./2.4))-.055, step(.0031308,c)); }

// Nền mới (chưa có bóng) tại điểm q (đơn vị = bề rộng ảnh, y xuống)
vec3 nenMoi(vec2 q){
  // bảng phối cảnh theo hàng: x = độ xa, y = quãng đường trên mặt nền, z = "là tường" 0–1, w = co giãn theo dọc
  float r=clamp(q.y/uTi,0.,1.)*float(textureSize(uMat,0).y-1); int r0=int(floor(r)); int r1=min(r0+1,textureSize(uMat,0).y-1);
  vec4 m=mix(texelFetch(uMat,ivec2(0,r0),0),texelFetch(uMat,ivec2(0,r1),0),fract(r));
  float px=1./uCo.x;
  vec2 p=vec2((q.x-uXTam)*m.x, m.y)/uCoVan+uGoc*vec2(13.7,7.9);
  vec2 fw=vec2(m.x,m.w)*px/uCoVan;
  float xaNet=mix(1.,3.,smoothstep(.15,.7,max(0.,uTam-q.y))); // phía xa hơi mất nét như ống kính thật
  float khoi; Chat c=chatCoKhoi(p,fw*xaNet,khoi);
  vec3 mau=c.mau*khoi;
  // ánh sáng: đèn lớn một bên, sáng dần về phía đèn, tối nhẹ ở góc và phía trên tường
  vec2 v=vec2(q.x-uXTam, q.y-(uTam-.18));
  float quang=1.06+.10*uDen*v.x*1.4-.17*dot(v*vec2(.95,.72),v*vec2(.95,.72));
  if(uBan>.5){
    float tuong=1.-smoothstep(-.0045,.0045,q.y-uYChan);
    float vt=may(q*2.2+uGoc*3.,vec2(px)*2.2,4)-.5;
    vec3 tm=uTuong*(1.+.05*vt)*(1.-.10*smoothstep(0.,.9,uYChan-q.y));
    tm*=1.-.16*exp(-max(0.,uYChan-q.y)/.035);              // tối nhẹ nơi tường gặp bàn
    mau*=1.-.10*exp(-max(0.,q.y-uYChan)/.05);
    mau=mix(mau,tm,tuong);
  } else quang*=1.-.075*m.z;
  return mau*max(quang,.5);
}

void main(){
  vec2 uv=uCua.xy+vUv*uCua.zw;                 // toạ độ trên ảnh gốc
  vec2 q=vec2(vUv.x,vUv.y*uTi);
  vec2 kUv=clamp(uv,uBuoc,1.-uBuoc);
  float trongKhung=step(0.,uv.x)*step(uv.x,1.)*step(0.,uv.y)*step(uv.y,1.);
  vec4 A=texture(uAnh,kUv); vec3 I=A.rgb;
  if(uXemGoc>.5){ ra=vec4(mix(vec3(.93),veSrgb(I),trongKhung),1.); return; }
  float a=A.a*trongKhung;
  a=clamp((a-.07)/.86,0.,1.);
  vec4 ph=texture(uPhong,kUv);                 // phông cũ (còn bóng) + hệ số bóng
  float quanh=texture(uQuanh,kUv).r;
  vec4 vung=texture(uDuc,kUv);                 // đục / trong, vùng đường cắt bỏ sót, bóng thô sau món đồ, bóng tiếp xúc
  float trong=0.;                              // 1 = chỗ này là thuỷ tinh trong
  if(uTrong>0.){
    trong=1.-smoothstep(.3,.7,vung.r);
    // sát ranh giới đục–trong: bản đồ vùng đục thô hơn ảnh, điểm nào y hệt phông cũ thì là kính chứ không phải kim loại
    if(trong<1.){
      vec3 le=abs(textureLod(uAnh,kUv,uBac*.45).rgb/max(ph.rgb,vec3(.02))-1.); float giong=1.-smoothstep(.04,.13,max(le.r,max(le.g,le.b)));
      float giap=0.;
      for(int k=0;k<8;k++){ float g=float(k)*.7854; vec2 o=kUv+vec2(cos(g),sin(g)/uTiAnh)*.011;
        giap=max(giap,step(.5,textureLod(uAnh,o,1.).a)*(1.-smoothstep(.2,.5,texture(uDuc,o).r))); }
      trong=max(trong,giong*giap);
    }
    trong*=uTrong;
  }
  // gọt viền: ở vùng mép và sợi mảnh, điểm nào còn y màu phông cũ thì không phải món đồ
  vec4 gan=texture(uGan,kUv);
  float moc=clamp(1.45*length(I-ph.rgb)/max(length(gan.rgb-ph.rgb),.02)-.12,0.,1.);
  a=mix(a,min(a,moc),(1.-trong)*gan.a*(1.-smoothstep(.66,.95,textureLod(uAnh,kUv,uBac).a)));
  a=max(a,smoothstep(.1,.6,vung.g)*moc*trongKhung);   // tay cầm, dây, quai mà đường cắt bỏ sót
  vec2 ngoai=max(max(-uv,uv-1.),0.);            // khung mới rộng hơn ảnh gốc ⇒ bóng nhạt dần ra ngoài
  float s=mix(ph.a,1.,smoothstep(0.,.14,length(ngoai)));

  // bóng tiếp xúc ngay dưới chân; chân bằng thuỷ tinh cho ánh sáng lọt qua nên gần như không có
  s*=1.-.5*vung.a*(1.-.8*uTrong*(1.-smoothstep(.3,.7,vung.r)))*(1.-smoothstep(0.,.05,length(ngoai)));

  s=mix(s,1.,uBan*.85*(1.-smoothstep(uYChan-.05,uYChan+.02,q.y)));  // tường ở xa phía sau, không hứng bóng sàn

  vec3 N0=nenMoi(q);
  // bóng: nhân thẳng; phần rất tối giữ lại chút ánh hắt của chính màu nền
  // nền sẫm hoặc có vân thì cùng một tỉ lệ bóng trông nhạt hơn trên giấy trắng ⇒ đậm thêm một chút
  float sb=pow(clamp(s,.02,1.),uBong*(1.+(uChat==0?.2:.6)*(1.-smoothstep(.1,.8,sang(uMau)))));
  vec3 N=N0*mix(vec3(sb),pow(vec3(sb),1.+.35*(1.-uMau/max(max(uMau.r,uMau.g),max(uMau.b,.02)))),.6);

  // kính có màu thì ánh sáng lọt qua nhuộm luôn vào bóng
  float coMau=uTrong*smoothstep(.2,.6,length(uKinh));
  N*=exp(-uKinh/max(length(uKinh),.5)*.75*coMau*(1.-sb)*(1.-smoothstep(.3,.7,vung.r)));

  // món đồ: gỡ phần phông cũ lẫn trong pixel mép rồi mới cân màu
  vec3 F=a>.003?clamp((I-(1.-a)*ph.rgb)/max(a,.05),0.,1.):I;
  float mep=smoothstep(1.,.55,quanh);
  float day=smoothstep(uTam-.16,uTam+.01,q.y);
  vec3 sac=uBan>.5?mix(uTuong,uMau,smoothstep(uYChan-.02,uYChan+.06,q.y)):uMau; sac/=max(sang(sac),.02); sac=mix(vec3(1.),clamp(sac,.4,1.9),.8);
  vec3 D=F*uCan*mix(vec3(1.),sac,uHat*clamp(.55*mep+.40*day,0.,1.));
  D=mix(D,1.-.16*exp(-(D-.84)/.16),step(.84,D));          // vùng sáng nén mềm, không cháy

  // thuỷ tinh: ảnh gốc = phông cũ × độ truyền + đèn phản chiếu ⇒ giữ hai thứ đó, thay phông cũ bằng nền mới
  if(trong>0.){
    // chia cho phông SẠCH (không bóng): bóng thật nhìn xuyên qua đáy ly vẫn nằm trong T, không nhân bóng thêm lần nữa
    vec3 pc=max(ph.rgb/max(vung.b,.1),vec3(.02)); float lp=sang(pc);
    vec3 T=I/pc;
    // khúc xạ: thành kính dày bẻ cong hoa văn nền. Độ dốc sáng tối của ảnh gốc cho biết mặt kính đang nghiêng về đâu
    vec2 e=vec2(.0035,.0035/uTi)*vec2(uCua.z,uCua.w); float b=uBac*.5;
    vec2 g=vec2(sang(textureLod(uAnh,kUv+vec2(e.x,0.),b).rgb)-sang(textureLod(uAnh,kUv-vec2(e.x,0.),b).rgb),
                sang(textureLod(uAnh,kUv+vec2(0.,e.y),b).rgb)-sang(textureLod(uAnh,kUv-vec2(0.,e.y),b).rgb))/lp;
    if(coMau>0.){                                            // kính dày nhiều mặt cắt: độ dốc lấy rộng và mượt, kẻo vân gỗ gãy răng cưa
      vec2 g2=vec2(0.); float b2=uBac*.9;
      for(int k=1;k<=3;k++){ vec2 o=e*(1.+1.1*float(k)), c=e*.8*vec2(k==2?-1.:1.,k==3?-1.:1.);
        g2+=vec2(sang(textureLod(uAnh,kUv+c+vec2(o.x,0.),b2).rgb)-sang(textureLod(uAnh,kUv+c-vec2(o.x,0.),b2).rgb),
                 sang(textureLod(uAnh,kUv+c+vec2(0.,o.y),b2).rgb)-sang(textureLod(uAnh,kUv+c-vec2(0.,o.y),b2).rgb)); }
      g2/=3.*lp; g=mix(g,g2*.4*smoothstep(.06,.3,length(g2)),coMau); // đáy phẳng thì vân nền vẫn thẳng
    }
    vec3 nk=nenMoi(q+clamp(g*.10,-.03,.03));
    float ln=sang(nk), toi=1.-smoothstep(.02,.06,ln), vua=1.-smoothstep(.25,.75,ln);
    // chỗ kính dày / nghiêng tối đi: nhân vào màu nền nên vẫn mang màu nền chứ không xám
    vec3 tr=pow(clamp(T,0.,1.),vec3(mix(1.05,1.5,vua)+.5*(1.-smoothstep(.05,.2,ln))));
    // thành mỏng gần như vô hình trên phông trắng: nhấn NÉT (viền, vành miệng) so với vùng quanh nó, không nhấn cả mảng kẻo nổi hạt màu
    float net=(uNet-1.)*(.35+.65*vua);
    float quanhNo=.25*(sang(textureLod(uAnh,kUv+e*vec2(1.5,.6),uBac).rgb)+sang(textureLod(uAnh,kUv+e*vec2(-1.5,-.6),uBac).rgb)
                      +sang(textureLod(uAnh,kUv+e*vec2(-.6,1.5),uBac).rgb)+sang(textureLod(uAnh,kUv+e*vec2(.6,-1.5),uBac).rgb));
    float nd=sang(texture(uAnh,kUv,.7).rgb)/max(quanhNo,.02);
    tr*=pow(clamp(nd+.018,.3,1.),1.6*net);
    // đèn phản chiếu: phần sáng hơn phông, tính theo khoảng còn lại tới trắng ⇒ trên nền nào cũng lên trắng đúng mức
    float lm=mix(sang(I),sang(texture(uAnh,kUv,1.5).rgb),.5);
    float hl=clamp((lm-lp)/max(1.-lp,.06),0.,1.); hl=hl*hl*(3.-2.*hl); hl=1.-pow(1.-hl,1.+.5*net);
    vec3 K=nk*tr;
    // nền rất tối thì chỗ dày không thể tối hơn nữa; ở studio nó bắt sáng viền ⇒ lật thành nét sáng
    K+=toi*max(0.,.95-clamp(sang(T)*pow(clamp(nd+.018,.3,1.),1.2*net),0.,1.))*.42*uCan;
    // kính CÓ MÀU. Trên phông trắng, ánh sáng đi từ SAU ra nên cả món sáng đều; trên nền đậm thì ngược lại: lòng kính mỏng
    // phải TỐI và trong (nhìn xuống nền), chỉ chỗ dày và cạnh mới hứng đèn studio mà rực lên màu của kính. Để chỗ mỏng cũng
    // sáng thì kính trông như nhựa đục; để chỗ mỏng không ám màu thì nó hoá xám.
    if(coMau>0.){
      vec3 l=-log(clamp(textureLod(uAnh,kUv,1.).rgb/pc,.03,1.)); l-=min(l.r,min(l.g,l.b));
      float d=dot(l,uKinh)/dot(uKinh,uKinh);                 // dày bao nhiêu: 0 = mỏng tang, 1 = chỗ dày điển hình
      float dam=1.-smoothstep(.05,.6,ln);                    // nền đậm bao nhiêu; nền sáng thì gần như ảnh gốc
      float tan=mix(.07,.78,smoothstep(.12,1.4,d));          // phần ánh sáng đến từ studio thay vì từ mặt bàn
      vec3 rieng=pow(min(T,1.5),vec3(1.+.45*dam))*exp(-uKinh*.75*dam*max(0.,1.-1.4*d))*pow(clamp(nd,.3,1.7),2.5*dam);
      vec3 M=nk*clamp(T,0.,1.)*exp(-uKinh*.3*dam)*(1.-tan)+rieng*tan;
      M+=dam*exp(-uKinh*.42)*smoothstep(1.03,1.38,nd)*.34;   // mặt cắt sáng hơn quanh nó: trên phông trắng chìm mất, ở đây bật lên
      // mảng nhạt, sáng hẳn lên giữa lòng kính đậm là đèn soi trên mặt kính chứ không phải chỗ mỏng: giữ nguyên
      vec3 rong=textureLod(uAnh,kUv,uBac+1.8).rgb, lr=-log(clamp(rong/pc,.03,1.)); lr-=min(lr.r,min(lr.g,lr.b));
      M=mix(M,min(T,1.),smoothstep(.95,1.35,dot(lr,uKinh)/length(uKinh))*smoothstep(1.2,1.6,sang(I)/max(sang(rong),.02)));
      K=mix(K,M,coMau);
    }
    K=mix(K,vec3(1.),hl*.95)+.008;
    D=mix(D,K,trong);
  }
  vec3 C=mix(N,D,a);
  vec3 o=veSrgb(clamp(C,0.,1.));
  // hạt rất nhẹ: chống vằn màu khi nén JPG
  vec2 h=bam2(gl_FragCoord.xy+vec2(uGoc*91.,0.)); o+=(h.x+h.y-1.)*(1.2-.6*a)/255.;
  ra=vec4(o,1.);
}`;class ln{constructor(t){this.canvas=t;const n=t.getContext("webgl2",{alpha:!1,antialias:!1,depth:!1,preserveDrawingBuffer:!0,powerPreference:"high-performance"});if(!n)throw new Error("Trình duyệt này không hỗ trợ WebGL2 — hãy dùng Chrome, Edge hoặc Safari 17 trở lên.");this.gl=n,this.coMax=n.getParameter(n.MAX_TEXTURE_SIZE);const o=(u,r)=>{const e=n.createShader(u);if(n.shaderSource(e,r),n.compileShader(e),!n.getShaderParameter(e,n.COMPILE_STATUS))throw new Error("Shader: "+n.getShaderInfoLog(e));return e},h=n.createProgram();if(n.attachShader(h,o(n.VERTEX_SHADER,sn)),n.attachShader(h,o(n.FRAGMENT_SHADER,fn)),n.bindAttribLocation(h,0,"aPos"),n.linkProgram(h),!n.getProgramParameter(h,n.LINK_STATUS))throw new Error("Shader: "+n.getProgramInfoLog(h));this.prog=h,n.bindBuffer(n.ARRAY_BUFFER,n.createBuffer()),n.bufferData(n.ARRAY_BUFFER,new Float32Array([-1,-1,3,-1,-1,3]),n.STATIC_DRAW),n.enableVertexAttribArray(0),n.vertexAttribPointer(0,2,n.FLOAT,!1,0,0),this.mat=this.texture(n.NEAREST,n.NEAREST)}canvas;gl;prog;vt=new Map;mat;van=new Map;coMax;u(t){return this.vt.has(t)||this.vt.set(t,this.gl.getUniformLocation(this.prog,t)),this.vt.get(t)}texture(t,n,o="kep"){const h=this.gl,u=h.createTexture();h.bindTexture(h.TEXTURE_2D,u),h.texParameteri(h.TEXTURE_2D,h.TEXTURE_MIN_FILTER,t),h.texParameteri(h.TEXTURE_2D,h.TEXTURE_MAG_FILTER,n);const r=o==="lap"?h.REPEAT:o==="guong"?h.MIRRORED_REPEAT:h.CLAMP_TO_EDGE;return h.texParameteri(h.TEXTURE_2D,h.TEXTURE_WRAP_S,r),h.texParameteri(h.TEXTURE_2D,h.TEXTURE_WRAP_T,r),u}tuDuLieu(t,n,o,h,u,r=!1){const e=this.gl,i=this.texture(r?e.LINEAR_MIPMAP_LINEAR:e.LINEAR,e.LINEAR);return e.pixelStorei(e.UNPACK_ALIGNMENT,1),e.texImage2D(e.TEXTURE_2D,0,h,n,o,0,u,e.UNSIGNED_BYTE,t),r&&e.generateMipmap(e.TEXTURE_2D),i}nap(t,n){const o=this.gl;return{anh:this.tuDuLieu(new Uint8Array(t.du.buffer,t.du.byteOffset,t.du.byteLength),t.w,t.h,o.SRGB8_ALPHA8,o.RGBA,!0),phong:this.tuDuLieu(n.phong,n.w,n.h,o.SRGB8_ALPHA8,o.RGBA),quanh:this.tuDuLieu(n.quanh.du,n.quanh.w,n.quanh.h,o.R8,o.RED),gan:this.tuDuLieu(n.gan.du,n.gan.w,n.gan.h,o.SRGB8_ALPHA8,o.RGBA),duc:this.tuDuLieu(n.duc.du,n.duc.w,n.duc.h,o.RGBA8,o.RGBA),w:t.w,h:t.h,pt:n}}xa(t){for(const n of[t.anh,t.phong,t.quanh,t.gan,t.duc])this.gl.deleteTexture(n)}coVan(t){return this.van.has(t)}napVan(t,n){const o=this.van.get(t);o&&this.gl.deleteTexture(o.t);const h=this.gl,u=this.texture(h.LINEAR_MIPMAP_LINEAR,h.LINEAR,t?"lap":"guong");h.texImage2D(h.TEXTURE_2D,0,h.SRGB8_ALPHA8,h.RGBA,h.UNSIGNED_BYTE,n),h.generateMipmap(h.TEXTURE_2D),this.van.set(t,{t:u,ti:n.height/n.width})}ve(t,n,o,h,u,r=!1){const{gl:e}=this,{pt:i}=t;this.canvas.width!==h&&(this.canvas.width=h),this.canvas.height!==u&&(this.canvas.height=u),e.viewport(0,0,h,u),e.useProgram(this.prog);const l=u/h,p=(i.hop.y1-o.y)/o.h*l,L=((i.hop.x0+i.hop.x1)/2-o.x)/o.w,b=(i.hop.y1-i.hop.y0)/o.h*l,w=n.tuong!==null&&n.goc<80,T=b<.3?b+.1:Math.min(.36,Math.max(.24,b*.45)),A=w?Math.max(l*.16,p-T):p-.36,g=(f,U,k)=>{e.activeTexture(e.TEXTURE0+f),e.bindTexture(e.TEXTURE_2D,k),e.uniform1i(this.u(U),f)};g(0,"uAnh",t.anh),g(2,"uPhong",t.phong),g(3,"uQuanh",t.quanh),g(4,"uMat",this.mat);const c=gn({ti:l,yDay:p,yChan:A,goc:n.goc,phong:1/o.w});e.texImage2D(e.TEXTURE_2D,0,e.RGBA32F,1,c.length/4,0,e.RGBA,e.FLOAT,c);const v=n.loai==="anh"&&n.van?this.van.get(n.van.url):void 0;g(5,"uVan",v?.t??t.anh),e.uniform4f(this.u("uVanK"),v?.ti??1,n.van?.xoay?1:0,n.van?.gat??1,n.van?.min??0),e.uniform1f(this.u("uVanMau"),n.van?.nhuom?1:0),g(6,"uGan",t.gan),g(7,"uDuc",t.duc),e.uniform1f(this.u("uBac"),Math.max(0,Math.log2(t.w/150)));const s=Math.max(.05,on(...i.mauPhong)),m=Math.pow(Math.min(1.7,Math.max(.75,.8/s)),i.bongThat?n.canSang:0),x=i.mauPhong.map(f=>m*Math.pow(Math.min(1.35,Math.max(.74,s/Math.max(f,.02))),i.bongThat?n.canTrang:0));e.uniform4f(this.u("uCua"),o.x,o.y,o.w,o.h),e.uniform2f(this.u("uCo"),h,u),e.uniform1f(this.u("uTi"),l),e.uniform1f(this.u("uTiAnh"),t.h/t.w),e.uniform2f(this.u("uBuoc"),.5/t.w,.5/t.h),e.uniform1i(this.u("uChat"),n.loai==="anh"&&!v?0:un[n.loai]),e.uniform3fv(this.u("uMau"),I(n.mau)),e.uniform3fv(this.u("uMau2"),I(n.mau2)),e.uniform3fv(this.u("uMau3"),I(n.mau3)),e.uniform3fv(this.u("uTuong"),I(n.tuong??n.mau)),e.uniform1f(this.u("uBan"),w?1:0),e.uniform1f(this.u("uYChan"),A),e.uniform1f(this.u("uTam"),p),e.uniform1f(this.u("uXTam"),L),e.uniform1f(this.u("uCoVan"),n.coVan*(v?n.van.rong:1)),e.uniform1f(this.u("uGoc"),n.hat),e.uniform1f(this.u("uDen"),i.huongDen),e.uniform1f(this.u("uBong"),n.bong),e.uniform3f(this.u("uCan"),x[0],x[1],x[2]),e.uniform1f(this.u("uHat"),.35),e.uniform1f(this.u("uTrong"),n.thuyTinh?1:0),e.uniform1f(this.u("uNet"),Math.min(4,Math.max(1,.3/Math.max(.03,i.netKinh)))),e.uniform3fv(this.u("uKinh"),i.sacKinh),e.uniform1f(this.u("uXemGoc"),r?1:0),e.drawArrays(e.TRIANGLES,0,3)}}const q=new OffscreenCanvas(16,16);let vn=null;const d=()=>vn??=new ln(q),E=new Map,xn=1e3,pn=(navigator.deviceMemory??8)>=8?80:24,W=a=>createImageBitmap(a,{premultiplyAlpha:"none",imageOrientation:"from-image"});async function Z(a){return Promise.all([W(a.anh),W(a.cat)])}async function yn(a){const t=E.get(a);if(!t)throw new Error("Ảnh chưa nạp");if(!t.nho){const[o,h]=await Z(t);t.nho=d().nap(J(o,h,xn,t.net),t.pt),o.close(),h.close()}E.delete(a),E.set(a,t);let n=0;for(const[,o]of[...E].reverse())o.nho&&++n>pn&&(d().xa(o.nho),o.nho=null);return t.nho}async function K(a){if(!a||!a.url||d().coVan(a.url))return;const t=await fetch(a.url);if(!t.ok)throw new Error("Không tải được ảnh chất liệu");const n=await createImageBitmap(await t.blob());d().napVan(a.url,n),n.close()}let dn=null;function bn(){const a={w:1,h:1,phong:new Uint8Array([200,200,200,255]),gan:{w:1,h:1,du:new Uint8Array(4)},quanh:{w:1,h:1,du:new Uint8Array(1)},duc:{w:1,h:1,du:new Uint8Array([0,0,255,0])},tiTrong:0,netKinh:0,sacKinh:[0,0,0],hop:{x0:.3,y0:.3,x1:.7,y1:.72},cham:{trai:!1,phai:!1,tren:!1,duoi:!1},huongDen:1,mauPhong:[.7,.7,.7],mauDo:[.5,.5,.5],mauNhan:[.5,.5,.5],doRuc:0,bongThat:!1,nhac:[]};return dn??=d().nap({w:1,h:1,du:new Uint8ClampedArray(4)},a)}async function Mn(a){switch(a.loai){case"nap":{const t=E.get(a.id);return t?.nho&&d().xa(t.nho),E.set(a.id,{anh:a.anh,cat:a.cat,net:a.net,pt:a.pt,nho:null}),null}case"ve":{await K(a.kieu.van);const t=await yn(a.id);return d().ve(t,a.kieu,a.cua,a.rong,a.cao,a.goc),q.transferToImageBitmap()}case"xuat":{const t=E.get(a.id);if(!t)throw new Error("Ảnh chưa nạp");await K(a.kieu.van);const[n,o]=await Z(t),h=d().nap(J(n,o,d().coMax,t.net),t.pt);n.close(),o.close();try{return d().ve(h,a.kieu,a.cua,a.rong,a.cao),await q.convertToBlob({type:a.dinh,quality:.93})}finally{d().xa(h)}}case"mau":return await K(a.kieu.van),d().ve(bn(),a.kieu,{x:0,y:0,w:1,h:1},a.rong,a.cao),q.transferToImageBitmap();case"bo":{const t=E.get(a.id);return t?.nho&&d().xa(t.nho),E.delete(a.id),null}}}let j=Promise.resolve();self.onmessage=a=>{const{so:t,viec:n}=a.data;j=j.then(async()=>{try{const o=await Mn(n);self.postMessage({so:t,kq:o},o instanceof ImageBitmap?[o]:[])}catch(o){self.postMessage({so:t,loi:o.message||String(o)})}})};
