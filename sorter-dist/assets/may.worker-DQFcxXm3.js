const Z=Float32Array.from({length:256},(a,n)=>n/255<=.04045?n/255/12.92:((n/255+.055)/1.055)**2.4);function P(a,n,t){const o=Math.max(1,Math.round(t));let e=a;for(let u=0;u<3;u++)for(const[m,h]of[[1,n],[n,1]]){const g=new Float32Array(n*n);for(let v=0;v<n;v++){const c=v*h;let T=0;for(let f=-o;f<=o;f++)T+=e[c+Math.min(n-1,Math.max(0,f))*m];for(let f=0;f<n;f++)g[c+f*m]=T/(2*o+1),T+=e[c+Math.min(n-1,f+o+1)*m]-e[c+Math.max(0,f-o)*m]}e=g}return e}function cn(a,n,t,o){const{w:e,h:u,du:m}=a,h=Math.max((o.x1-o.x0)*e,(o.y1-o.y0)*u)*(1+2*.04),g=(o.x0+o.x1)/2*e-h/2,v=(o.y0+o.y1)/2*u-h/2,c=Math.max(16,Math.min(640,Math.round(h))),T=h/c,f=(i,r)=>i<0?0:i>=r?r-1:i|0,d=new Float32Array(c*c),C=[0,1,2].map(()=>new Float32Array(c*c));for(let i=0;i<c;i++)for(let r=0;r<c;r++){const b=g+(r+.5)*T,w=v+(i+.5)*T;if(b<0||w<0||b>=e||w>=u)continue;const y=(f(w,u)*e+f(b,e))*4,U=m[y+3]/255;if(U<.02)continue;const L=(f(w/u*n.h,n.h)*n.w+f(b/e*n.w,n.w))*4,K=Math.max(.1,t.du[(f(w/u*t.h,t.h)*t.w+f(b/e*t.w,t.w))*4+2]/255);d[i*c+r]=U;for(let N=0;N<3;N++)C[N][i*c+r]=U*Z[m[y+N]]*K/Math.max(.02,Z[n.du[L+N]])}const A=new Float32Array(c*c);for(const[i,r]of[[c*.004,.25],[1,.75]]){const b=P(d,c,i),w=C.map(y=>P(y,c,i));for(let y=0;y<c*c;y++){if(d[y]<.02)continue;const U=w.map(L=>-Math.log(Math.min(1,Math.max(.03,L[y]/Math.max(.02,b[y])))));A[y]+=r*(Math.max(U[0],U[1],U[2])-Math.min(U[0],U[1],U[2]))}}const x=P(d,c,c*.06),s=P(A.map((i,r)=>i*d[r]),c,c*.06).map((i,r)=>Math.min(1,Math.max(0,1.5*(i/Math.max(.02,x[r])-1.3)))),M=A.filter((i,r)=>d[r]>.9).sort(),p=Math.min(1.3,Math.max(.15,M.length?M[Math.floor(M.length*.85)]:1)),l=new Uint8Array(c*c*4);for(let i=0;i<c*c;i++){const r=Math.max(s[i],Math.min(1,Math.max(0,(A[i]/p-.3)/.8999999999999999)));l.fill(Math.round((.03+(.8-.03)*r*r*(3-2*r))*255),i*4,i*4+3),l[i*4+3]=255}return{du:l,canh:c,khung:[g/e,v/u,h/e,h/u]}}const un=(()=>{const a=new Float32Array(256);for(let n=0;n<256;n++){const t=n/255;a[n]=t<=.04045?t/12.92:Math.pow((t+.055)/1.055,2.4)}return a})(),rn=(a,n,t)=>.2126*a+.7152*n+.0722*t,sn=(a,n,t)=>a<n?n:a>t?t:a;function X(a,n,t){const o=sn((t-a)/(n-a),0,1);return o*o*(3-2*o)}const $="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_",F=(a,n)=>($.indexOf(a[n])*64+$.indexOf(a[n+1]))/4095,mn=a=>(/^[tx][\w-]{6,}(\.[tx][\w-]{6,})*$/.test(a)?a.split("."):[]).map(n=>{const t=[];for(let o=3;o+3<n.length;o+=4)t.push([F(n,o),F(n,o+2)]);return{them:n[0]==="t",r:F(n,1),diem:t}});function gn(a,n,t,o){const e=mn(o);if(!e.length)return null;const u=new Uint8Array(n*t),m=new Uint8Array(n*t);for(const{them:h,r:g,diem:v}of e){const c=Math.max(1.5,g*n),T=v.map(([p,l])=>[p*n,l*t]);let[f,d,C,A]=[n,t,-1,-1],x=null;const s=(p,l)=>{const i=Math.max(1,c*.12);let[r,b,w,y]=[0,0,0,0],U=!0;for(let D=-1;D<=1;D++)for(let _=-1;_<=1;_++){const S=Math.round(p+_*i),q=Math.round(l+D*i);if(S<0||q<0||S>=n||q>=t)continue;const k=(q*n+S)*4;r+=a[k],b+=a[k+1],w+=a[k+2],y++;const B=(2*a[k]+5*a[k+1]+a[k+2])/8;x&&(Math.abs(B-x[0])>30||Math.hypot(a[k]-B-x[1],a[k+2]-B-x[2])>12)&&(U=!1)}if(!y)return;const L=(2*r+5*b+w)/(8*y);(!x||U)&&(x=[L,r/y-L,w/y-L]);const[K,N,hn]=x,z=Math.max(0,Math.floor(p-c)),H=Math.min(n-1,Math.ceil(p+c)),j=Math.max(0,Math.floor(l-c)),Q=Math.min(t-1,Math.ceil(l+c));f=Math.min(f,z),C=Math.max(C,H),d=Math.min(d,j),A=Math.max(A,Q);for(let D=j;D<=Q;D++)for(let _=z;_<=H;_++){const S=D*n+_;if(m[S]===255)continue;const q=Math.hypot(_-p,D-l)/c;if(q>=1)continue;const k=S*4,B=(2*a[k]+5*a[k+1]+a[k+2])/8,W=Math.max(Math.abs(B-K)/56,Math.hypot(a[k]-B-N,a[k+2]-B-hn)/24);if(W>=1)continue;const J=255*(1-X(.6,1,W))*(1-X(.86,1,q));J>m[S]&&(m[S]=J)}},M=c*.3;T.forEach(([p,l],i)=>{if(!i)return s(p,l);const[r,b]=T[i-1],w=Math.max(1,Math.ceil(Math.hypot(p-r,l-b)/M));for(let y=1;y<=w;y++)s(r+(p-r)*y/w,b+(l-b)*y/w)});for(let p=d;p<=A;p++)for(let l=p*n+f;l<=p*n+C;l++){const i=m[l];if(!i)continue;m[l]=0;const r=l*4+3;h?(a[r]=Math.max(a[r],i),u[l]=Math.min(u[l],255-i)):(a[r]=Math.min(a[r],255-i),u[l]=Math.max(u[l],i))}}return u}function nn(a,n,t){const e=new OffscreenCanvas(n,t).getContext("2d",{willReadFrequently:!0});return e.imageSmoothingEnabled=!0,e.imageSmoothingQuality="high",e.drawImage(a,0,0,n,t),e.getImageData(0,0,n,t).data}function O(a,n,t,o){const e=Math.min(1,t/a.width),u=Math.max(8,Math.round(a.width*e)),m=Math.max(8,Math.round(a.height*e)),h=nn(a,u,m),g=nn(n,u,m);for(let v=3;v<h.length;v+=4)h[v]=g[v];return{w:u,h:m,du:h,xoa:gn(h,u,m,o)}}const fn={giay:0,lanh:1,terrazzo:2,anh:3},ln=a=>{const n=/^#?([0-9a-f]{6})$/i.exec(a.trim()),t=n?parseInt(n[1],16):13421772;return[t>>16&255,t>>8&255,t&255]},I=a=>ln(a).map(n=>un[n]),vn=1.7;function xn(a,n=1024){const t=new Float32Array(n*4),o=a.ti/(n-1),e=a.goc>=80,u=Math.min(a.goc,80)*Math.PI/180,m=1/Math.sin(u),h=vn*a.phong*Math.tan(u),g=a.yDay-h,v=Math.max(a.yChan,g+h*.12),c=h/(v-g),T=.1,f=s=>{if(e)return 1;const M=s-g>.001?h/(s-g):1e3;return Math.pow(Math.pow(M,-7)+Math.pow(c*1.02,-7),-1/7)},d=s=>e?0:1-X(v-T,v+T,s),C=s=>{if(e)return 1;const M=f(s),p=d(s);return m*M*M*(1-p)+M*p},A=Math.round(a.yDay/o),x=new Float64Array(n);for(let s=A+1;s<n;s++)x[s]=(x[s-1]??0)+C((s-.5)*o)*o;for(let s=Math.min(A,n)-1;s>=0;s--)x[s]=(x[s+1]??0)-C((s+.5)*o)*o;for(let s=0;s<n;s++){const M=s*o;t[s*4]=f(M)/a.phong,t[s*4+1]=x[s]/a.phong,t[s*4+2]=d(M),t[s*4+3]=C(M)/a.phong}return t}const pn=`#version 300 es
in vec2 aPos; out vec2 vUv;
void main(){ vUv = vec2(aPos.x*.5+.5, .5-aPos.y*.5); gl_Position = vec4(aPos,0.,1.); }`,yn=`#version 300 es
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
uniform sampler2D uSang;   // kính có màu: tỉ lệ ánh sáng ĐÈN (không đến từ mặt bàn) ở từng điểm, xem anhsang.ts
uniform vec4 uSangK;      // khung mà bản đồ đó phủ trên ảnh gốc: x, y, rộng, cao (rộng 0 = chưa có)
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

// món đồ có phải kính CÓ MÀU không (0–1)
float kinhMau(){ return uTrong*step(.001,uSangK.z)*smoothstep(.2,.6,length(uKinh)); }
float moNen=1.;            // >1 = nhìn nền qua thành kính dày, vân bị nhoè đi

// Nền mới (chưa có bóng) tại điểm q (đơn vị = bề rộng ảnh, y xuống)
vec3 nenMoi(vec2 q){
  // bảng phối cảnh theo hàng: x = độ xa, y = quãng đường trên mặt nền, z = "là tường" 0–1, w = co giãn theo dọc
  float r=clamp(q.y/uTi,0.,1.)*float(textureSize(uMat,0).y-1); int r0=int(floor(r)); int r1=min(r0+1,textureSize(uMat,0).y-1);
  vec4 m=mix(texelFetch(uMat,ivec2(0,r0),0),texelFetch(uMat,ivec2(0,r1),0),fract(r));
  float px=1./uCo.x;
  vec2 p=vec2((q.x-uXTam)*m.x, m.y)/uCoVan+uGoc*vec2(13.7,7.9);
  vec2 fw=vec2(m.x,m.w)*px/uCoVan;
  float xaNet=mix(1.,3.,smoothstep(.15,.7,max(0.,uTam-q.y))); // phía xa hơi mất nét như ống kính thật
  float khoi; Chat c=chatCoKhoi(p,fw*xaNet*moNen,khoi);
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
  float coMau=kinhMau();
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
    moNen=mix(1.,2.5,coMau); vec3 nk=nenMoi(q+clamp(g*.10,-.03,.03)); moNen=1.;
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
    K=mix(K,vec3(1.),hl*.95)+.008;
    // kính CÓ MÀU: không vẽ thêm màu nào. Phần ánh sáng từ mặt bàn thì đổi theo nền mới, phần từ đèn giữ nguyên như ảnh gốc.
    if(coMau>0.){
      vec3 g=mix(texture(uSang,(kUv-uSangK.xy)/uSangK.zw).rgb,vec3(1.),hl*.9);   // chỗ sáng hơn cả phông chắc chắn là đèn
      // ánh đèn chạy vòng trong kính đi quãng dài hơn nên đậm màu hơn; nền càng sáng càng trả về đúng màu ảnh gốc
      vec3 den=pow(max(T,vec3(0.)),vec3(mix(1.35,1.,smoothstep(.1,.6,ln))));
      K=mix(K,T*(1.-g)*nk+den*g*.8,coMau);
    }
    D=mix(D,K,trong);
  }
  vec3 C=mix(N,D,a);
  vec3 o=veSrgb(clamp(C,0.,1.));
  // hạt rất nhẹ: chống vằn màu khi nén JPG
  vec2 h=bam2(gl_FragCoord.xy+vec2(uGoc*91.,0.)); o+=(h.x+h.y-1.)*(1.2-.6*a)/255.;
  ra=vec4(o,1.);
}`;class Mn{constructor(n){this.canvas=n;const t=n.getContext("webgl2",{alpha:!1,antialias:!1,depth:!1,preserveDrawingBuffer:!0,powerPreference:"high-performance"});if(!t)throw new Error("Trình duyệt này không hỗ trợ WebGL2 — hãy dùng Chrome, Edge hoặc Safari 17 trở lên.");this.gl=t,this.coMax=t.getParameter(t.MAX_TEXTURE_SIZE);const o=(u,m)=>{const h=t.createShader(u);if(t.shaderSource(h,m),t.compileShader(h),!t.getShaderParameter(h,t.COMPILE_STATUS))throw new Error("Shader: "+t.getShaderInfoLog(h));return h},e=t.createProgram();if(t.attachShader(e,o(t.VERTEX_SHADER,pn)),t.attachShader(e,o(t.FRAGMENT_SHADER,yn)),t.bindAttribLocation(e,0,"aPos"),t.linkProgram(e),!t.getProgramParameter(e,t.LINK_STATUS))throw new Error("Shader: "+t.getProgramInfoLog(e));this.prog=e,t.bindBuffer(t.ARRAY_BUFFER,t.createBuffer()),t.bufferData(t.ARRAY_BUFFER,new Float32Array([-1,-1,3,-1,-1,3]),t.STATIC_DRAW),t.enableVertexAttribArray(0),t.vertexAttribPointer(0,2,t.FLOAT,!1,0,0),this.mat=this.texture(t.NEAREST,t.NEAREST)}canvas;gl;prog;vt=new Map;mat;van=new Map;coMax;u(n){return this.vt.has(n)||this.vt.set(n,this.gl.getUniformLocation(this.prog,n)),this.vt.get(n)}texture(n,t,o="kep"){const e=this.gl,u=e.createTexture();e.bindTexture(e.TEXTURE_2D,u),e.texParameteri(e.TEXTURE_2D,e.TEXTURE_MIN_FILTER,n),e.texParameteri(e.TEXTURE_2D,e.TEXTURE_MAG_FILTER,t);const m=o==="lap"?e.REPEAT:o==="guong"?e.MIRRORED_REPEAT:e.CLAMP_TO_EDGE;return e.texParameteri(e.TEXTURE_2D,e.TEXTURE_WRAP_S,m),e.texParameteri(e.TEXTURE_2D,e.TEXTURE_WRAP_T,m),u}tuDuLieu(n,t,o,e,u,m=!1){const h=this.gl,g=this.texture(m?h.LINEAR_MIPMAP_LINEAR:h.LINEAR,h.LINEAR);return h.pixelStorei(h.UNPACK_ALIGNMENT,1),h.texImage2D(h.TEXTURE_2D,0,e,t,o,0,u,h.UNSIGNED_BYTE,n),m&&h.generateMipmap(h.TEXTURE_2D),g}nap(n,t){const o=this.gl;return{anh:this.tuDuLieu(new Uint8Array(n.du.buffer,n.du.byteOffset,n.du.byteLength),n.w,n.h,o.SRGB8_ALPHA8,o.RGBA,!0),phong:this.tuDuLieu(t.phong,t.w,t.h,o.SRGB8_ALPHA8,o.RGBA),quanh:this.tuDuLieu(t.quanh.du,t.quanh.w,t.quanh.h,o.R8,o.RED),gan:this.tuDuLieu(t.gan.du,t.gan.w,t.gan.h,o.SRGB8_ALPHA8,o.RGBA),duc:this.tuDuLieu(t.duc.du,t.duc.w,t.duc.h,o.RGBA8,o.RGBA),w:n.w,h:n.h,pt:t}}napSang(n,t){n.sang&&this.gl.deleteTexture(n.sang.t),n.sang={t:this.tuDuLieu(t.du,t.canh,t.canh,this.gl.RGBA8,this.gl.RGBA),khung:t.khung}}xa(n){for(const t of[n.anh,n.phong,n.quanh,n.gan,n.duc,n.sang?.t])t&&this.gl.deleteTexture(t)}coVan(n){return this.van.has(n)}napVan(n,t){const o=this.van.get(n);o&&this.gl.deleteTexture(o.t);const e=this.gl,u=this.texture(e.LINEAR_MIPMAP_LINEAR,e.LINEAR,n?"lap":"guong");e.texImage2D(e.TEXTURE_2D,0,e.SRGB8_ALPHA8,e.RGBA,e.UNSIGNED_BYTE,t),e.generateMipmap(e.TEXTURE_2D),this.van.set(n,{t:u,ti:t.height/t.width})}ve(n,t,o,e,u,m=!1){const{gl:h}=this,{pt:g}=n;this.canvas.width!==e&&(this.canvas.width=e),this.canvas.height!==u&&(this.canvas.height=u),h.viewport(0,0,e,u),h.useProgram(this.prog);const v=u/e,c=(g.hop.y1-o.y)/o.h*v,T=((g.hop.x0+g.hop.x1)/2-o.x)/o.w,f=(g.hop.y1-g.hop.y0)/o.h*v,d=t.tuong!==null&&t.goc<80,C=f<.3?f+.1:Math.min(.36,Math.max(.24,f*.45)),A=d?Math.max(v*.16,c-C):c-.36,x=(r,b,w)=>{h.activeTexture(h.TEXTURE0+r),h.bindTexture(h.TEXTURE_2D,w),h.uniform1i(this.u(b),r)};x(0,"uAnh",n.anh),x(2,"uPhong",n.phong),x(3,"uQuanh",n.quanh),x(4,"uMat",this.mat);const s=xn({ti:v,yDay:c,yChan:A,goc:t.goc,phong:1/o.w});h.texImage2D(h.TEXTURE_2D,0,h.RGBA32F,1,s.length/4,0,h.RGBA,h.FLOAT,s);const M=t.loai==="anh"&&t.van?this.van.get(t.van.url):void 0;x(5,"uVan",M?.t??n.anh),h.uniform4f(this.u("uVanK"),M?.ti??1,t.van?.xoay?1:0,t.van?.gat??1,t.van?.min??0),h.uniform1f(this.u("uVanMau"),t.van?.nhuom?1:0),x(6,"uGan",n.gan),x(7,"uDuc",n.duc),h.uniform1f(this.u("uBac"),Math.max(0,Math.log2(n.w/150)));const p=Math.max(.05,rn(...g.mauPhong)),l=Math.pow(Math.min(1.7,Math.max(.75,.8/p)),g.bongThat?t.canSang:0),i=g.mauPhong.map(r=>l*Math.pow(Math.min(1.35,Math.max(.74,p/Math.max(r,.02))),g.bongThat?t.canTrang:0));h.uniform4f(this.u("uCua"),o.x,o.y,o.w,o.h),h.uniform2f(this.u("uCo"),e,u),h.uniform1f(this.u("uTi"),v),h.uniform1f(this.u("uTiAnh"),n.h/n.w),h.uniform2f(this.u("uBuoc"),.5/n.w,.5/n.h),h.uniform1i(this.u("uChat"),t.loai==="anh"&&!M?0:fn[t.loai]),h.uniform3fv(this.u("uMau"),I(t.mau)),h.uniform3fv(this.u("uMau2"),I(t.mau2)),h.uniform3fv(this.u("uMau3"),I(t.mau3)),h.uniform3fv(this.u("uTuong"),I(t.tuong??t.mau)),h.uniform1f(this.u("uBan"),d?1:0),h.uniform1f(this.u("uYChan"),A),h.uniform1f(this.u("uTam"),c),h.uniform1f(this.u("uXTam"),T),h.uniform1f(this.u("uCoVan"),t.coVan*(M?t.van.rong:1)),h.uniform1f(this.u("uGoc"),t.hat),h.uniform1f(this.u("uDen"),g.huongDen),h.uniform1f(this.u("uBong"),t.bong),h.uniform3f(this.u("uCan"),i[0],i[1],i[2]),h.uniform1f(this.u("uHat"),.35),h.uniform1f(this.u("uTrong"),t.thuyTinh?1:0),h.uniform1f(this.u("uNet"),Math.min(4,Math.max(1,.3/Math.max(.03,g.netKinh)))),h.uniform3fv(this.u("uKinh"),g.sacKinh),x(8,"uSang",n.sang?.t??n.duc),h.uniform4fv(this.u("uSangK"),n.sang?.khung??[0,0,0,0]),h.uniform1f(this.u("uXemGoc"),m?1:0),h.drawArrays(h.TRIANGLES,0,3)}}const G=new OffscreenCanvas(16,16);let wn=null;const E=()=>wn??=new Mn(G),R=new Map,en=1e3,dn=(navigator.deviceMemory??8)>=8?80:24,tn=a=>createImageBitmap(a,{premultiplyAlpha:"none",imageOrientation:"from-image"});async function Y(a){return Promise.all([tn(a.anh),tn(a.cat)])}async function bn(a){const n=R.get(a);if(!n)throw new Error("Ảnh chưa nạp");if(!n.nho){const[o,e]=await Y(n);n.nho=E().nap(O(o,e,en,n.net),n.pt),o.close(),e.close()}R.delete(a),R.set(a,n);let t=0;for(const[,o]of[...R].reverse())o.nho&&++t>dn&&(E().xa(o.nho),o.nho=null);return n.nho}async function an(a,n,t){if(!(n.sang||!t.thuyTinh||Math.hypot(...a.pt.sacKinh)<.2)){if(!a.sang){const[o,e]=await Y(a),{phong:u,duc:m,hop:h,w:g,h:v}=a.pt;a.sang=cn(O(o,e,en,a.net),{w:g,h:v,du:u},m,h),o.close(),e.close()}E().napSang(n,a.sang)}}async function V(a){if(!a||!a.url||E().coVan(a.url))return;const n=await fetch(a.url);if(!n.ok)throw new Error("Không tải được ảnh chất liệu");const t=await createImageBitmap(await n.blob());E().napVan(a.url,t),t.close()}let Tn=null;function An(){const a={w:1,h:1,phong:new Uint8Array([200,200,200,255]),gan:{w:1,h:1,du:new Uint8Array(4)},quanh:{w:1,h:1,du:new Uint8Array(1)},duc:{w:1,h:1,du:new Uint8Array([0,0,255,0])},tiTrong:0,netKinh:0,sacKinh:[0,0,0],hop:{x0:.3,y0:.3,x1:.7,y1:.72},cham:{trai:!1,phai:!1,tren:!1,duoi:!1},huongDen:1,mauPhong:[.7,.7,.7],mauDo:[.5,.5,.5],mauNhan:[.5,.5,.5],doRuc:0,bongThat:!1,nhac:[]};return Tn??=E().nap({w:1,h:1,du:new Uint8ClampedArray(4)},a)}async function kn(a){switch(a.loai){case"nap":{const n=R.get(a.id);return n?.nho&&E().xa(n.nho),R.set(a.id,{anh:a.anh,cat:a.cat,net:a.net,pt:a.pt,nho:null}),null}case"ve":{await V(a.kieu.van);const n=await bn(a.id);return await an(R.get(a.id),n,a.kieu),E().ve(n,a.kieu,a.cua,a.rong,a.cao,a.goc),G.transferToImageBitmap()}case"xuat":{const n=R.get(a.id);if(!n)throw new Error("Ảnh chưa nạp");await V(a.kieu.van);const[t,o]=await Y(n),e=E().nap(O(t,o,E().coMax,n.net),n.pt);t.close(),o.close();try{return await an(n,e,a.kieu),E().ve(e,a.kieu,a.cua,a.rong,a.cao),await G.convertToBlob({type:a.dinh,quality:.93})}finally{E().xa(e)}}case"mau":return await V(a.kieu.van),E().ve(An(),a.kieu,{x:0,y:0,w:1,h:1},a.rong,a.cao),G.transferToImageBitmap();case"bo":{const n=R.get(a.id);return n?.nho&&E().xa(n.nho),R.delete(a.id),null}}}let on=Promise.resolve();self.onmessage=a=>{const{so:n,viec:t}=a.data;on=on.then(async()=>{try{const o=await kn(t);self.postMessage({so:n,kq:o},o instanceof ImageBitmap?[o]:[])}catch(o){self.postMessage({so:n,loi:o.message||String(o)})}})};
