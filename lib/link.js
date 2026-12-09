// Pulso Link: reemplazo mínimo de PeerJS.
// Señalización y respaldo por MQTT sobre WebSocket (varios brokers públicos a la vez)
// y, cuando se puede, conexión directa WebRTC (misma red wifi = latencia mínima).
(function(){
  const qs=new URLSearchParams(location.search);
  const BROKERS=qs.get('brk')?[qs.get('brk')]:['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt','wss://test.mosquitto.org:8081/mqtt'];
  const NS='pulso-arcade-v1/';
  const enc=new TextEncoder(), dec=new TextDecoder();
  const rnd=n=>Array.from({length:n},()=>'abcdefghijkmnpqrstuvwxyz23456789'[Math.random()*32|0]).join('');
  class Em{ constructor(){this._h={}} on(e,f){(this._h[e]=this._h[e]||[]).push(f);return this} emit(e,...a){(this._h[e]||[]).slice().forEach(f=>{try{f(...a)}catch(x){setTimeout(()=>{throw x})}})} }

  // ---- MQTT 3.1.1 mínimo (QoS 0)
  const str=s=>{const b=enc.encode(s);return [b.length>>8,b.length&255,...b]};
  function pkt(h,body){ const len=[]; let n=body.length; do{let d=n%128;n=Math.floor(n/128);if(n>0)d|=128;len.push(d)}while(n>0); return new Uint8Array([h,...len,...body]); }
  class Broker{
    constructor(url,bus){ this.url=url; this.bus=bus; this.ok=false; this.buf=new Uint8Array(0); this.dead=false; this.open(); }
    open(){ if(this.dead)return; let ws; try{ ws=new WebSocket(this.url,'mqtt'); }catch(x){ return this.retry(); }
      this.ws=ws; ws.binaryType='arraybuffer';
      ws.onopen=()=>{ ws.send(pkt(0x10,[...str('MQTT'),4,2,0,30,...str('pa'+rnd(12))])); };
      ws.onmessage=e=>this.feed(new Uint8Array(e.data));
      ws.onclose=ws.onerror=()=>{ if(this.ws!==ws)return; this.ws=null; const was=this.ok; this.ok=false; clearInterval(this.ping); if(was)this.bus.changed(); this.retry(); };
    }
    retry(){ if(this.dead)return; clearTimeout(this.rt); this.rt=setTimeout(()=>this.open(),3000); }
    feed(chunk){ const b=new Uint8Array(this.buf.length+chunk.length); b.set(this.buf); b.set(chunk,this.buf.length); this.buf=b;
      for(;;){ const B=this.buf; if(B.length<2)return; let i=1,m=1,len=0,d; do{ if(i>=B.length)return; d=B[i++]; len+=(d&127)*m; m*=128; }while(d&128);
        if(B.length<i+len)return; const body=B.slice(i,i+len), t=B[0]>>4, q=(B[0]>>1)&3; this.buf=B.slice(i+len);
        if(t===2){ this.ok=true; this.bus.topics.forEach(tp=>this.sub(tp)); clearInterval(this.ping); this.ping=setInterval(()=>this.raw(new Uint8Array([0xC0,0])),20000); this.bus.changed(); }
        else if(t===3){ const tl=(body[0]<<8)|body[1]; const topic=dec.decode(body.slice(2,2+tl)); const p=body.slice(2+tl+(q?2:0)); try{ this.bus.got(topic,JSON.parse(dec.decode(p))) }catch(x){} } } }
    raw(u){ try{ if(this.ws&&this.ws.readyState===1)this.ws.send(u) }catch(x){} }
    sub(topic){ this.raw(pkt(0x82,[0,1,...str(topic),0])); }
    pub(topic,obj){ if(this.ok)this.raw(pkt(0x30,[...str(topic),...enc.encode(JSON.stringify(obj))])); }
    close(){ this.dead=true; this.ok=false; clearTimeout(this.rt); clearInterval(this.ping); try{this.ws&&this.ws.close()}catch(x){} }
  }
  class Bus{
    constructor(onMsg,onChange){ this.onMsg=onMsg; this.onChange=onChange; this.topics=[]; this.seen=new Set(); this.q=[]; this.me=rnd(8); this.seq=0; this.bs=BROKERS.map(u=>new Broker(u,this)); }
    get n(){ return this.bs.filter(b=>b.ok).length }
    changed(){ this.onChange(this.n) }
    sub(t){ this.topics.push(t); this.bs.forEach(b=>b.ok&&b.sub(t)); }
    pub(t,o){ o.f=this.me; o.s=++this.seq; this.bs.forEach(b=>b.pub(t,o)); }
    got(topic,o){ const k=o.f+':'+o.s; if(this.seen.has(k))return; this.seen.add(k); this.q.push(k); if(this.q.length>500)this.seen.delete(this.q.shift()); this.onMsg(topic,o); }
    close(){ this.bs.forEach(b=>b.close()); }
  }

  // ---- conexión (relevo por MQTT + WebRTC directo cuando se puede)
  class Conn extends Em{
    constructor(peer,remote,cid,initiator){ super(); this.peer=peer; this.remote=remote; this.cid=cid; this.ini=initiator; this.open=false; this.direct=false; this.last=Date.now(); this.lastO=0;
      this.hb=setInterval(()=>{ if(!this.open)return; this._raw({k:'p'}); if(Date.now()-this.last>15000)this.close(true); },2500); }
    _relay(o){ o.cid=this.cid; this.peer.bus.pub(NS+this.remote,o); }
    _raw(o){ if(this.dc&&this.dc.readyState==='open'){ try{ this.dc.send(JSON.stringify(o)); return }catch(x){} } this._relay(o); }
    send(d){ if(!this.open)return; if(!(this.dc&&this.dc.readyState==='open')&&d&&d.t==='o'){ const now=Date.now(); if(now-this.lastO<45)return; this.lastO=now; } this._raw({k:'d',d}); }
    _in(o){ this.last=Date.now(); if(o.k==='d')this.emit('data',o.d); else if(o.k==='bye')this.close(true); else if(o.k==='sdp')this._sdp(o.sdp); }
    _setOpen(){ if(this.open)return; this.open=true; this.emit('open'); }
    // WebRTC: el tele ofrece, el celu contesta; sin "trickle" (SDP completo)
    async _gather(pc){ if(pc.iceGatheringState==='complete')return; await new Promise(r=>{ const t=setTimeout(r,2500); pc.addEventListener('icegatheringstatechange',()=>{ if(pc.iceGatheringState==='complete'){clearTimeout(t);r()} }); }); }
    _pc(){ if(typeof RTCPeerConnection==='undefined')return null; const pc=new RTCPeerConnection({iceServers:(this.peer.opts.config||{}).iceServers||[]}); this.pc=pc;
      pc.onconnectionstatechange=()=>{ if(['failed','closed'].includes(pc.connectionState)){ this.direct=false; this.dc=null; } }; return pc; }
    _useDc(dc){ this.dc=dc; dc.onopen=()=>{ this.direct=true; this.emit('mode','direct'); }; dc.onclose=()=>{ if(this.dc===dc){this.dc=null;this.direct=false;this.emit('mode','relay')} }; dc.onmessage=e=>{ try{ this._in(JSON.parse(e.data)) }catch(x){} }; }
    async _offer(){ try{ const pc=this._pc(); if(!pc)return; this._useDc(pc.createDataChannel('d')); await pc.setLocalDescription(await pc.createOffer()); await this._gather(pc); if(this.closed)return; this._relay({k:'sdp',sdp:{type:pc.localDescription.type,sdp:pc.localDescription.sdp}}); }catch(x){} }
    async _sdp(sdp){ try{ if(sdp.type==='offer'){ if(this.pc)try{this.pc.close()}catch(x){} const pc=this._pc(); if(!pc)return; pc.ondatachannel=e=>this._useDc(e.channel); await pc.setRemoteDescription(sdp); await pc.setLocalDescription(await pc.createAnswer()); await this._gather(pc); if(this.closed)return; this._relay({k:'sdp',sdp:{type:pc.localDescription.type,sdp:pc.localDescription.sdp}}); }
      else if(this.pc&&this.pc.signalingState==='have-local-offer') await this.pc.setRemoteDescription(sdp); }catch(x){} }
    close(remote){ if(this.closed)return; this.closed=true; clearInterval(this.hb); clearInterval(this.hello); if(!remote)try{this._relay({k:'bye'})}catch(x){} try{this.pc&&this.pc.close()}catch(x){} const was=this.open; this.open=false; delete this.peer.conns[this.cid]; if(was||remote)this.emit('close'); }
  }
  class Peer extends Em{
    constructor(id,opts){ super(); if(typeof id==='object'){opts=id;id=null} this.opts=opts||{}; this.id=id||'p'+rnd(10); this.conns={}; this.open=false; this.disconnected=false; this.destroyed=false;
      this.bus=new Bus((t,o)=>this._msg(o),n=>this._net(n)); this.bus.sub(NS+this.id);
      this.to=setTimeout(()=>{ if(!this.open&&!this.destroyed)this.emit('error',{type:'network'}); },12000); }
    _net(n){ if(this.destroyed)return; if(n>0){ const first=!this.open; this.open=true; this.disconnected=false; if(first){clearTimeout(this.to);this.emit('open',this.id)} }
      else if(this.open){ this.open=false; this.disconnected=true; this.emit('disconnected'); } }
    _msg(o){ if(this.destroyed||!o.cid)return; let c=this.conns[o.cid];
      if(o.k==='hello'){ if(!c){ c=new Conn(this,o.from,o.cid,false); this.conns[o.cid]=c; this.emit('connection',c); setTimeout(()=>{ c._setOpen(); c._offer(); },0); } c._relay({k:'welcome'}); return; }
      if(!c)return; if(o.k==='welcome'){ clearInterval(c.hello); c._setOpen(); return; } c._in(o); }
    connect(remote){ const c=new Conn(this,remote,rnd(10),true); this.conns[c.cid]=c; let n=0;
      const hi=()=>{ if(c.open||c.closed)return clearInterval(c.hello); if(++n>5){ clearInterval(c.hello); c.close(true); this.emit('error',{type:'peer-unavailable'}); return; } c._relay({k:'hello',from:this.id}); };
      setTimeout(hi,0); c.hello=setInterval(hi,2500); return c; }
    reconnect(){ /* los brokers se reconectan solos */ }
    destroy(){ if(this.destroyed)return; this.destroyed=true; Object.values(this.conns).forEach(c=>c.close()); this.bus.close(); this.open=false; }
  }
  const ALL=[]; addEventListener('pagehide',()=>ALL.forEach(p=>p.destroy()));
  window.LinkPeer=function(a,b){ const p=new Peer(a,b); ALL.push(p); return p; };
})();
