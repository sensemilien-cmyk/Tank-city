'use strict';
const http=require('node:http'),fs=require('node:fs'),path=require('node:path'),crypto=require('node:crypto');
const {performance}=require('node:perf_hooks'),{createEngine}=require('./engine');
const rooms=new Map(),alphabet='ABCDEFGHJKLMNPQRSTUVWXYZ23456789',token=()=>crypto.randomBytes(24).toString('hex');
const idle=()=>({d:-1,f:false});
function code(){let s;do{s=Array.from({length:6},()=>alphabet[crypto.randomInt(alphabet.length)]).join('')}while(rooms.has(s));return s}
function json(res,n,data){res.writeHead(n,{'Content-Type':'application/json','Cache-Control':'no-store'});res.end(JSON.stringify(data))}
function push(p,msg){if(p?.stream&&!p.stream.destroyed)p.stream.write('data: '+JSON.stringify(msg)+'\n\n')}
function roster(r){let present=r.peers.flatMap((p,i)=>p?.stream?[i]:[]);for(let p of r.peers)push(p,{type:'roster',present})}
function closeRoom(r){rooms.delete(r.code);for(let p of r.peers){push(p,{type:'closed'});p?.stream?.end()}}
function drop(r,p){if(p.slot===0||r.started){closeRoom(r);return}r.peers[p.slot]=null;p.stream?.end();roster(r)}
function auth(r,t){return r?.peers.find(p=>p&&p.token===t)}
function peer(slot){return {slot,role:slot?'guest':'host',token:token(),seen:Date.now(),stream:null,seq:-1,lastInput:0,firePulse:false,dirPulse:-1,fireCounter:0,dirCounter:0,appliedSeq:-1,appliedInput:idle(),mapRev:-1}}
function info(r,p){return {code:r.code,kind:r.kind,players:r.players,mapType:r.mapType,slot:p.slot,role:p.role,token:p.token,protocol:5}}
function connected(r){return r.peers.every(p=>p?.stream&&!p.stream.destroyed)}
function paused(r){return r.manualPause||!connected(r)}
function clear(r){r.engine?.clearInputs();for(let p of r.peers)if(p){p.firePulse=false;p.dirPulse=-1;p.appliedSeq=p.seq;p.appliedInput=idle()}}
// Ordered SSE: send the static map only on change or a new stream. A full map
// is included on every reconnect; a slow client is disconnected rather than queued.
function publish(r,only=null){
 if(!r.engine?.state)return;
 const state=r.engine.state;
 if(!r.sentMap||state.map.some((v,i)=>v!==r.sentMap[i])){r.sentMap=state.map.slice();r.mapRevision=(r.mapRevision||0)+1}
 const {initialMap,map,spawn,wall,nextid,delay,bonusAt,...snapshot}=state;
 const msg={type:'state',state:snapshot,paused:paused(r),epoch:r.epoch,seq:++r.snapshotSeq,mapRev:r.mapRevision,ack:r.peers.map(p=>p?.appliedSeq??-1),held:r.peers.map(p=>p?.appliedInput||idle()),notice:r.engine.notice,sounds:only?[]:r.engine.drainSounds()};
 const encode=m=>'data: '+JSON.stringify(m,(_,v)=>typeof v==='number'&&!Number.isInteger(v)?Math.round(v*1000)/1000:v)+'\n\n';
 let delta,full;
 for(let p of only?[only]:r.peers){if(!p?.stream||p.stream.destroyed)continue;
  if(p.stream.writableLength>32768){p.stream.destroy();continue}
  const needsMap=p.mapRev!==r.mapRevision;
  if(needsMap){full??=encode({...msg,map:r.sentMap});p.stream.write(full);p.mapRev=r.mapRevision}else{delta??=encode(msg);p.stream.write(delta)}
 }
}
function start(r,stage=1,carry=null,map=null){r.engine.start(stage,r.players,carry,map,r.kind,r.mapType);r.epoch++;r.sentMap=null;r.manualPause=false;clear(r);r.acc=0;r.last=performance.now();publish(r)}
function validMap(m){return Array.isArray(m)&&m.length===676&&m.every(x=>Number.isInteger(x)&&x>=0&&x<=5)}
async function body(req){let s='';for await(let c of req){s+=c;if(s.length>150000)throw Error('Too large')}return JSON.parse(s||'{}')}
const server=http.createServer(async(req,res)=>{let u=new URL(req.url,'http://localhost');req.socket.setNoDelay(true);try{
if(u.pathname==='/api/events'&&req.method==='GET'){let r=rooms.get(u.searchParams.get('code')),p=auth(r,u.searchParams.get('token'));if(!p)return json(res,403,{error:'Комната недоступна'});let previous=p.stream;p.stream=res;p.mapRev=-1;previous?.end();p.seen=Date.now();req.socket.setNoDelay(true);res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache, no-transform','Connection':'keep-alive','X-Accel-Buffering':'no'});res.flushHeaders();res.write(': connected\n\n');roster(r);if(r.started)publish(r,p);res.on('close',()=>{if(p.stream===res){p.stream=null;p.seen=Date.now();if(rooms.has(r.code)){clear(r);roster(r);publish(r)}}});return}
if(u.pathname.startsWith('/api/')&&req.method==='POST'){let b=await body(req),a=u.pathname.slice(5);
if(a==='create'){if(rooms.size>=200)return json(res,503,{error:'Сервер занят'});if(!['campaign','ffa','team'].includes(b.kind)||![2,3,4].includes(b.players)||b.kind==='team'&&b.players!==4||!['random','custom'].includes(b.mapType)||b.mapType==='custom'&&!validMap(b.map))return json(res,400,{error:'Неверный режим или карта'});let c=code(),p=peer(0),r={code:c,kind:b.kind,players:b.players,mapType:b.mapType,customMap:b.mapType==='custom'?b.map.slice():null,peers:Array(b.players).fill(null),started:false,epoch:0,snapshotSeq:0};r.peers[0]=p;rooms.set(c,r);return json(res,200,info(r,p))}
let r=rooms.get(b.code);if(!r)return json(res,404,{error:'Комната не найдена'});
if(a==='join'){let slot=r.peers.findIndex(p=>p===null);if(r.started||slot<0)return json(res,409,{error:'Комната заполнена или игра уже началась'});let p=peer(slot);r.peers[slot]=p;return json(res,200,info(r,p))}
let p=auth(r,b.token);if(!p)return json(res,403,{error:'Недействительный токен'});p.seen=Date.now();
if(a==='leave'){drop(r,p);return json(res,200,{ok:true})}
if(a==='begin'&&p.slot===0){if(r.started||!connected(r))return json(res,409,{error:'Не все игроки подключены'});r.started=true;r.engine=createEngine();start(r,1,null,r.customMap);return json(res,200,{ok:true})}
if(a==='input'&&r.started){let d=b.input?.d;if(!Number.isSafeInteger(b.seq)||b.seq<0)return json(res,400,{error:'Неверная команда'});
 if(b.epoch===r.epoch&&b.seq>p.seq){p.seq=b.seq;p.lastInput=performance.now();let input=r.engine.inputs[p.slot];
  let newFire=Number.isSafeInteger(b.fireCounter)&&b.fireCounter>p.fireCounter,newDir=Number.isSafeInteger(b.dirCounter)&&b.dirCounter>p.dirCounter;
  if(newFire)p.fireCounter=b.fireCounter;if(newDir)p.dirCounter=b.dirCounter;
  if(!paused(r)&&r.engine.running){if(newFire||b.input?.f&&!input.f)p.firePulse=true;
   if(newDir&&Number.isInteger(b.tapDir)&&b.tapDir>=0&&b.tapDir<=3)p.dirPulse=b.tapDir;
   r.engine.inputs[p.slot]={d:Number.isInteger(d)&&d>=-1&&d<=3?d:-1,f:!!b.input?.f};
  }
 }return json(res,200,{ok:true,seq:p.seq})}
if(a==='pause'&&r.started&&p.slot===0){r.manualPause=!!b.paused;clear(r);publish(r);return json(res,200,{ok:true})}
if(a==='advance'&&r.started&&p.slot===0){let s=r.engine.state;if(s.state==='play')return json(res,409,{error:'Бой ещё не завершён'});if(r.kind==='campaign'){let win=s.state==='win',carry=win&&s.stage<35?{...s,pstats:s.pstats.map(p=>({...p,lives:Math.max(1,p.lives)}))}:null;start(r,win?s.stage%35+1:s.stage,carry,r.customMap)}else start(r,1,null,b.newMap&&r.mapType==='random'?null:s.initialMap);return json(res,200,{ok:true})}
return json(res,404,{error:'Неизвестный метод'})}
const file={'/':'index.html','/index.html':'index.html','/style.css':'style.css','/game.js':'game.js','/config.js':'config.js'}[u.pathname];if(!file)return json(res,404,{error:'Not found'});const types={'.html':'text/html; charset=utf-8','.css':'text/css; charset=utf-8','.js':'application/javascript; charset=utf-8'};res.writeHead(200,{'Content-Type':types[path.extname(file)],'Cache-Control':'no-cache','X-Content-Type-Options':'nosniff'});fs.createReadStream(path.join(__dirname,file)).pipe(res)}catch(e){if(!res.headersSent)json(res,400,{error:'Некорректный запрос'});else res.end()}});
// 60 Hz fixed simulation, 30 Hz snapshots. No host-device round trip.
setInterval(()=>{let now=performance.now();for(let r of rooms.values()){if(!r.started)continue;let dt=Math.min(.1,(now-r.last)/1000);r.last=now;if(paused(r)||!r.engine.running){r.acc=0;continue}r.acc+=dt;
 while(r.acc>=1/60&&r.engine.running){
  for(let p of r.peers){if(now-p.lastInput>650){r.engine.inputs[p.slot]=idle();p.firePulse=false;p.dirPulse=-1}
   let input=r.engine.inputs[p.slot];p.appliedInput.d=input.d;p.appliedInput.f=input.f;
   if(p.firePulse)input.f=true;if(input.d<0&&p.dirPulse>=0)input.d=p.dirPulse;
   p.firePulse=false;p.dirPulse=-1;
  }
  r.engine.tick(1/60);
  for(let p of r.peers){r.engine.inputs[p.slot].d=p.appliedInput.d;r.engine.inputs[p.slot].f=p.appliedInput.f;p.appliedSeq=p.seq}
  r.acc-=1/60;
 }
 if(!r.engine.running||now-(r.lastPublish||0)>=30){r.lastPublish=now;publish(r)}
}},8).unref();
setInterval(()=>{let now=Date.now();for(let r of rooms.values()){for(let p of r.peers){if(!p||!rooms.has(r.code))continue;if(p.stream){p.stream.write(': heartbeat\n\n');p.seen=now}else if(now-p.seen>45000)drop(r,p)}}},10000).unref();
server.listen(Number(process.env.PORT)||8080,'0.0.0.0',()=>console.log('Tank City v0.5: http://localhost:'+(process.env.PORT||8080)));
