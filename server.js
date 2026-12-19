'use strict';
const http=require('node:http'),fs=require('node:fs'),path=require('node:path'),crypto=require('node:crypto');
const rooms=new Map(),alphabet='ABCDEFGHJKLMNPQRSTUVWXYZ23456789',token=()=>crypto.randomBytes(24).toString('hex');
function code(){let s;do{s=Array.from({length:6},()=>alphabet[crypto.randomInt(alphabet.length)]).join('')}while(rooms.has(s));return s}
function json(res,n,data){res.writeHead(n,{'Content-Type':'application/json','Cache-Control':'no-store'});res.end(JSON.stringify(data))}
function push(p,msg){if(p?.stream&&!p.stream.destroyed)p.stream.write('data: '+JSON.stringify(msg)+'\n\n')}
function roster(r){let present=r.peers.flatMap((p,i)=>p?.stream?[i]:[]);for(let p of r.peers)push(p,{type:'roster',present})}
function closeRoom(r){rooms.delete(r.code);for(let p of r.peers){push(p,{type:'closed'});p?.stream?.end()}}
function drop(r,p){if(p.slot===0||r.started){closeRoom(r);return}r.peers[p.slot]=null;p.stream?.end();roster(r)}
function auth(r,t){return r?.peers.find(p=>p&&p.token===t)}
function peer(slot){return {slot,role:slot?'guest':'host',token:token(),seen:Date.now(),stream:null}}
function info(r,p){return {code:r.code,kind:r.kind,players:r.players,mapType:r.mapType,slot:p.slot,role:p.role,token:p.token}}
async function body(req){let s='';for await(let c of req){s+=c;if(s.length>150000)throw Error('Too large')}return JSON.parse(s||'{}')}
const server=http.createServer(async(req,res)=>{let u=new URL(req.url,'http://localhost');try{
if(u.pathname==='/api/events'&&req.method==='GET'){let r=rooms.get(u.searchParams.get('code')),p=auth(r,u.searchParams.get('token'));if(!p)return json(res,403,{error:'Комната недоступна'});let previous=p.stream;p.stream=res;previous?.end();p.seen=Date.now();res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache, no-transform','Connection':'keep-alive','X-Accel-Buffering':'no'});res.write(': connected\n\n');roster(r);if(p.slot&&r.state)push(p,{type:'state',...r.state});res.on('close',()=>{if(p.stream===res){p.stream=null;p.seen=Date.now();if(rooms.has(r.code))roster(r)}});return}
if(u.pathname.startsWith('/api/')&&req.method==='POST'){let b=await body(req),a=u.pathname.slice(5);
if(a==='create'){if(rooms.size>=200)return json(res,503,{error:'Сервер занят'});if(!['campaign','ffa','team'].includes(b.kind)||![2,3,4].includes(b.players)||b.kind==='team'&&b.players!==4||!['random','custom'].includes(b.mapType))return json(res,400,{error:'Неверный режим'});let c=code(),p=peer(0),r={code:c,kind:b.kind,players:b.players,mapType:b.mapType,peers:Array(b.players).fill(null),state:null,started:false};r.peers[0]=p;rooms.set(c,r);return json(res,200,info(r,p))}
let r=rooms.get(b.code);if(!r)return json(res,404,{error:'Комната не найдена'});
if(a==='join'){let slot=r.peers.findIndex(p=>p===null);if(r.started||slot<0)return json(res,409,{error:'Комната заполнена или игра уже началась'});let p=peer(slot);r.peers[slot]=p;return json(res,200,info(r,p))}
let p=auth(r,b.token);if(!p)return json(res,403,{error:'Недействительный токен'});p.seen=Date.now();
if(a==='leave'){drop(r,p);return json(res,200,{ok:true})}
if(a==='begin'&&p.slot===0){if(r.started||!r.peers.every(p=>p?.stream))return json(res,409,{error:'Не все игроки подключены'});r.started=true;return json(res,200,{ok:true})}
if(a==='input'&&p.slot>0&&r.started){let d=b.input?.d;push(r.peers[0],{type:'input',slot:p.slot,input:{d:Number.isInteger(d)&&d>=-1&&d<=3?d:-1,f:!!b.input?.f}});return json(res,200,{ok:true})}
if(a==='state'&&p.slot===0&&r.started){if(!b.state||!Array.isArray(b.state.map)||b.state.map.length!==676||b.state.players!==r.players||b.state.kind!==r.kind)return json(res,400,{error:'Некорректное состояние'});r.state={state:b.state,paused:!!b.paused};for(let q of r.peers.slice(1))push(q,{type:'state',...r.state});return json(res,200,{ok:true})}
return json(res,404,{error:'Неизвестный метод'})}
const file={'/':'index.html','/index.html':'index.html','/style.css':'style.css','/game.js':'game.js','/config.js':'config.js'}[u.pathname];if(!file)return json(res,404,{error:'Not found'});const types={'.html':'text/html; charset=utf-8','.css':'text/css; charset=utf-8','.js':'application/javascript; charset=utf-8'};res.writeHead(200,{'Content-Type':types[path.extname(file)],'Cache-Control':'no-cache','X-Content-Type-Options':'nosniff'});fs.createReadStream(path.join(__dirname,file)).pipe(res)}catch(e){if(!res.headersSent)json(res,400,{error:'Некорректный запрос'});else res.end()}});
setInterval(()=>{let now=Date.now();for(let r of rooms.values()){for(let p of r.peers){if(!p||!rooms.has(r.code))continue;if(p.stream){p.stream.write(': heartbeat\n\n');p.seen=now}else if(now-p.seen>45000)drop(r,p)}}},15000).unref();server.listen(Number(process.env.PORT)||8080,'0.0.0.0',()=>console.log('Tank City: http://localhost:'+(process.env.PORT||8080)));
