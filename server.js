const http=require('http'),{Server}=require('socket.io');
const web=http.createServer((q,r)=>r.end('JustBall OK'));
const io=new Server(web,{cors:{origin:'*'},transports:['websocket'],perMessageDeflate:false,maxHttpBufferSize:64e3,pingInterval:5000,pingTimeout:8000});
const rooms=new Map();
io.on('connection',s=>{
 s.data.rtt=999;
 s.on('echo',(last,ack)=>{if(last>0)s.data.rtt=last;typeof ack==='function'&&ack()});
 s.on('host',(code,ack)=>{if(typeof ack!=='function')return;code=String(code).slice(0,8);if(rooms.has(code))return ack(false);rooms.set(code,{host:s,open:false,n:1});s.data.code=code;s.join(code);ack(true)});
 s.on('public',()=>{const r=rooms.get(s.data.code);if(r?.host===s)r.open=true});
 s.on('join',(code,ack)=>{if(typeof ack!=='function')return;const r=rooms.get(String(code));if(!r||r.n>=10)return ack(null);r.n++;s.data.code=String(code);s.join(s.data.code);r.host.emit('peer',s.id);ack(r.host.id)});
 // лучший матч: свободная открытая комната с самым быстрым хозяином
 s.on('quick',ack=>{if(typeof ack!=='function')return;const best=[...rooms].filter(([,r])=>r.open&&r.n<10).sort((a,b)=>a[1].host.data.rtt-b[1].host.data.rtt)[0];ack(best?best[0]:null)});
 s.on('m',(to,k,d,v)=>{const t=io.sockets.sockets.get(to);if(!t||!s.data.code||t.data.code!==s.data.code)return;(v?t.volatile:t).emit('m',s.id,k,d)});
 s.on('disconnect',()=>{const c=s.data.code,r=rooms.get(c);if(!r)return;if(r.host===s){rooms.delete(c);s.to(c).emit('gone',s.id)}else{r.n--;r.host.emit('gone',s.id)}});
});
web.listen(process.env.PORT||3000,'0.0.0.0');
