const $=id=>document.getElementById(id), history=[];
const log=m=>$('log').textContent+=m+'\n';
let plan='', manifest, cfg={};
const str=k=>({type:'object',properties:{[k]:{type:'string'}},required:[k]});
const actions={
 get_weather:{effect:'read',description:'16-day forecast for a city. Dates further out are unavailable.',parameters:str('city'),run:async({city})=>{
  const g=await getJSON('https://geocoding-api.open-meteo.com/v1/search?count=1&name='+encodeURIComponent(city));
  const p=g.results?.[0]; if(!p)return 'City not found';
  return {place:p.name,country:p.country,...(await getJSON(`https://api.open-meteo.com/v1/forecast?latitude=${p.latitude}&longitude=${p.longitude}&daily=temperature_2m_max,temperature_2m_min,precipitation_probability_max&forecast_days=16&timezone=auto`)).daily};}},
 get_plan:{effect:'read',description:'Read the itinerary on the page',parameters:{type:'object',properties:{}},run:()=>plan||'empty'},
 set_plan:{effect:'write',description:'Replace the itinerary on the page',parameters:str('text'),run:({text})=>{plan=$('plan').textContent=text;return 'saved';}}
};
async function getJSON(u,o){const r=await fetch(u,{signal:AbortSignal.timeout(20000),...o});if(!r.ok)throw Error(r.status+' from '+new URL(r.url).origin);return r.json();}
function consent(url,why){if(!confirm(`Contact ${new URL(url,location).origin}?\n${why}`))throw Error('Denied by user');log('Approved: '+url);}
async function load(url){
 const u=new URL(url,location), name=u.pathname.split('/').pop(), base=new URL('.',u), own=u.origin===location.origin;
 if(u.protocol!=='https:'&&!['localhost','127.0.0.1'].includes(u.hostname))throw Error('HTTPS required');
 const read=async x=>{const r=await fetch(x,{credentials:own?'same-origin':'omit',signal:AbortSignal.timeout(20000)});
  if(new URL(r.url).origin!==x.origin)consent(r.url,'The file was redirected here');if(!r.ok)throw Error('Cannot load '+x);return r.json();};
 const m=await read(new URL('agent-manifest.json',base)), e=m.networks?.find(n=>n.name===name);
 if(!e)throw Error('No network named '+name);
 const net=await read(new URL(e.hocon,base)), map=new Map();
 for(const a of net.tools||[]){if(!a.name||map.has(a.name)||!a.function?.description||!a.instructions)throw Error('Invalid or duplicate agent');map.set(a.name,a);}
 if(!map.has(e.front_man))throw Error('Invalid front agent');
 for(const a of map.values())for(const t of a.tools||[])
  if(typeof t==='string'?!(map.has(t)||/^https?:\/\//.test(t)):!t.url)throw Error('Bad tool reference in '+a.name);
 return {m,map,front:e.front_man,url:u.href,own};
}
function check(args,s){for(const k of s?.required||[])if(!(k in args))throw Error('Missing argument '+k);
 for(const[k,v]of Object.entries(args)){const t=s?.properties?.[k]?.type;if(t==='string'&&typeof v!=='string')throw Error(k+' must be text');}}
async function llm(messages,tools,signal,show){
 if(!cfg.key)throw Error('Add an API key in AI model settings.');
 const r=await fetch(cfg.base.replace(/\/$/,'')+'/chat/completions',{method:'POST',signal,headers:{Authorization:'Bearer '+cfg.key,'Content-Type':'application/json'},
  body:JSON.stringify({model:cfg.model,messages,stream:true,...(tools.length&&{tools})})});
 if(!r.ok)throw Error('Model request failed: '+r.status);
 const reader=r.body.pipeThrough(new TextDecoderStream()).getReader(), calls=[];let buf='',text='';
 for(;;){const{value,done}=await reader.read();if(done)break;const lines=(buf+=value).split('\n');buf=lines.pop();
  for(const l of lines){if(!l.startsWith('data:')||l.includes('[DONE]'))continue;const d=JSON.parse(l.slice(5)).choices?.[0]?.delta;if(!d)continue;
   if(d.content){text+=d.content;if(show)$('out').textContent=text;}
   for(const c of d.tool_calls||[]){const x=calls[c.index??0]??={id:'',type:'function',function:{name:'',arguments:''}};
    x.id||=c.id||'';x.function.name||=c.function?.name||'';x.function.arguments+=c.function?.arguments||'';}}}
 return {role:'assistant',content:text,...(calls.length&&{tool_calls:calls.filter(Boolean)})};
}
async function mcp(spec,signal){
 consent(spec.url,'Discover tools on this MCP service');let sid,n=0;
 const rpc=async(method,params,note)=>{const r=await fetch(spec.url,{method:'POST',signal,headers:{'Content-Type':'application/json',Accept:'application/json, text/event-stream',...(sid&&{'Mcp-Session-Id':sid})},
   body:JSON.stringify({jsonrpc:'2.0',method,params,...(!note&&{id:++n})})});
  sid||=r.headers.get('mcp-session-id');if(!r.ok)throw Error('MCP error '+r.status);if(note)return;
  const t=await r.text(), j=JSON.parse(t.startsWith('{')?t:t.split('\n').filter(l=>l.startsWith('data:')).pop().slice(5));
  if(j.error)throw Error(j.error.message);return j.result;};
 await rpc('initialize',{protocolVersion:'2025-06-18',capabilities:{},clientInfo:{name:'waypoint',version:'1'}});
 await rpc('notifications/initialized',{},true);
 const list=(await rpc('tools/list',{})).tools.filter(t=>!spec.tools||spec.tools.includes(t.name));
 return list.map(t=>({name:t.name,description:t.description,parameters:t.inputSchema,run:async a=>{consent(spec.url,`Call ${t.name} with ${JSON.stringify(a)}`);
  try{return await rpc('tools/call',{name:t.name,arguments:a});}catch(e){throw Error('Outcome unknown, not retried: '+e.message);}}}));
}
async function run(net,name,request,ctx,depth,top){
 if(depth>4||++ctx.calls>16)throw Error('Agent limit reached');
 const a=net.map.get(name), tools=new Map();
 const add=(n,description,parameters,fn)=>tools.set(n,{spec:{type:'function',function:{name:n,description,parameters}},fn});
 const addPeer=url=>add('peer_'+tools.size,'Ask partner agents at '+url,str('request'),async x=>{
  if(ctx.stack.includes(new URL(url).href))throw Error('Network cycle stopped');
  consent(url,'Send this request: '+x.request);const p=await load(url);ctx.stack.push(p.url);
  try{return await run(p,p.front,x.request,ctx,depth+1);}finally{ctx.stack.pop();}});
 for(const t of a.tools||[]){
  if(typeof t!=='string'){for(const m of await mcp(t,ctx.signal))add(m.name,m.description,m.parameters,m.run);}
  else if(net.map.has(t)){const f=net.map.get(t).function;add(t,f.description,f.parameters||str('request'),x=>run(net,t,x.request,ctx,depth+1));}
  else addPeer(t);}
 if(top){if(cfg.peer)addPeer(cfg.peer);
  for(const n of manifest.actions.agentTools){const s=actions[n];add('website_'+n,s.description,s.parameters,async x=>{
   if(s.effect!=='read'&&!confirm(`Allow ${n} on ${location.origin}?\n${JSON.stringify(x,null,1)}`))return 'User declined';return s.run(x);});}}
 const messages=[{role:'system',content:a.instructions+'\nToday is '+new Date().toDateString()},...(top?history.slice(-10):[]),{role:'user',content:request}];
 for(let i=0;i<8;i++){
  log('Agent: '+name+' via '+new URL(cfg.base).origin);
  const m=await llm(messages,[...tools.values()].map(t=>t.spec),ctx.signal,top);messages.push(m);
  if(!m.tool_calls)return m.content;
  for(const c of m.tool_calls){let out;
   try{const t=tools.get(c.function.name);if(!t)throw Error('Unknown tool');const x=JSON.parse(c.function.arguments||'{}');check(x,t.spec.function.parameters);
    log('Tool: '+c.function.name);out=await t.fn(x);}catch(e){out='Error: '+e.message;log(out);$('log').parentElement.open=true;}
   messages.push({role:'tool',tool_call_id:c.id,content:JSON.stringify(out)});}
 }
 throw Error('Step limit reached');
}
(async()=>{
 try{
  const local=new URL('trip_planner',location.href).href, net=await load(local);manifest=net.m;
  let saved={};try{saved=JSON.parse(localStorage.getItem('wp')||'{}');}catch{}
  cfg={base:manifest.llm_router.base_url,model:manifest.llm_router.model,...saved};
  for(const k of ['base','model','key','peer'])$(k).value=cfg[k]||'';
  $('save').onclick=()=>{for(const k of ['base','model','key','peer'])cfg[k]=$(k).value.trim();localStorage.setItem('wp',JSON.stringify(cfg));$('out').textContent='Settings saved.';};
  $('forget').onclick=()=>{localStorage.removeItem('wp');cfg.key=$('key').value='';$('out').textContent='Key deleted.';};
  $('go').onclick=async()=>{const q=$('q').value.trim();if(!q)return;$('go').disabled=true;$('out').textContent='Planning…';
   try{const ans=await run(net,net.front,q,{calls:0,stack:[net.url],signal:AbortSignal.timeout(180000)},0,true);
    $('out').textContent=ans;history.push({role:'user',content:q},{role:'assistant',content:ans});}
   catch(e){$('out').textContent=e.message;}$('go').disabled=false;};
 }catch(e){$('out').textContent='Could not start: '+e.message;}
})();
