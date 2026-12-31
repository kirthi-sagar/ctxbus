'use strict';
const $=q=>document.querySelector(q);
const pages=['Overview','Assistants','Conversations','Work','Knowledge','Reviews','Operations'];
const main=$('main'), dialog=$('dialog');

let token=location.hash.slice(1)||sessionStorage.getItem('session');
history.replaceState(null,'',location.pathname);
window.addEventListener('hashchange',()=>{if(location.hash)location.reload()});
$('.skip').onclick=e=>{e.preventDefault();main.focus()};
const session=new AbortController();
let csrf, state, cursor='', offline=true, view='Overview', selected='', filters={}, revision=0;
document.documentElement.dataset.theme=sessionStorage.getItem('theme')==='dark'?'dark':'light';
const paths={
 overview:'M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z',
 assistants:'M15 20v-1a5 5 0 0 0-5-5H7a5 5 0 0 0-5 5v1 M12 7a3.5 3.5 0 1 1-7 0 3.5 3.5 0 1 1 7 0 M16 4a3.5 3.5 0 0 1 0 7 M17 14a5 5 0 0 1 5 5v1',
 conversations:'M21 11a9 8 0 0 1-13 7L3 20l1-5a9 8 0 1 1 17-4z M8 11h.2m3.7 0h.2m3.7 0h.2',
 work:'M5 5h14q2 0 2 2v12q0 2-2 2H5q-2 0-2-2V7q0-2 2-2z M8 3v4m8-4v4M7 13l3 3 6-6',
 knowledge:'M12 6Q8 3 2 5v14q6-2 10 1 4-3 10-1V5q-6-2-10 1v14',
 reviews:'M13 2H5v20h14V8h-6V2l6 6M8 14l3 3 5-5',
 operations:'M2 12h5l3-9 4 18 3-9h5',
 cube:'M12 2l9 5v10l-9 5-9-5V7z M3 7l9 5 9-5M12 12v10',
 pause:'M8 5v14M16 5v14',play:'M6 4l13 8-13 8z',moon:'M21 13A9 9 0 0 1 11 3a9 9 0 1 0 10 10z',
 sun:'M17 12a5 5 0 1 1-10 0 5 5 0 1 1 10 0M12 2v2m0 16v2M5 5l1 1m12 12 1 1M5 19l1-1M18 6l1-1',
 arrow:'M4 12h16m-6-6 6 6-6 6',right:'M9 5l7 7-7 7',close:'M5 5l14 14M19 5 5 19',
 alert:'M10.3 4a2 2 0 0 1 3.4 0l8 14a2 2 0 0 1-1.7 3H4a2 2 0 0 1-1.7-3z M12 9v5m0 3h.01',
 check:'M5 12l5 5L20 6',shield:'M12 2Q7 5 4 5v6q0 7 8 11 8-4 8-11V5Q17 5 12 2zM9 12l2 2 4-4',
 hash:'M10 3 6 21M18 3l-4 18M4 9h17M3 15h17',
 sliders:'M3 7h3m6 0h9M3 17h10m6 0h2 M12 7a3 3 0 1 1-6 0 3 3 0 1 1 6 0 M19 17a3 3 0 1 1-6 0 3 3 0 1 1 6 0',
 pin:'M9 3h11l-2 2v6l3 3H7l3-3V5zM14 14v8',
 inbox:'M3 13l3-9h12l3 9v7H3zM3 13h5l2 3h4l2-3h5',
 intent:'M13 2 4 14h7l-1 8h1l9-12h-8z',clock:'M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0 M12 7v5l3 2',
 patch:'M6 8a2.5 2.5 0 1 0 0-5 2.5 2.5 0 1 0 0 5 M6 16a2.5 2.5 0 1 0 0 5 2.5 2.5 0 1 0 0-5 M18 8a2.5 2.5 0 1 0 0-5 2.5 2.5 0 1 0 0 5 M6 8v8m12-8q0 5-6 5t-6 3',
 server:'M3 3h18v7H3zM3 14h18v7H3zM6 6.5h1M6 17.5h1',
 head:'M2 12h6m8 0h6M8 12a4 4 0 1 0 8 0 4 4 0 1 0-8 0',
 menu:'M3 6h18M3 12h18M3 18h18',lock:'M5 10h14v11H5z M8 10V7a4 4 0 1 1 8 0v3M12 14v3'
};
function svgNode(tag,attrs){
 const e=document.createElementNS('http://www.w3.org/2000/svg',tag);
 for(const [k,v] of Object.entries(attrs))e.setAttribute(k,v);
 return e;
}
function icon(name){
 const svg=svgNode('svg',{viewBox:'0 0 24 24',class:'icon','aria-hidden':true});
 svg.append(svgNode('path',{d:paths[name]}));return svg;
}
function art(type){
 const svg=svgNode('svg',{viewBox:'0 0 100 100',class:'art '+type,'aria-hidden':true});
 const shape=(d,fill,y=0)=>svg.append(svgNode('path',{d,fill,transform:'translate(0 '+y+')'}));
 if(type==='flower'){
   for(let i=0;i<8;i++)svg.append(svgNode('ellipse',{cx:50,cy:27,rx:11,ry:22,transform:'rotate('+i*45+' 50 50)',fill:i%2?'#9474ff':'#7144e8'}));
   svg.append(svgNode('circle',{cx:50,cy:50,r:10,fill:'#fff'}));
 }else if(type==='crystal'){
   shape('M50 4 96 30 50 56 4 30Z','#17b49e');
   shape('M4 30 50 56 50 97 4 70Z','#08887c');
   shape('M50 56 96 30 96 70 50 97Z','#36c6b0');
   shape('M4 70 50 45 96 70 50 97Z','#096c6b');
   shape('M4 30 50 56 50 97Z','#27ad9b');
   shape('M96 30 50 56 50 97Z','#58d6bb');
 }else{
   for(const [y,color,side] of [[43,'#6743dd','#4726bc'],[26,'#8967f8','#5f3cd3'],[9,'#ab94ff','#805bec']]){
     const d='M45 0q5-3 10 0l38 19q7 4 0 8L55 46q-5 3-10 0L7 27q-7-4 0-8Z';
     shape(d,side,y+6);shape(d,color,y);
   }
   shape('M27 32 50 20 73 32 50 44Z','#fff');
 }
 return svg;
}
const issues={
 room_held:['Hold in effect','Inspect the room and global HOLD settings before retrying.','red'],
 conflict_changed:['Conflict changed','Refresh the siblings and choose again.','amber'],
 flow_denied:['Information flow restricted','Keep this content in its source room. Request operator approval for a specific outcome.','purple']
};
const metrics=[
 ['Inbox messages','inbox','blue'],['Work items','work','purple'],['Execution intents','intent','teal'],
 ['Pending approvals','clock','amber'],['Staged patches','patch','blue'],['Uncertain effects','alert','red']
];
function el(tag,cls,...parts){
 const e=document.createElement(tag);e.className=cls;
 for(const p of parts)if(p!=null&&p!==false)e.append(p);
 return e;
}
const div=(cls,...parts)=>el('div',cls,...parts);
const txt=(label,cls='')=>el('span',cls,label);
const code=value=>el('code','',value);
const title=label=>el('h2','',label);
const line=(...parts)=>div('line',...parts);
const muted=text=>txt(text,'muted');
const band=(...parts)=>div('band',...parts);
const card=(...parts)=>el('section','card',...parts);
function button(label,fn,cls='',glyph){
 const b=el('button',cls,glyph&&icon(glyph),label);
 b.type='button'; b.onclick=fn; return b;
}
function tool(label,glyph,fn,cls=''){
 const b=button('',fn,'tool '+cls,glyph);b.title=label;b.setAttribute('aria-label',label);return b;
}
function link(label,fn){
 const b=button(label,fn,'link');b.append(icon('arrow'));return b;
}
function badge(text,color='neutral',dot=false){
 return el('span','badge '+color,dot&&el('i','dot'),text);
}
function modal(label,...parts){
 if(dialog.open)dialog.close();
 dialog.classList.toggle('drawer',label==='Workspace');
 dialog.replaceChildren(band(el('h2','',label),tool('Close','close',()=>dialog.close())),...parts);
 dialog.querySelector('h2').id='dialogTitle';dialog.showModal();
}
function navigation(){
 return pages.map((p,i)=>{
  const b=button(p,()=>go(p),'navItem',p.toLowerCase());
  if(p===view)b.setAttribute('aria-current','page');
  b.setAttribute('aria-keyshortcuts','Alt+'+(i+1));
  if(p==='Knowledge'&&state.conflicts)b.append(txt(state.conflicts,'counter'));
  return b;
 });
}

function menu(){modal('Workspace',div('menu',...navigation()))}
function theme(){
 const html=document.documentElement;
 html.dataset.theme=html.dataset.theme==='dark'?'light':'dark';
 sessionStorage.setItem('theme',html.dataset.theme);
 topbar();$('#theme').focus();
}
function hold(target){
 const global=!target, on=global?state.global_hold:target.room_hold;
 const scope=global?'all rooms':roomName(target);
 const action=on?'Release hold':'Hold';
 modal(action+(on?' for ':' ')+scope+'?',
  el('p','',on?'This clears only the selected hold. Other holds remain in effect.':'Pause new work in '+scope+'. Running work may continue until a safe checkpoint.'),
 div('actions',button('Cancel',()=>dialog.close()),button(on?action:global?'Hold all':'Hold room',()=>{
   mutate({action:'hold',room:target?.id??null,on:!on});
 },on?'primary':'danger')));
}
function holdRoom(r){
 const b=button(r.room_hold?'Release room':'Hold room',()=>hold(r),r.room_hold?'outline red':'outline',r.room_hold?'play':'pause');
 b.setAttribute('aria-label',b.textContent+' · '+roomName(r));return b;
}
function topbar(){
 const prior=$('header').contains(document.activeElement)?document.activeElement.className:null;
 const m=tool('Open navigation','menu',menu,'mobile');
 const t=tool('Switch to '+(document.documentElement.dataset.theme==='dark'?'light':'dark')+' theme',document.documentElement.dataset.theme==='dark'?'sun':'moon',theme);
 t.id='theme';
 const holdButton=button(state.global_hold?'RELEASE ALL':'HOLD ALL',()=>hold(null),state.global_hold?'danger':'hold',state.global_hold?'play':'pause');
 holdButton.setAttribute('aria-pressed',String(state.global_hold));
 const live=badge(offline?'Reconnecting':'Live',offline?'amber':'green',true);
 $('header').replaceChildren(m,line(icon('cube'),el('strong','workspace',state.workspace_id)),live,
 div('incarnation',icon('patch'),code(state.recovery_incarnation)),
 div('head',icon('head'),'Head ',code(state.head_seq)),div('space'),holdButton,t);
 if(prior) [m,holdButton,t].find(b=>b.className===prior)?.focus({preventScroll:true});
}
function assistant(p){
 const status=state.global_hold?'held':p.state;
 return div('peer',div('avatar '+(p.id==='T0'?'purple':'teal'),art(p.id==='T0'?'flower':'crystal')),
 div('peerInfo',line(el('strong','',p.label||p.cli_name||p.id),(p.label||p.cli_name)&&code(p.id)),
 line(txt(status,'state '+status),txt('Seq '+p.seq,'seq'))));
}
function network(){
 const [a,b]=state.peers;
 const port=side=>div('port '+side,el('i','packet'));
 return el('section','card network',

 band(line(title('Assistant network'),badge(state.peer_summary.healthy+'/'+state.peer_summary.active+' healthy',state.peer_summary.healthy===state.peer_summary.active?'green':'amber',true)),link('View assistants',()=>go('Assistants'))),
 div('map',a?assistant(a):div(''),port('left'),div('hub',art('stack'),txt(state.workspace_id)),b?port('right'):div(''),b?assistant(b):div('')));
}
function counts(summary=state.execution_counts){
 return div('metrics',...metrics.map(([label,glyph,color])=>{
   const n=summary[label.toLowerCase().replaceAll(' ','_')];
   return div('metric '+(color==='red'?'uncertain':''),line(div('tile '+color,icon(glyph)),el('strong','number',String(n))),txt(label));
 }));
}
function roomIcon(r){return div('tile '+(r===state.rooms[0]?'purple':'blue'),icon('hash'))}
function roomList(){
 const panel=el('section','card rooms',band(line(title('Rooms'),txt(state.rooms.length,'counter')),link('Conversations',()=>go('Conversations'))));
 panel.append(div('roomRow labels',...['Room','Members','Sequence','Status',''].map(x=>txt(x))));
 for(const r of state.rooms){
   panel.append(div('roomRow',
    line(roomIcon(r),div('roomInfo',el('strong','',r.room_label||r.channel_kind),code(r.id))),
    line(icon('assistants'),String(r.member_count)),code(r.seq),
    line(r.held?badge('Held','red',true):r.conflicts?badge(r.conflicts+' conflict(s)','amber',true):badge('Active','green',true)),
    holdRoom(r)));
 }
 return panel;
}
function overview(){
 main.append(alerts(),network(),div('section',band(title('Execution'),link('View work',()=>go('Work'))),counts()),roomList());
 if(state.changelog.length)main.append(card(title('Workspace changelog'),...state.changelog.map(c=>kv(c.room,c.pending+' pending'))));
}
function kv(k,v){return div('kv',muted(k),code(v))}
function empty(label,body,glyph){return div('empty',div('tile purple',icon(glyph)),el('strong','',label),muted(body))}
async function* frames(body,heartbeat){
 let buffer="", data=[], type="", id=cursor;
 for await(const text of body.pipeThrough(new TextDecoderStream())){
   heartbeat();
   buffer+=text;
   let end;
   while((end=buffer.search(/[\r\n]/))>=0){
     if(buffer[end]==="\r"&&end===buffer.length-1)break;
     const line=buffer.slice(0,end);
     buffer=buffer.slice(end+(buffer.startsWith("\r\n",end)?2:1));
     if(!line){
       if(data.length)yield {type:type||"message",id,data:data.join("\n")};
       data=[];type="";
       continue;
     }
     if(line.startsWith(":"))continue;
     const colon=line.indexOf(":");
     const name=colon<0?line:line.slice(0,colon);
     const value=colon<0?"":line.slice(colon+1).replace(/^ /,"");
     if(name==="data")data.push(value);
     if(name==="event")type=value;
     if(name==="id"&&!value.includes("\0"))id=value;
   }
 }
}

// A revision owns one view, including its continuation buttons and pending reads.
const base='/api/v1/';
let generation=0, refreshId=0, workWindow=null;
function dismiss(){
 dialog.close();
 dialog.replaceChildren();
}
function reset(){
 generation++;revision++;
 workWindow=null;state=null;cursor='';selected='';filters={};view='Overview';
 dismiss();
 for(const selector of ['header','nav','#tools','#announce','main'])$(selector).replaceChildren();
}
let connection=new AbortController(), lastSynced='never';
function disconnect(owner){
 if(owner!==connection||owner.signal.aborted||session.signal.aborted)return;
 owner.abort();
 offline=true;
 const resume=cursor;
 reset();
 cursor=resume;
 document.title='ctxbus · Disconnected';
 $('header').append(badge('Disconnected','red',true));
 main.append(div('notice amber','Last synced: '+lastSynced+'. Reconnecting… Inspect any pending action before retrying.'));
}
window.addEventListener('offline',()=>disconnect(connection));
function expire(){
 if(session.signal.aborted)return;
 session.abort();
 connection.abort();
 token=csrf=null;
 sessionStorage.removeItem('session');
 reset();
 document.title='ctxbus';
 document.body.replaceChildren(card(title('Access denied or session expired'),
  el('p','','Run ctxbus --operator console rotate on the hub and open the new private link.')));
}
async function request(path,payload){
 const owner=connection;
 const headers={Authorization:'Bearer '+token};
 const init={headers,signal:owner.signal,cache:'no-store',redirect:'error'};
 if(payload!==undefined)init.method='POST';
 if(payload){
  headers['Content-Type']='application/json';
  headers['X-Ctxbus-CSRF']=csrf;
  init.body=JSON.stringify(payload);
 }
 if(path===base+'stream'&&cursor)headers['Last-Event-ID']=cursor;
 // Keep the stream on the connection signal. Detach only a denied response
 // so its structured reason survives the immediate abort of all other reads.
 const stream=path===base+'stream';
 const controller=new AbortController();
 const cancel=()=>controller.abort();
 owner.signal.throwIfAborted();
 if(!stream){
  init.signal=controller.signal;
  owner.signal.addEventListener('abort',cancel,{once:true});
 }
 const deadline=setTimeout(()=>disconnect(owner),15000);
 try{
  const response=await fetch(path,init);
  if([401,403,410].includes(response.status)){
   owner.signal.removeEventListener('abort',cancel);
   expire();
   if(response.status===403&&!stream){
    const timeout=setTimeout(cancel,2000);
    const reason=await response.json().catch(()=>null);
    clearTimeout(timeout);
    if(reason?.code==='flow_denied')document.body.prepend(div('notice purple',issues.flow_denied[1]));
   }
   throw Error('access_denied');
  }
  if(!response.ok){
   if(response.status>=500||response.status===429)disconnect(owner);
   const failure=await response.json().catch(()=>({}));
   throw Object.assign(Error(failure.message||'Hub unavailable'),{code:failure.code});
  }
  if(stream)return response.body;
  const result=await response.json();
  owner.signal.throwIfAborted();
  return result;
 }catch(e){
  if(e.code==null)disconnect(owner);
  throw e;
 }finally{
  clearTimeout(deadline);
  owner.signal.removeEventListener('abort',cancel);
 }
}
function problem(e){
 if(!state)return;
 const [name,message,color]=Object.hasOwn(issues,e.code)?issues[e.code]:['Request failed',e.message,'red'];
 modal(name,div('notice '+color,message),button(e.code==='room_held'?'Inspect holds':'Refresh',()=>{
  dismiss();
  if(e.code==='room_held')go('Overview');else refresh().catch(problem);
 }));
}
async function mutate(payload){
 dismiss();
 const owner=generation;
 try{
  await request('/action',payload);
  if(owner===generation)await refresh();
 }catch(e){
  if(owner===generation)problem(e.code?e:Error('Outcome uncertain. Refresh and inspect state before retrying.'));
 }
}
async function page(path,params,ticket,show){
 try{
  const result=await request(base+path+'?'+new URLSearchParams(params));
  if(ticket!==revision)return;
  if(result.recovery_incarnation!==state.recovery_incarnation){
   reset();await refresh();return;
  }
  show(result);
 }catch(e){if(ticket===revision)problem(e)}
}
function go(name,id=''){
 dismiss();view=name;selected=id;filters={};
 render();main.focus();window.scrollTo(0,0);
}
function chrome(){
 const prior=[...$('nav').querySelectorAll('button')].indexOf(document.activeElement);
 $('nav').replaceChildren(txt('Workspace','eyebrow'),...navigation());
 if(prior>=0)$('nav').querySelectorAll('button')[prior].focus({preventScroll:true});
 $('#tools').replaceChildren(div('local',icon('server'),div('roomInfo',el('strong','','Operator console'),muted(state.mode))));
 topbar();
}
function recoveryBanner(v){
 if(!v.recovery_interlock)return null;
 const banner=div('notice red',icon('alert'),'Recovery interlock active through sequence '+v.recovery_cutoff_seq+'. Inspect restored work before release. ',code('ctxbus --operator recovery list'));
 banner.setAttribute('role','alert');
 return banner;
}
function render(){
 workWindow=null;
 const ticket=++revision;
 document.title='ctxbus · '+view;
 chrome();
 main.replaceChildren(band(el('h1','',view),view==='Overview'?div('privacy',icon('shield'),'Metadata only'):button('Refresh',()=>refresh().catch(problem),'outline')));
 const banner=recoveryBanner(state);
 if(banner)main.append(banner);
 if(state.global_hold&&view!=='Overview')main.append(div('notice red',icon('pause'),'Global HOLD active'));
 ({Overview:overview,Assistants:directory,Conversations:readView,Knowledge:readView,Work:work,Reviews:reviews,Operations:operations})[view](ticket);
}
async function refresh(change){
 const owner=generation;
 const id=++refreshId;
 const next=await request(base+'overview');
 if(owner!==generation||id!==refreshId)return;
 const old=state;
 if(old&&old.recovery_incarnation!==next.recovery_incarnation)reset();
 state=next;
 lastSynced=new Date().toLocaleString();
 if(selected&&dialog.open&&old?.policy_revision!==state.policy_revision)dismiss();
 if(selected&&!state.rooms.some(r=>r.id===selected)){go(view);return}
 // Keep an expanded keyset window intact on renewals. Security and recovery
 // changes still discard the window, and hazards always reflect live metadata.
 if(view==='Work'&&workWindow?.expanded&&change&&old&&
    old.recovery_incarnation===next.recovery_incarnation&&old.policy_revision===next.policy_revision&&
    old.recovery_interlock===next.recovery_interlock&&old.global_hold===next.global_hold){
  chrome();
  if(change.domains.includes('work')){
   workWindow.summary.replaceChildren(div('notice amber','Work changed. Refresh to reload from the newest page.'),counts(next.execution_counts),hazardNotice(next.execution_counts));
  }
  return;
 }
 const domains={Assistants:['peers'],Reviews:['approvals','patches'],Work:['work'],Operations:['activity']};
 if(!old||!change||old.policy_revision!==next.policy_revision||old.recovery_incarnation!==next.recovery_incarnation||view==='Overview'||
   old.recovery_interlock!==next.recovery_interlock||old.global_hold!==next.global_hold||domains[view]?.some(k=>change.domains.includes(k))||
   (!domains[view]&&(!selected||change.room_ids.includes(selected)||old.archive_anchor_seq!==next.archive_anchor_seq)))render();
 else {
  chrome();
  if(view==='Operations'&&change.domains.some(d=>['health','recovery'].includes(d)))health(revision);
 }
}
async function live(){
 if(!token)return expire();
 while(!session.signal.aborted){
  const owner=connection=new AbortController();
  let timer;
  const heartbeat=()=>{
   clearTimeout(timer);
   timer=setTimeout(()=>disconnect(owner),20000);
  };
  try{
   if(!csrf){
    csrf=(await request('/session',null)).csrf;
    sessionStorage.setItem('session',token);
   }
   const body=await request(base+'stream');
   heartbeat();
   for await(const frame of frames(body,heartbeat)){
    owner.signal.throwIfAborted();
    if(frame.type!=='invalidate')continue;
    const change=JSON.parse(frame.data);
    offline=false;
    if(state&&state.recovery_incarnation!==change.recovery_incarnation)reset();
    await refresh(change);
    if(session.signal.aborted)return;
    if(state?.recovery_incarnation===change.recovery_incarnation)cursor=frame.id;
   }
  }catch{if(session.signal.aborted)return}
  finally{clearTimeout(timer);disconnect(owner)}
  if(session.signal.aborted)return;
  await new Promise(done=>setTimeout(done,2000));
 }
}

const roomName=r=>r.room_label?r.room_label+' · '+r.id:r.id;
function hazardNotice(counts){
 const {uncertain_effects:u,reconciliation_required:r,inaccessible_uncertain_effects:x,inaccessible_reconciliation_required:y}=counts;
 if(![u,r,x,y].every(Number.isSafeInteger))return div('notice amber','Workspace risk counts unavailable');
 if(!u&&!r&&!x&&!y)return div('notice green',icon('shield'),'No uncertain effects or required reconciliations');
 return div('notice red',icon('alert'),'Inspect before retrying. Accessible: '+(u-x)+' uncertain effects, '+(r-y)+' requiring reconciliation. Outside access: '+x+' uncertain effects, '+y+' requiring reconciliation.');
}
function alerts(){
 const group=div('alerts');
 if(state.execution_counts.uncertain_effects||state.execution_counts.reconciliation_required)group.append(hazardNotice(state.execution_counts));
 for(const message of state.alerts)group.append(div('notice amber',icon('alert'),message));
 if(state.global_hold)group.append(div('notice red',icon('pause'),'Global HOLD active'));
 return group;
}
function directory(ticket){
 page('peers',{},ticket,({peers})=>{
  main.append(card(title('Directory'),...peers.map(p=>div('person',assistant(p),
   kv('Delivery',p.mode),kv('Room',roomName({id:p.room,room_label:p.room_label})),
   kv(p.healthy?'Healthy':'Unhealthy',[p.cli_name,p.terminal_app,p.device_name,p.device_id].filter(Boolean).join(' · ')||'—')))),roomList());
 });
}
function more(panel,label,fn){
 const b=button(label,()=>{b.disabled=true;fn(b)},'outline');
 panel.append(b);
}
function readView(ticket){
 const facts=view==='Knowledge';
 main.append(div('notice neutral',icon('shield'),'Opening a room reads content and can restrict later cross-room writes.'));
 const room=state.rooms.find(r=>r.id===selected);
 if(!room){
  main.append(card(title('Choose a room'),...state.rooms.map(r=>{
   const b=button('',()=>go(view,r.id),'pick');
   b.append(roomIcon(r),div('roomInfo',el('strong','',r.room_label||r.channel_kind),code(r.id)),div('space'),
    r.conflicts?badge(r.conflicts+' conflict(s)','amber'):badge('Seq '+r.seq),icon('right'));return b;
  })));return;
 }
 main.append(band(title(roomName(room)),line(button('Change room',()=>go(view)),holdRoom(room))),
  muted(room.task_summary.queued+' queued · '+room.task_summary.running+' running'));
 const path='rooms/'+encodeURIComponent(room.id)+(facts?'/facts':'/events');
 function load(params,b){
  page(path,params,ticket,p=>{
   b?.remove();
   if(p.gap_through_seq)main.append(div('notice amber','Archive gap through '+p.gap_through_seq+'. Refresh Knowledge.'));
   if(p.incomplete||p.oversized?.length)main.append(div('notice amber','Oversized content omitted. Inspect via CLI.',code(JSON.stringify(p.oversized))));
   const rows=facts?p.facts:p.events;
   if(!rows.length)main.append(muted('No readable entries on this page.'));
   for(const row of rows)main.append(facts?fact(room,row):card(line(title(row.peer),badge(row.kind),code('Seq '+row.seq)),el('pre','',JSON.stringify(row.data,null,2))));
   if(facts&&p.next_after_key)more(main,'More facts',b=>load({after_key:p.next_after_key},b));
   if(!facts&&p.next_after_seq&&!p.oversized?.length)more(main,'Next events',b=>load({after_seq:p.next_after_seq},b));
  });
 }
 load({});
}
function fact(room,f){
 const panel=card(band(title(f.fact_key),line(f.pinned&&icon('pin'),f.pinned&&'Pinned',badge(f.status))),
  muted('Version '+f.version+' · '+f.updated_by_peer+' · Seq '+f.updated_by_seq));
 if(!f.conflict_set?.length)panel.append(el('pre','',f.value_raw_json??'Exact value unavailable'));
 else if(f.conflict_set.some(c=>!c.deleted&&typeof c.value_raw_json!=='string'))panel.append(div('notice amber','Exact conflict values unavailable. Refresh before choosing.'));
 else panel.append(div('pair',...f.conflict_set.map(c=>{
  const value=c.deleted?'Deletion':c.value_raw_json;
  const label='Keep '+c.origin_peer_id;
  return div('sibling',title(c.origin_peer_id),el('pre','',value),code(c.conflict_id),
   button(label,()=>modal(label+'?',roomName(room)+' · '+f.fact_key,el('pre','',value),
    button('Confirm choice',()=>mutate({action:'resolve',room:room.id,key:f.fact_key,
     expect:f.conflict_set.map(x=>x.conflict_id),keep:c.conflict_id}),'primary')),'primary'));
 })));
 return panel;
}

function metadata(item,keys){
 return div('record',line(code('Seq '+item.seq),badge(item.state||item.phase,item.attempt_state==='effect_uncertain'?'red':'neutral')),
 ...keys.filter(k=>item[k]!=null&&item[k]!=='').map(k=>kv(k.replaceAll('_',' '),String(item[k]))));
}
function listing(ticket,path,panel,keys,params={},summary=null){
 const activity=path==='activity';
 const key=activity?'before_id':'before_seq';
 function load(query,b){
  if(b&&path==='work'&&ticket===revision)workWindow.expanded=true;
  page(path,{...params,...query,limit:'32'},ticket,p=>{
   b?.remove();
   if(!b&&summary)summary(p);
   if(!p.items.length)panel.append(muted('No matching entries.'));
   for(const row of p.items)panel.append(metadata(row,keys));
   const next=p['next_'+key];
   if(next)more(panel,'Load older',btn=>load({[key]:next},btn));
  });
 }
 load({});
}
function work(ticket){
 const summary=div('section'),items=card(title('Work items and execution intents'));
 workWindow={summary,expanded:false};
 const inbox=div('section');
 main.append(summary,inbox,items);
 listing(ticket,'work',items,['room_id','generation','delivery_mode','effect_class','attempt_state','process_state'],{},p=>{
  summary.append(counts(p.summary),hazardNotice(p.summary));
  inbox.append(card(title('Inbox messages'),muted(p.inbox_summary.queued+' queued · '+p.inbox_summary.running+' running'+(p.inbox_summary.has_more?' · partial list':'')),
   ...p.inbox.map(i=>metadata(i,['room','from','peer','id']))));
 });
}
function reviews(ticket){
 const approvals=card(title('Approval decisions')),patches=card(title('Staged patches'));
 main.append(div('notice neutral',icon('lock'),'Metadata only. Inspect patches and make decisions with the operator CLI.'),div('pair',approvals,patches));
 listing(ticket,'approvals',approvals,['room_id','payload_digest','approver']);
 listing(ticket,'patches',patches,['room_id','generation','base_commit_sha','patch_sha256','patch_bytes','ready','reviewer']);
}
function operations(ticket){
 const room=el('select','',new Option('All rooms',''));
 room.setAttribute('aria-label','Activity room');
 for(const [kind,label] of [['dm','Direct'],['group','Groups'],['topic','Rooms']]){
  const group=el('optgroup','');group.label=label;
  for(const r of state.rooms.filter(r=>(['dm','group'].includes(r.channel_kind)?r.channel_kind:'topic')===kind)){
   const option=new Option(roomName(r));option.value=r.id;option.title=r.id;group.append(option);
  }
  if(group.childElementCount)room.append(group);
 }
 room.value=filters.room||'';
 const input=(key,label)=>{
  const field=el('input','');field.placeholder=label;field.setAttribute('aria-label',label);
  field.value=filters[key]||'';return field;
 };
 const kind=input('kind','Kind or phase'),before=input('before_seq','Before sequence');
 before.pattern='[0-9]+';before.inputMode='numeric';
 const form=el('form','line',room,kind,before,el('button','primary','Filter'));
 form.onsubmit=e=>{
  e.preventDefault();
  filters={};
  if(room.value)filters.room=room.value;
  if(kind.value.trim())filters.kind=kind.value.trim();
  if(before.value)filters.before_seq=before.value;
  render();
 };
 const panel=card(title('Activity'),form);
 main.append(panel,div('pair',card(title('Hub health')),card(title('Recovery'))));
 listing(ticket,'activity',panel,['id','room_id','peer_id','mode','attempt_state','process_state','detail','metadata_only'],filters);
 health(ticket);
}
function health(ticket){
 const [hub,recovery]=main.querySelectorAll('.pair .card');
 page('health',{},ticket,h=>hub.replaceChildren(title('Hub health'),kv('Mode',h.mode),kv('Active',h.active),
  kv('Healthy peers',h.peer_summary.healthy+' / '+h.peer_summary.active),kv('WAL bytes',String(h.wal_bytes)),kv('Pending frames',String(h.pending_frames))));
 page('recovery',{},ticket,r=>recovery.replaceChildren(title('Recovery'),kv('Archive anchor',r.archive_anchor_seq),code(r.archive_anchor_hash),
  kv('Epoch',r.coordinator_epoch),kv('Policy revision',state.policy_revision),hazardNotice(r),
  muted('Inspect with the operator CLI. Restore and reconcile there.'),code('ctxbus --operator recovery list')));
}

$('.brand').append(art('stack'),'ctxbus');
document.addEventListener('keydown',e=>{
 if(state&&!dialog.open&&e.altKey&&/^[1-7]$/.test(e.key)){e.preventDefault();go(pages[e.key-1])}
});
live().catch(()=>{if(!session.signal.aborted)main.textContent='Cannot open the operator session. Reload to reconnect.'});
