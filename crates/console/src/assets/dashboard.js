"use strict";
window.addEventListener("hashchange",()=>{if(location.hash)location.reload()});
const $=id=>document.getElementById(id);
const token=location.hash.slice(1)||sessionStorage.getItem("session");
history.replaceState(null,"",location.pathname);
let csrf, state, cursor=0, log=[];
const headers={Authorization:"Bearer "+token};
function node(tag,text){const el=document.createElement(tag);el.textContent=text;return el}
function rows(id,values){$(id).replaceChildren(...(values.length?values:[node("small","None")]))}
function unauthorized(res){
 if(res.status!==401&&res.status!==410)return false;
 sessionStorage.removeItem("session");
 $("connection").textContent=res.status===410?"Session expired":"Invalid or rotated session";
 $("error").textContent="On the hub run ctxbus --operator console rotate and open the new private link.";
 return true;
}
async function mutate(payload){
 const res=await fetch("/action",{method:"POST",headers:{...headers,"content-type":"application/json","x-ctxbus-csrf":csrf},body:JSON.stringify(payload)});
 if(unauthorized(res))return;
 $("error").textContent=res.ok?"":res.status===409?"Conflict changed. Review the refreshed versions.":"Request rejected ("+res.status+")";
}
function draw(){
 if(!state)return;
 const s=state, picker=$("room"),prior=picker.value;
 const roomName=(label,id)=>label||id.split(":").pop();
 const categories=[["dm","Direct"],["group","Groups"],["topic","Rooms"]];
 const groups=categories.map(([kind,title])=>[title,s.rooms.filter(r=>r.channel_kind===kind)]);
 const caption=r=>roomName(r.room_label,r.id)+" · "+r.member_count+" members";
 const ordered=groups.flatMap(([,items])=>items);
 if(picker.options.length!==ordered.length||ordered.some((r,i)=>picker.options[i].value!==r.id||picker.options[i].textContent!==caption(r))){
   picker.replaceChildren(...groups.filter(([,items])=>items.length).map(([title,items])=>{
     const group=node("optgroup","");
     group.label=title;
     for(const r of items){
       const option=node("option",caption(r));
       option.value=r.id;
       option.title=r.id;
       group.append(option);
     }
     return group;
   }));
   if(ordered.some(r=>r.id===prior))picker.value=prior;
 }
 picker.title=picker.value;
 const r=s.rooms.find(r=>r.id===picker.value);
 $("health").textContent=[s.mode,"Active "+s.active,"Standby "+(s.standby??"unconfigured"),"Witness "+(s.witness??"unconfigured"),"Epoch "+s.epoch,"Seq "+s.seq,"WAL "+s.wal_bytes+" B","Pending "+s.pending_frames,"Archive "+s.archive_seq].join("   ·   ");
 for(const replica of s.voters??[])$("health").textContent+=" · "+replica.role+" "+replica.id+" "+(replica.online?"online":"offline")+" lag "+replica.lag;
 $("global").textContent=s.global_hold?"Release global hold":"HOLD ALL";
 $("alerts").textContent=s.alerts.join("  /  ");

 const table=node("table",""),tr=table.insertRow();
 for(const title of ["Peer","CLI","Terminal","Device","Room","State","Mode","CPU","RAM","Disk","Load","Queue","Health","Seq"])tr.append(node("th",title));
 for(const p of s.peers.filter(p=>!$("waiting").checked||p.state==="waiting_on_user")){
   const line=table.insertRow();
   function cell(value,title){
     const el=line.insertCell();
     el.textContent=value??"-";
     if(title)el.title=title;
     return el;
   }
   cell(p.label?p.id+" ("+p.label+")":p.id,p.id);
   cell(p.cli_name);
   cell(p.terminal_app);
   cell(p.device_name,p.device_id);
   cell(roomName(p.room_label,p.room),p.room);
   cell(p.state).className=p.state;
   cell(p.mode);
   cell(p.vcpus+" cores / "+p.cpu_score);
   cell(p.ram_total_mb+" MiB",p.ram_avail_mb+" MiB available");
   cell(p.disk_tier);
   cell(p.load_pct+"%");
   cell(p.in_flight);
   cell(p.healthy?"healthy":"unavailable");
   cell(p.seq);
 }
 rows("lanes",[table]);
 $("totals").textContent=s.task_summary.queued+" queued, "+s.task_summary.running+" running across accessible rooms";
 rows("changes",s.changelog.map(c=>node("article",JSON.stringify(c))));
 $("hold").disabled=!r;
 $("hold").textContent=r?.room_hold?"Release room":"Hold room";
 if(!r){for(const id of ["tasks","facts","conflicts","feed"])rows(id,[]);return}
 const summary=r.task_summary;
 rows("tasks",[node("small",summary.queued+" queued, "+summary.running+" running in this room"+(summary.has_more?". Showing first "+summary.limit+" only":"")),...r.tasks.map(t=>node("article","#"+t.seq+"   "+t.from+" → "+(t.peer||r.id)+"   "+t.state))]);
 rows("facts",r.facts.map(f=>{const el=node("article",(f.pinned?"◆ ":"")+f.fact_key+"   v"+f.version+"\n"+JSON.stringify(f.value_json));if(f.pinned)el.className="pin";return el}));
 rows("conflicts",r.facts.filter(f=>f.conflict_set.length).map(f=>{
 const box=node("article",f.fact_key);
 const expect=f.conflict_set.map(c=>c.conflict_id);
 for(const c of f.conflict_set){const btn=node("button","Keep "+c.origin_peer_id);btn.onclick=()=>mutate({action:"resolve",room:r.id,key:f.fact_key,expect,keep:c.conflict_id});box.append(node("div",c.conflict_id+" "+(c.deleted?"[deleted]":JSON.stringify(c.value_json))),btn)}
 return box;
 }));
 rows("feed",[...log.filter(e=>e.room===r.id).map(e=>node("article","#"+e.seq+"  "+e.peer+"  "+e.kind+"  "+JSON.stringify(e.data.handoff??e.data.payload??e.data)))]);
}
$("waiting").onchange=$("room").onchange=draw;
$("global").onclick=()=>state&&mutate({action:"hold",on:!state.global_hold});
$("hold").onclick=()=>{const r=state?.rooms.find(r=>r.id===$("room").value);if(r)mutate({action:"hold",room:r.id,on:!r.room_hold})};
async function live(){
 const start=await fetch("/session",{method:"POST",headers});
 if(unauthorized(start))return;
 if(!start.ok)throw Error("Open the operator link from ctxbus start.");
 csrf=(await start.json()).csrf;sessionStorage.setItem("session",token);
 for(;;){
 try{
 const res=await fetch("/events?after_seq="+cursor,{headers});
 if(unauthorized(res))return;
 if(!res.ok)throw Error("Disconnected");
 let buffer="";
 for await(const text of res.body.pipeThrough(new TextDecoderStream())){
 buffer+=text.replaceAll("\r","");
 let i;
 while((i=buffer.indexOf("\n\n"))>=0){
 const frame=buffer.slice(0,i);buffer=buffer.slice(i+2);
 const data=frame.split("\n").find(x=>x.startsWith("data:"));if(!data)continue;
 state=JSON.parse(data.slice(5));log=state.feed.slice().reverse().concat(log).slice(0,500);draw();cursor=state.cursor;$("connection").textContent="● Live";
 }
 }
 }catch{$("connection").textContent="Reconnecting"}
 await new Promise(resolve=>setTimeout(resolve,2000));
 }
}
live().catch(e=>$("error").textContent=e.message);
