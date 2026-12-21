"use strict";
const $=id=>document.getElementById(id);
const token=location.hash.slice(1)||sessionStorage.getItem("session");
history.replaceState(null,"",location.pathname);
let csrf, state, cursor=0, log=[];
const headers={Authorization:"Bearer "+token};
function node(tag,text){const el=document.createElement(tag);el.textContent=text;return el}
function rows(id,values){$(id).replaceChildren(...(values.length?values:[node("small","None")]))}
async function mutate(payload){
 const res=await fetch("/action",{method:"POST",headers:{...headers,"content-type":"application/json","x-ctxbus-csrf":csrf},body:JSON.stringify(payload)});
 $("error").textContent=res.ok?"":res.status===409?"Conflict changed. Review the refreshed versions.":"Request rejected ("+res.status+")";
}
function draw(){
 if(!state)return;
 const s=state, picker=$("room"),prior=picker.value;
 if([...picker.options].map(o=>o.value).join()!==s.rooms.map(r=>r.id).join()){
 picker.replaceChildren(...s.rooms.map(r=>new Option(r.id,r.id)));if(s.rooms.some(r=>r.id===prior))picker.value=prior;
 }
 const r=s.rooms.find(r=>r.id===picker.value);
 $("health").textContent=[s.mode,"Active "+s.active,"Standby "+(s.standby??"unconfigured"),"Witness "+(s.witness??"unconfigured"),"Epoch "+s.epoch,"Seq "+s.seq,"WAL "+s.wal_bytes+" B","Pending "+s.pending_frames,"Archive "+s.archive_seq].join("   ·   ");
 for(const replica of s.voters??[])$("health").textContent+=" · "+replica.role+" "+replica.id+" "+(replica.online?"online":"offline")+" lag "+replica.lag;
 $("global").textContent=s.global_hold?"Release global hold":"HOLD ALL";
 $("alerts").textContent=s.alerts.join("  /  ");
 if(!r)return;
 $("hold").textContent=r.room_hold?"Release room":"Hold room";
 const table=node("table",""),fields=["id","state","room","mode","seq","vcpus","cpu_score","ram_total_mb","disk_tier","ram_avail_mb","load_pct","in_flight","healthy"];
 const tr=table.insertRow();for(const key of fields)tr.append(node("th",key));
 for(const p of s.peers.filter(p=>!$("waiting").checked||p.state==="waiting_on_user")){
 const line=table.insertRow();for(const k of fields){const cell=line.insertCell();cell.textContent=p[k];if(k==="state")cell.className=p.state}
 }
 rows("lanes",[table]);
 rows("tasks",s.tasks.filter(t=>t.room===r.id).map(t=>node("article","#"+t.seq+"   "+t.from+" → "+(t.peer||r.id)+"   "+t.state)));
 rows("facts",r.facts.map(f=>{const el=node("article",(f.pinned?"◆ ":"")+f.fact_key+"   v"+f.version+"\n"+JSON.stringify(f.value_json));if(f.pinned)el.className="pin";return el}));
 rows("conflicts",r.facts.filter(f=>f.conflict_set.length).map(f=>{
 const box=node("article",f.fact_key);
 const expect=f.conflict_set.map(c=>c.conflict_id);
 for(const c of f.conflict_set){const btn=node("button","Keep "+c.origin_peer_id);btn.onclick=()=>mutate({action:"resolve",room:r.id,key:f.fact_key,expect,keep:c.conflict_id});box.append(node("div",c.conflict_id+" "+(c.deleted?"[deleted]":JSON.stringify(c.value_json))),btn)}
 return box;
 }));
 rows("feed",[...s.changelog.map(c=>node("article",JSON.stringify(c))),...log.filter(e=>e.room===r.id).map(e=>node("article","#"+e.seq+"  "+e.peer+"  "+e.kind+"  "+JSON.stringify(e.data.handoff??e.data.payload??e.data)))]);
}
$("waiting").onchange=$("room").onchange=draw;
$("global").onclick=()=>state&&mutate({action:"hold",on:!state.global_hold});
$("hold").onclick=()=>{const r=state?.rooms.find(r=>r.id===$("room").value);if(r)mutate({action:"hold",room:r.id,on:!r.room_hold})};
async function live(){
 const start=await fetch("/session",{method:"POST",headers});
 if(!start.ok)throw Error("Open the operator link from ctxbus start.");
 csrf=(await start.json()).csrf;sessionStorage.setItem("session",token);
 for(;;){
 try{
 const res=await fetch("/events?after_seq="+cursor,{headers});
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
