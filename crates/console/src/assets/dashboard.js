"use strict";
window.addEventListener("hashchange",()=>{if(location.hash)location.reload()});
const $=id=>document.getElementById(id);
let token=location.hash.slice(1)||sessionStorage.getItem("session");
history.replaceState(null,"",location.pathname);
let csrf, state, cursor="", log=[], pending=0, expired=false;
const session=new AbortController();
const headers={Authorization:"Bearer "+token};
function node(tag,text){const el=document.createElement(tag);el.textContent=text;return el}
function rows(id,values){$(id).replaceChildren(...(values.length?values:[node("small","None")]))}
function unauthorized(res){
 if(![401,403,410].includes(res.status))return false;
 expired=true;
 session.abort();
 pending++;
 token=csrf=state=null;
 delete headers.Authorization;
 cursor="";
 log=[];
 for(const id of ["room","lanes","changes","tasks","facts","feed","conflicts","health","alerts","totals"])$(id).replaceChildren();
 $("room").title="";
 $("global").disabled=$("hold").disabled=true;
 $("global").textContent="HOLD ALL";
 $("hold").textContent="Hold room";
 sessionStorage.removeItem("session");
 $("connection").textContent=res.status===410?"Session expired":"Invalid or rotated session";
 $("error").textContent="On the hub run ctxbus --operator console rotate and open the new private link.";
 return true;
}
async function mutate(payload){
 const res=await fetch("/action",{signal:session.signal,method:"POST",headers:{...headers,"content-type":"application/json","x-ctxbus-csrf":csrf},body:JSON.stringify(payload)});
 if(unauthorized(res))return;
 const result=await res.json();
 if(expired)return;
 $("error").textContent=res.ok?"":result.message;
 if(result.code==="conflict_changed")await loadRoom();
}
function draw(){
 if(!state)return;
 const s=state, picker=$("room"),prior=picker.value;
 const roomName=(label,id)=>label||id.split(":").pop();
 const categories=[["dm","Direct"],["group","Groups"],["topic","Rooms"]];
 const groups=categories.map(([kind,title])=>[title,s.rooms.filter(r=>r.channel_kind===kind)]);
 const caption=r=>roomName(r.room_label,r.id)+" · "+r.member_count+" members";
 const ordered=groups.flatMap(([,items])=>items);
 if(picker.options.length!==ordered.length+1||ordered.some((r,i)=>picker.options[i+1].value!==r.id||picker.options[i+1].textContent!==caption(r))){
   const prompt=node("option","Select room to read");prompt.value="";
   picker.replaceChildren(prompt,...groups.filter(([,items])=>items.length).map(([title,items])=>{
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
 $("totals").textContent=totals(s)+" across accessible rooms";
 rows("changes",s.changelog.map(c=>node("article",JSON.stringify(c))));
 $("hold").disabled=!r;
 $("hold").textContent=r?.room_hold?"Release room":"Hold room";
 if(!r){for(const id of ["tasks","facts","conflicts","feed"])rows(id,[]);return}
 const summary=r.task_summary;
 rows("tasks",[node("small",totals(r)+" in this room"+(summary.has_more?". Showing first "+summary.limit+" only":"")),...r.tasks.map(t=>node("article","#"+t.seq+"   "+t.from+" → "+(t.peer||r.id)+"   "+t.state))]);
 rows("facts",(r.facts??[]).map(f=>{const el=node("article",(f.pinned?"◆ ":"")+f.fact_key+"   v"+f.version+"\n"+JSON.stringify(f.value_json));if(f.pinned)el.className="pin";return el}));
 rows("conflicts",(r.facts??[]).filter(f=>f.conflict_set.length).map(f=>{
 const box=node("article",f.fact_key);
 const expect=f.conflict_set.map(c=>c.conflict_id);
 for(const c of f.conflict_set){const btn=node("button","Keep "+c.origin_peer_id);btn.onclick=()=>mutate({action:"resolve",room:r.id,key:f.fact_key,expect,keep:c.conflict_id});box.append(node("div",c.conflict_id+" "+(c.deleted?"[deleted]":JSON.stringify(c.value_json))),btn)}
 return box;
 }));
 rows("feed",[...log.filter(e=>e.room===r.id).map(e=>node("article","#"+e.seq+"  "+e.peer+"  "+e.kind+"  "+JSON.stringify(e.data?.handoff??e.data?.payload??e.data)))]);
}
function totals(scope){
 const c=scope.execution_counts;
 return "Inbox "+c.inbox_messages+" ("+scope.task_summary.queued+" queued, "+scope.task_summary.running+" running) · Work "+c.work_items+" · Intents "+c.execution_intents+" · Pending approvals "+c.pending_approvals+" · Staged patches "+c.staged_patches+" · Uncertain "+c.uncertain_effects;
}
$("waiting").onchange=draw;
$("room").onchange=()=>loadRoom().catch(showError);
$("global").onclick=()=>state&&mutate({action:"hold",on:!state.global_hold});
$("hold").onclick=()=>{const r=state?.rooms.find(r=>r.id===$("room").value);if(r)mutate({action:"hold",room:r.id,on:!r.room_hold})};
function showError(e){if(!expired)$("error").textContent=e.message}
async function read(path){
 const res=await fetch("/api/v1/"+path,{headers,signal:session.signal});
 if(unauthorized(res))throw Error("Session ended");
 const data=await res.json();
 if(!res.ok)throw Error(data.message);
 return data;
}
async function loadRoom(resume=false){
 const ticket=++pending, id=$("room").value, incarnation=state?.recovery_incarnation;
 const selected=state?.rooms.find(r=>r.id===id);
 const feed=resume&&selected?.through?[...log].reverse():[];
 let through=resume?selected?.through:null;
 log=[];
 for(const r of state?.rooms??[]){delete r.facts;delete r.through}
 draw();
 if(!selected)return;
 const path="rooms/"+encodeURIComponent(id)+"/";
 const facts=[];
 let key="", after=through??state.archive_anchor_seq, incomplete=false;
 do{
   const page=await read(path+"facts?after_key="+encodeURIComponent(key));
   if(ticket!==pending||page.recovery_incarnation!==incarnation)return;
   facts.push(...page.facts);
   incomplete||=page.incomplete;
   key=page.next_after_key;
 }while(key);
 do{
   const page=await read(path+"events?after_seq="+after);
   if(ticket!==pending||page.recovery_incarnation!==incarnation)return;
   feed.push(...page.events);
   if(feed.length>500)feed.splice(0,feed.length-500);
   incomplete||=page.oversized.length>0;
   through=page.through_seq;
   after=page.next_after_seq;
 }while(after);
 const room=state.rooms.find(r=>r.id===id);
 if(!room)return;
 room.facts=facts;
 room.through=through;
 log=feed.reverse();
 if(incomplete)$("error").textContent="Oversized content omitted. Inspect this room with the CLI.";
 draw();
}
async function refresh(change){
 const next=await read("overview");
 if(expired)return;
 const id=$("room").value, prior=state?.rooms.find(r=>r.id===id);
 const selected=next.rooms.find(r=>r.id===id);
 const resume=selected&&prior&&state.recovery_incarnation===next.recovery_incarnation&&prior.policy_version===selected.policy_version&&state.archive_anchor_seq===next.archive_anchor_seq;
 const reload=!resume||prior.seq!==selected.seq||(change.domains.includes("events")&&change.room_ids.includes(id));
 if(resume){
   selected.through=prior.through;
   if(!reload)selected.facts=prior.facts;
 }
 state=next;
 draw();
 if(reload&&id)await loadRoom(resume);
}
async function* frames(body){
 let buffer="", data=[], type="", id=cursor;
 for await(const text of body.pipeThrough(new TextDecoderStream())){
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
async function live(){
 const start=await fetch("/session",{method:"POST",headers,signal:session.signal});
 if(unauthorized(start))return;
 if(!start.ok)throw Error("Open the operator link from ctxbus start.");
 csrf=(await start.json()).csrf;sessionStorage.setItem("session",token);
 while(!expired){
   try{
     const res=await fetch("/api/v1/stream",{headers:cursor?{...headers,"Last-Event-ID":cursor}:headers,signal:session.signal});
     if(unauthorized(res))return;
     if(!res.ok)throw Error("Disconnected");
     for await(const frame of frames(res.body)){
       if(frame.type==="invalidate")await refresh(JSON.parse(frame.data));
       if(expired)return;
       cursor=frame.id;
       $("connection").textContent="● Live";
     }
   }catch(e){if(expired)return;showError(e)}
   if(expired)return;
   $("connection").textContent="Reconnecting";
   await new Promise(resolve=>setTimeout(resolve,2000));
 }
}
live().catch(showError);
