const app = document.getElementById("app");
const views = [
  "Overview",
  "Assistants",
  "Conversations",
  "Work",
  "Knowledge",
  "Reviews",
  "Operations",
];
let hub, state, timer;
const esc = (x) =>
  String(x)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
const button = (label, action = label, active = false) =>
  `<button data-action="${esc(action)}" class="${active ? "active" : ""}">${esc(label)}</button>`;
const card = (title, body) =>
  `<section><h2>${esc(title)}</h2>${body}</section>`;
function reset() {
  hub = sampleHub();
  state = {
    view: "Overview",
    room: "",
    filter: "All",
    pages: {},
    recovery: true,
    online: true,
    hold: false,
    empty: false,
  };
  render();
}
function clearSession(reason) {
  clearTimeout(timer);
  state = hub = null;
  app.innerHTML = `<main><h1>${esc(reason)}</h1><p>Session cleared. Open a fresh private operator link to reconnect.</p>${button("Restart demo")}</main>`;
}
function table(head, rows) {
  return `<div class="scroll"><table><thead><tr>${head.map((h) => `<th>${h}</th>`).join("")}</tr></thead><tbody>${rows.map((row) => `<tr>${row.map((cell) => `<td>${esc(cell)}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`;
}
function peers() {
  return table(
    [
      "ID",
      "Label",
      "CLI",
      "Room",
      "Mode",
      "Health",
      "Heartbeat",
      "Last sequence",
    ],
    hub.peers,
  );
}
function hazards() {
  return `<div class="grid">${Object.entries({
    Inbox: 3,
    Work: 6,
    Intents: 6,
    "Pending approvals": 1,
    "Staged patches": 1,
    "Uncertain effects": hub.uncertain,
  })
    .map(
      ([key, value]) =>
        `<section>${key}<strong>${state.empty ? 0 : value}</strong></section>`,
    )
    .join("")}</div>`;
}
function roomView() {
  let html = `<label>Room <select id="room"><option value="">Select a room</option>${Object.keys(
    hub.messages,
  )
    .map(
      (r) => `<option ${state.room === r ? "selected" : ""}>${esc(r)}</option>`,
    )
    .join("")}</select></label>`;
  if (!state.room) return html + "<p>Select a room to reveal its contents.</p>";
  if (state.view === "Conversations")
    return (
      html +
      hub.messages[state.room]
        .map(([peer, text, badge, parent], i) =>
          card(
            `#${i + 1} · ${peer} ${parent || ""}`,
            `<span>${esc(badge)}</span><p>${esc(text)}</p>`,
          ),
        )
        .join("")
    );
  if (state.room === "infra")
    return html + card("queue · v1", '<pre>{"paused": true}</pre>');
  return (
    html +
    card(
      "worker.retry",
      hub.chosen
        ? `Resolved · ${esc(hub.chosen.peer)}<pre>${esc(hub.chosen.raw)}</pre>`
        : `<aside>Unresolved conflict ${button("Compare versions", "Reviews")}</aside>${hub.siblings.map((s, i) => `v${i + 1} · ${esc(s.peer)}<pre>${esc(s.raw)}</pre>`).join("")}`,
    )
  );
}
function reviews() {
  const versions = (state.versions ??= hub.siblings.slice());
  return (
    card(
      "general / worker.retry",
      hub.chosen
        ? `Resolved · ${esc(hub.chosen.peer)}`
        : `${state.stale ? `<aside role="alert">Conflict changed. Refresh before retrying. ${button("Refresh conflict")}</aside>` : ""}<fieldset ${state.stale ? "disabled" : ""}><legend>Choose one sibling to keep</legend><div class="grid">${versions.map((s, i) => `<label class="option"><input type="radio" name="choice" value="${esc(s.id)}" ${state.choice === s.id ? "checked" : ""}> ${esc(s.peer)} · v${i + 1}<pre>${esc(s.raw)}</pre></label>`).join("")}</div><button class="active" data-action="Resolve" ${!state.choice ? "disabled" : ""}>Resolve conflict</button></fieldset>`,
    ) +
    `<div class="grid">${card("External approval", "Pending · T2 · Publish artifact · general")}${card("Staged patch", "Awaiting review · T1 · 3 files · general")}</div>`
  );
}
function paginated() {
  const { view, filter, pages } = state;
  const work = view === "Work";
  const page = (pages[view] ??= hub.page(view, null, filter));
  return (
    (work
      ? `<div id="counts">${hazards()}</div><div id="notice" role="status" ${state.pending ? "" : "hidden"}>Lease updates available. Your page is preserved. ${button("Refresh work")}</div>`
      : `<label>Event type <select id="filter">${["All", "Lease", "Peer", "Review", "Control"].map((f) => `<option ${filter === f ? "selected" : ""}>${f}</option>`).join("")}</select></label>`) +
    card(
      work ? "Work and execution intents" : "Activity · newest first",
      page.items.length
        ? table(
            work
              ? ["Sequence", "Type", "Task", "State", "Owner"]
              : ["Sequence", "Type", "Event", "Time"],
            page.items,
          )
        : "No matching activity.",
    ) +
    (page.next ? button("Load more") : "")
  );
}
function render() {
  const s = state;
  const content = s.empty
    ? `${s.view === "Overview" ? hazards() : ""}<p>No records in this workspace.</p>`
    : {
        Overview: () =>
          `<div id="counts">${hazards()}</div>` +
          card("Peer connectivity · 2 online / 1 offline", peers()),
        Assistants: peers,
        Conversations: roomView,
        Knowledge: roomView,
        Reviews: reviews,
        Work: paginated,
        Operations: paginated,
      }[s.view]();
  app.innerHTML = `<header><b>ctxbus / Operator Console</b><span>T0 · Synthetic demo · ${s.online ? "Connected" : "Reconnecting…"}</span>${button(s.hold ? "Release HOLD" : "Global HOLD", "hold", s.hold)}</header><div class="layout"><nav>${views.map((v) => button(v, v, v === s.view)).join("")}</nav><main>${s.recovery ? '<aside role="alert"><b>Recovery interlock active</b> · Verify Checkpoint history and uncertain effects before resuming execution.</aside>' : ""}${s.hold ? "<aside>Global HOLD active · Dispatch paused</aside>" : ""}<h1>${s.view}</h1>${content}<details ${s.controls ? "open" : ""}><summary>Demo controls</summary>${["Empty state", "Toggle interlock", "Stale conflict", "Lease update", "Reconnect", "Rotate link", "Expire session", "Restart demo"].map((a) => button(a)).join("")}</details></main></div><dialog><h2>${s.hold ? "Release global HOLD?" : "Pause dispatch globally?"}</h2><p>Applies to every room. Recovery checks remain in effect.</p>${button("Cancel")}${button("Confirm", "confirm", true)}</dialog>`;
}
function renew() {
  if (!state?.online || state.empty) return;
  hub.renew();
  state.pending = true;
  const counts = document.getElementById("counts");
  if (counts) counts.innerHTML = hazards();
  const notice = document.getElementById("notice");
  if (notice) notice.hidden = false;
  delete state.pages.Operations;
}
app.addEventListener("change", ({ target: t }) => {
  if (t.id === "room") state.room = t.value;
  else if (t.id === "filter") {
    state.filter = t.value;
    delete state.pages.Operations;
  } else if (t.name === "choice") {
    state.choice = t.value;
    app.querySelector("[data-action=Resolve]").disabled = false;
    return;
  } else return;
  render();
  document.getElementById(t.id)?.focus();
});
app.addEventListener("click", (e) => {
  const a = e.target.closest("button")?.dataset.action;
  if (!a) return;
  if (a === "Restart demo") return reset();
  const s = state;
  if (!s) return;
  s.controls = app.querySelector("details").open;
  if (views.includes(a)) {
    s.room = "";
    s.view = a;
    if (a === "Work" && !s.pages.Work) s.pending = false;
  } else
    switch (a) {
      case "Rotate link":
      case "Expire session":
        return clearSession(
          a === "Rotate link" ? "Operator link rotated" : "Session expired",
        );
      case "hold":
        return app.querySelector("dialog").showModal();
      case "Cancel":
        return app.querySelector("dialog").close();
      case "confirm":
        s.hold = !s.hold;
        hub.record("Control", s.hold ? "HOLD enabled" : "HOLD released");
        delete s.pages.Operations;
        break;
      case "Toggle interlock":
        s.recovery = !s.recovery;
        break;
      case "Empty state":
        s.empty = !s.empty;
        s.room = "";
        break;
      case "Reconnect":
        s.online = false;
        clearTimeout(timer);
        timer = setTimeout(() => {
          if (state === s) {
            s.online = true;
            render();
          }
        }, 3000);
        break;
      case "Lease update":
        return renew();
      case "Refresh work":
        delete s.pages.Work;
        s.pending = false;
        break;
      case "Load more": {
        const page = s.pages[s.view];
        if (!page) break;
        const result = hub.page(s.view, page.next, s.filter);
        page.items.push(...result.items);
        page.next = result.next;
        break;
      }
      case "Stale conflict":
        s.view = "Reviews";
        s.empty = false;
        if (hub.chosen) hub = sampleHub();
        s.versions = hub.siblings.slice();
        hub.change();
        s.stale = true;
        s.choice = null;
        break;
      case "Refresh conflict":
        s.versions = null;
        s.choice = null;
        s.stale = false;
        break;
      case "Resolve":
        if (!s.choice || s.stale || !s.online) return;
        s.stale = !hub.resolve(
          s.choice,
          s.versions.map((v) => v.id),
        );
        if (!s.stale) {
          hub.record("Review", "Conflict resolved");
          delete s.pages.Operations;
        }
        break;
    }
  render();
  if (a === "Load more")
    app.querySelector('[data-action="Load more"]')?.focus();
});
window.addEventListener("pagehide", () => clearSession("Session closed"));
setInterval(() => {
  if (state?.view === "Work") renew();
}, 15000);
reset();
