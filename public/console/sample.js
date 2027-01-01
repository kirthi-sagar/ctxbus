function sampleHub() {
  const peers = [
    ["T1", "Planner", "Claude Code", "general", "MCP", "Online", "2s"],
    ["T2", "Builder", "Codex", "general", "MCP", "Online", "6s"],
    ["T3", "Reviewer", "OpenCode", "infra", "Manual", "Offline", "18m"],
  ].map((p, i) => [...p, String(9007199254741009n - BigInt(i))]);
  const messages = {
    general: [
      ["T1", "Please check the retry limit.", "Room only"],
      [
        "T2",
        "The worker currently retries twice.",
        "Room only · Tainted",
        "Reply to #1",
      ],
    ],
    infra: [["T3", "The staging queue is paused.", "Restricted · Tainted"]],
  };
  let siblings = ["T1", "T2", "T3"].map((peer, i) => ({
    id: `retry-${i}`,
    peer,
    raw: `{"limit":${i + 2}, "offset":900719925474099${i + 3}, "ratio":1.00}`,
  }));
  let chosen = null;
  const work = Array.from({ length: 12 }, (_, i) => [
    i % 2 ? "Intent" : "Work",
    [
      "Build index",
      "Check dependencies",
      "Inspect patch",
      "Compile workspace",
      "Verify inputs",
      "Run tests",
    ][i % 6],
    i % 3 ? "Queued" : "Leased",
    `T${1 + (i % 2)}`,
  ]);
  let serial = 9007199254742000n;
  const stamp = (row) => [String(++serial), ...row];
  const tasks = work.map(stamp).reverse();
  const events = Array.from({ length: 24 }, (_, i) =>
    stamp([
      ["Peer", "Lease", "Review"][i % 3],
      ["Heartbeat received", "Lease renewed", "Patch staged"][i % 3],
      new Date(Date.now() - (24 - i) * 60000).toLocaleTimeString(),
    ]),
  ).reverse();
  let uncertain = 1;
  return {
    peers,
    messages,
    get uncertain() {
      return uncertain;
    },
    get siblings() {
      return siblings;
    },
    get chosen() {
      return chosen;
    },
    change() {
      if (!chosen)
        siblings = siblings.map((s, i) =>
          i ? s : { ...s, id: String(++serial), raw: '{"limit":8}' },
        );
    },
    resolve(id, expected) {
      if (
        expected.length !== siblings.length ||
        siblings.some((s) => !expected.includes(s.id))
      )
        return false;
      chosen = siblings.find((s) => s.id === id);
      if (!chosen) return false;
      siblings = [];
      return true;
    },
    record(type, text) {
      events.unshift(stamp([type, text, new Date().toLocaleTimeString()]));
    },
    renew() {
      this.record("Lease", "Lease renewed");
      uncertain = uncertain === 1 ? 2 : 1;
      tasks[2][3] = "Renewed";
    },
    page(kind, cursor, filter) {
      const rows =
        kind === "Work"
          ? tasks
          : events.filter((r) => filter === "All" || r[1] === filter);
      const start = cursor ? rows.findIndex((r) => r[0] === cursor) + 1 : 0;
      const items = rows.slice(start, start + 5).map((r) => r.slice());
      return { items, next: start + 5 < rows.length ? items.at(-1)[0] : null };
    },
  };
}
