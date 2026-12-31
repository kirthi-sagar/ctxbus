# Embedded operator API v1

Use this contract for an embedded, same-origin dashboard. All examples below are **synthetic only**. Build mock screens against these literals without connecting a design tool to a hub. Never upload real API captures, room content, operator links, credentials, paths or logs. Keep mock data out of the shipping application.

## Session and browser boundary

- Serve the dashboard at `GET /`. Its script and stylesheet are embedded with content hashes. CSP denies everything by default, permits only those script/style hashes and same-origin connections, and forbids base URLs, framing, form submissions and objects. Keep the hashes in sync. No inline handlers, CDNs, external fonts, analytics or remote frontend runtime. Render untrusted fields as text.
- The private link carries the bearer token in the URL fragment. Remove the fragment with history replacement and use tab-scoped storage only. Send `Authorization: Bearer <token>` on every API, stream and POST request. Do not put credentials in query strings. Remote TLS dashboard connections also require an authorized client certificate.
- The server checks Origin when present against the exact Host with HTTP for loopback socket addresses or localhost with a port, HTTPS otherwise. Sec-Fetch-Site, when present, must equal `same-origin`. Do not enable cross-origin reads. Responses use `Cache-Control: no-store`. Never cache them in a service worker.
- `POST /session` takes no body and returns `{"csrf":"synthetic-placeholder"}` for the existing session. It neither creates nor extends a session. The session expires after 12 hours or on rotation.
- `POST /action` requires the bearer token, `Content-Type: application/json` and `X-Ctxbus-CSRF` from /session. Confirm scope before sending. HOLD accepts `{"action":"hold","room":"demo:studio:paint","on":true}`. Use null or omit room for workspace-wide HOLD. False releases the indicated hold. Returns seq and held for that switch. Resolve accepts an existing sibling and the complete observed ID set, for example
  `{"action":"resolve","room":"demo:studio:paint","key":"palette","expect":["01900000-0000-7000-8000-000000000001","01900000-0000-7000-8000-000000000002"],"keep":"01900000-0000-7000-8000-000000000001"}`.
  It returns the resolved fact. Never automatically retry a mutation after an uncertain response. Reload state first. These unversioned responses can contain numeric sequences.

## GET resources

All paths in this table are relative to `/api/v1/`. Successful JSON pages include the opaque string `recovery_incarnation`. A restored or replaced database can have a new incarnation even when the head has caught up. Discard old cursors, selections and cached data on change, then fetch fresh metadata. Separate requests do not share a transaction.

Treat sequence fields, journal IDs, page cursors, epochs, generations and policy revisions as decimal strings. Pass them back unchanged. Never use JavaScript Number for ordering large IDs. Counts remain numbers. Arbitrary user JSON inside data and value_json keeps its original types. Send only the listed filters. URL-encode each parameter and room path segment separately. Prefer the canonical workspace:cli:context room ID returned by rooms.

| Path | Parameters | Result and scope |
|---|---|---|
| overview | none | Workspace ID, head, archive anchor, epoch, policy revision, global hold, peers, peer summary, accessible rooms, execution counts, active inbox summaries, pending changelog counts, alerts and health metadata. No fact values or event payloads. |
| rooms | none | rooms array with id, room_label, channel_kind, member_count, seq, policy_version, conflicts, room_hold, effective held, execution_counts, task_summary and inbox tasks. |
| peers | none | peers array and peer_summary. Use IDs for routing and labels only for display. |
| rooms/{room}/facts | after_key | Active and conflicted facts in key order. Continue with next_after_key until null. Pages have a 512-row ceiling and byte budget. Show incomplete and oversized markers. |
| rooms/{room}/events | after_seq, default 0 | Readable events in ascending order, through_seq, next_after_seq, gap_through_seq and oversized. Up to 256 scanned events per page. Refresh facts after an archive gap. Stop on an oversized marker. This endpoint issues no delivery receipt. |
| work | room, before_seq, limit | items with state, generation, delivery mode, effect class, attempt and process state. Separate summary, inbox and inbox_summary. Optional room narrows scope. |
| approvals | before_seq, limit | Decision items with seq, room_id, state, payload_digest and approver. Review metadata only. |
| patches | before_seq, limit | Staging metadata including generation, base_commit_sha, patch_sha256, patch_bytes, state, reviewer and numeric ready. Paths may be null. No diff bytes. |
| activity | room, kind, before_seq, before_id, limit | Journal items newest ID first. kind matches mode, phase or retained event kind. before_seq filters by event sequence. Page using next_before_id as before_id, preserving other filters. A sequence may have many phases. Nonmember details are empty with metadata_only true. |
| health | none | mode, active, wal_bytes, pending_frames and peer_summary with head and epoch. |
| recovery | none | Archive anchor sequence and hash, head, epoch and uncertain_effects. Includes recovery_interlock, recovery_cutoff_seq (decimal string), fenced_counts, pending_context_count, quarantined_approval_count and receiver_pending. This does not inspect local recovery files. |
| stream | after_seq, default 0, or Last-Event-ID header | Authenticated SSE invalidations, described below. |

The facts and events aliases accept `facts?room=...` and `events?room=...` with the same cursors. Do not supply room twice. Work, approvals and patches return descending sequences with exclusive next_before_seq for before_seq. All four lists supporting limit accept 1–128 and default to 128. A null continuation ends the list. V1 activity copies the final row's next_before_id to the page. Legacy `/api/activity` remains a chronological array with numeric IDs and its marker on the first row.

Alerts are stateless, sorted current conditions. A waiting, stuck or held peer appears once per overview, as does a nonzero unresolved conflict count. Disappearing conditions drop out immediately. These are neither historical notifications nor ten-second batches. Inbox counts include retained terminal records. Work and intent counts overlap, and pending approvals, staged patches and uncertain effects describe subsets. Never sum them as independent jobs.

Workspace overview, unfiltered work summary and recovery report workspace-wide `uncertain_effects` and `reconciliation_required`. The latter includes unowned cancellations, cancelled work without a live lease, and expired or fenced leases with an uncertain effect, a claimed external approval or a started runner. These counts can overlap. Subtract the corresponding `inaccessible_uncertain_effects` and `inaccessible_reconciliation_required` to obtain readable counts. Inaccessible hazards add no room, actor or content fields. Room summaries remain scoped to readable rows.

Facts and conflict siblings include `value_raw_json` alongside `value_json`. Display this string directly as text to preserve integer digits. It represents the stored JSON value and does not preserve original input whitespace. The canonical write protocol still requires decimal strings for numbers outside its safe range. Select siblings by conflict ID.

## Stream and errors

Use fetch with an Authorization header and a streaming UTF-8 decoder. A synthetic frame follows.

```text
id: 42
event: invalidate
data: {"recovery_incarnation":"demo-incarnation-A","head_seq":"42","work_revision":"8","recovery_interlock":false,"domains":["overview","rooms","work","facts","events"],"room_ids":["demo:studio:paint"]}

```

A blank line dispatches a frame. Ignore comments, join data lines with newlines and retain the last event ID for reconnect. The header takes precedence over after_seq. IDs are head sequences and can repeat. The server polls metadata roughly every two seconds, coalesces changes and invalidates on reconnect even for an unchanged head. This is not a replay log. Refresh overview and affected domains, dropping inaccessible rooms. Fetch content only for the selected room. Domains may also include peers, activity, approvals, patches, health and recovery.

Overview, work pages and invalidations carry a decimal string `work_revision`. Compare it within one recovery incarnation. Interlock transitions invalidate recovery and work even at the same revision. Lease and decision changes can advance it without moving the head. Expiry alone can change hazard counts without moving either counter. Honor the work domain in both cases.

Clear sensitive views on disconnect and show the last successful sync while reconnecting. Rotation closes existing streams. A new request with the old token returns 401. On 401, 403 or 410 discard the tab credential, clear rendered data and stop retries.

Errors carry code and message, for example `{"code":"room_held","message":"Room held. Check HOLD before retrying."}`.

| Code | Typical HTTP status | Response |
|---|---|---|
| room_held | 409 | Check effective HOLD. Never release it automatically. |
| conflict_changed | 409 | Refresh siblings and require a new selection. |
| flow_denied | 403 | Respect the flow restriction. Request approval for a specific outcome. |
| access_denied | 401, 403, 410 | Clear rendered data, credentials and pending reads. Check authorization, origin, expiry and CSRF. |
| bad_request | 400 or extractor 4xx | Correct parameters, body or media type. |
| unavailable | 503 | Check the hub and retry reads with backoff. |

The embedded dashboard clears its session and displayed data on any 401, 403 or 410. Stream disconnects may require a new authenticated request to discover expiry.

## Synthetic design fixtures

These are abbreviated response examples, with no production data. The room has one retained inbox row and no active jobs.

```json
{
  "workspace_id":"demo","recovery_incarnation":"demo-incarnation-A",
  "head_seq":"42","archive_anchor_seq":"10","coordinator_epoch":"3","policy_revision":"7",
  "global_hold":false,"alerts":[],"peer_summary":{"active":2,"healthy":2},
  "peers":[{"id":"T0","label":"Orchid","state":"idle","seq":"42"},{"id":"T1","label":"Sketch","state":"running","seq":"41"}],
  "rooms":[{"id":"demo:studio:paint","channel_kind":"topic","room_label":"Palette lab","member_count":2,"seq":"42","conflicts":0,"held":false,"room_hold":false}],
  "execution_counts":{"inbox_messages":1,"work_items":0,"execution_intents":0,"pending_approvals":0,"staged_patches":0,"uncertain_effects":0,"reconciliation_required":0,"inaccessible_uncertain_effects":0,"inaccessible_reconciliation_required":0}
}
```

```json
{
  "room_id":"demo:studio:paint","recovery_incarnation":"demo-incarnation-A",
  "seq":"42","policy_version":"2","next_after_key":null,"incomplete":false,"oversized":[],
  "facts":[{"fact_key":"palette","value_json":{"accent":"violet"},"value_raw_json":"{\"accent\":\"violet\"}","version":"2","status":"active","updated_by_peer":"T1","updated_by_seq":"41","pinned":true,"conflict_set":[]}]
}
```

```json
{
  "room_id":"demo:studio:paint","recovery_incarnation":"demo-incarnation-A",
  "through_seq":"42","next_after_seq":null,"gap_through_seq":null,"oversized":[],
  "events":[{"seq":"42","peer":"T1","room":"demo:studio:paint","kind":"user_input","data":{"payload":{"text":"Review the violet theme."}}}]
}
```

## Information flow and provenance

Overview, directory and HOLD status use metadata. Reading room facts, events or authorized journal prose can charge the operator session for the returned content. Clearing browser state does not erase durable read restrictions.

For MCP ctxbus_poll, v0.9.4 hubs accept Search with after and limit only. The hub charges the authorized page before the adapter filters by query or correlation_id. Even an empty match set can therefore affect subsequent writes. Filtered results are never ackable. Adding filters to that request would break strict older decoders. Narrower tracking requires a negotiated server-side filter that runs before content leaves the hub.

Causal replies and declared citations are tracked precisely through their explicit references. Undeclared model synthesis, implicit influence and completeness of a model's citations are outside pre-1.0 guarantees. Treat model text as untrusted display content.
