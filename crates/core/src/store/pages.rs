use super::*;

// Leave space for the transport frame, cursors, SSE and MCP's textual copy.
pub const PAGE_BYTES: usize = 320 * 1024;

// Reserve space for the enclosing object, cursor and array delimiters.
pub(super) fn fits(used: &mut usize, row: &Value) -> Result<bool> {
    let size = json(row)?.len() + 1;
    if size > PAGE_BYTES - 256 {
        return Err(Error::Invalid("oversized page row"));
    }
    *used += size;
    Ok(*used <= PAGE_BYTES - 256)
}
impl Store {
    pub fn snapshot_page(
        &mut self,
        id: &PeerId,
        room: &RoomId,
        conflicts: bool,
        after: Option<&str>,
    ) -> Result<Value> {
        let (snap, revision) = self.snapshot_with_policy(id, room)?;
        let mut used = 0;
        let mut facts = Vec::new();
        let mut oversized = Vec::new();
        let mut last = None;
        let mut next = None;
        for (k, v) in snap.facts.iter() {
            if after.is_some_and(|s| k.as_str() <= s)
                || (conflicts && v.status != FactStatus::Conflicted)
            {
                continue;
            }
            let bytes = json(v.as_ref())?.len() + 1;
            let cost = if bytes > PAGE_BYTES {
                k.as_str().len() + 96
            } else {
                bytes
            };
            if used + cost > PAGE_BYTES {
                next = last;
                break;
            }
            if bytes > PAGE_BYTES {
                oversized.push(object!({"fact_key":k,"bytes":bytes,"error":"item_too_large"}));
            } else {
                facts.push(v.as_ref());
            }
            last = Some(k.as_str());
            used += cost;
        }
        Ok(
            object!({"room_id":room,"seq":snap.seq,"policy_version":revision,"facts":facts,"oversized":oversized,"next_after_key":next}),
        )
    }

    pub(super) fn history_page(
        &mut self,
        p: &Principal,
        a: &CommitAuthority,
        room: &RoomId,
        after: Seq,
        limit: usize,
        issue: bool,
    ) -> Result<Value> {
        let anchor = self.archive_anchor()?.seq;
        let gap = (after < anchor).then_some(anchor);
        if gap.is_some() {
            self.verified_boundary()?;
        }
        let head = self.room_head(room)?;
        let (page, tier, floor) =
            self.events_with_scope(&p.peer_id, room, after.max(anchor), limit.min(512))?;
        let mut events = vec![];
        let mut oversized = vec![];
        let mut through = after.max(anchor);
        let mut used = 0;
        let mut full = false;
        for event in page.events {
            let bytes = json(&event)?.len() + 1;
            let cost = if bytes > PAGE_BYTES { 128 } else { bytes };
            if used + cost > PAGE_BYTES {
                full = true;
                break;
            }
            through = event.seq;
            if bytes > PAGE_BYTES {
                oversized.push(object!({"seq":event.seq,"bytes":bytes,"error":"item_too_large"}));
            } else {
                events.push(event);
            }
            used += cost;
        }
        if !full {
            through = page.through_seq;
        }
        let receipt = if issue && through >= after && through <= self.head()? {
            Some(self.page_receipt(a, room, after, through, (tier, floor))?)
        } else {
            None
        };
        let budget = Budget::read(&self.db, &room.canonical())?;
        Ok(
            object!({"ackable":receipt.is_some(),"page_receipt":receipt,"claimable_work_count":work::claimable_count(&self.db,p,a,Some(room))?,"through_seq":through,"next_after_seq":(through<head).then_some(through),"gap_through_seq":gap,"snapshot_required":gap.is_some(),"oversized":oversized,"events":events,"budget_exhausted":budget.exhausted(),"budget":budget,"cancellation_requested":work::cancellations(&self.db,p,Some(room),a,false)?}),
        )
    }
}
