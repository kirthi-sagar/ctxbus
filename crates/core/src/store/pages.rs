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
        let tx = Transaction::new_unchecked(&self.db, TransactionBehavior::Immediate)?;
        let (acl, seq, floor, revision) = blackboard::snapshot_scope(&tx, id, room)?;
        let mut facts = Vec::new();
        let mut oversized = Vec::new();
        let mut used = 0;
        let mut last = None;
        let mut next = None;
        const MAX_ROWS: usize = 512;
        const BUDGET: usize = PAGE_BYTES - 1024;
        {
            let mut query = tx.prepare_cached(
                "SELECT * FROM shared_blackboard WHERE workspace_id=?1 AND room_id=?2
                 AND fact_key>?3 AND updated_by_seq>?4 AND visibility_tier>=?5
                 AND (status='conflicted' OR (NOT ?6 AND status='active'))
                 ORDER BY fact_key LIMIT ?7",
            )?;
            let mut rows = query.query(params![
                room.workspace().as_str(),
                room.canonical(),
                after.unwrap_or_default(),
                floor,
                acl.tier as u8,
                conflicts,
                MAX_ROWS + 1
            ])?;
            while let Some(row) = rows.next()? {
                if facts.len() + oversized.len() == MAX_ROWS {
                    next = last;
                    break;
                }
                let key = FactKey::new(&row.get::<_, String>("fact_key")?)?;
                let fact = blackboard::decode_row(row, room, &key)?;
                let bytes = json(&fact)?.len() + 1;
                let marker = (bytes > BUDGET)
                    .then(|| object!({"fact_key":key,"bytes":bytes,"error":"item_too_large"}));
                let cost = match &marker {
                    Some(v) => json(v)?.len() + 1,
                    None => bytes,
                };
                if used + cost > BUDGET {
                    next = last;
                    break;
                }
                if let Some(marker) = marker {
                    oversized.push(marker)
                } else {
                    facts.push(fact)
                }
                used += cost;
                last = Some(key);
            }
        }
        self.finish_facts(tx, id, room, facts.iter())?;
        Ok(
            object!({"room_id":room,"seq":seq,"policy_version":revision,"facts":facts,"oversized":oversized,"next_after_key":next}),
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
        let mut oversized = vec![];
        let (page, tier, floor, revision) = self.events_with_scope(
            &p.peer_id,
            room,
            after.max(anchor),
            limit.min(512),
            Some(&mut oversized),
        )?;
        let through = page.through_seq;
        let events = page.events;
        let receipt = if issue && through >= after && through <= self.head()? {
            self.page_receipt(a, room, after, through, (tier, floor))?
        } else {
            None
        };
        let budget = Budget::read(&self.db, &room.canonical())?;
        Ok(
            object!({"policy_version":revision,"ackable":receipt.is_some(),"page_receipt":receipt,"claimable_work_count":work::claimable_count(&self.db,p,a,Some(room))?,"through_seq":through,"next_after_seq":(through<head).then_some(through),"gap_through_seq":gap,"snapshot_required":gap.is_some(),"oversized":oversized,"events":events,"budget_exhausted":budget.exhausted(),"budget":budget,"cancellation_requested":work::cancellations(&self.db,p,Some(room),a,false)?}),
        )
    }
}
