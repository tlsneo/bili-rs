use super::*;

impl FoldView<'_> {
    // Rust unfolds originals on the next turn. Before that turn only their stored refs
    // are available; afterwards the projected order (not ref arithmetic) is authoritative.
    pub(super) fn refold(&self, start: Boundary, end: Boundary) -> Result<Vec<usize>, String> {
        if self.restored.is_empty() {
            return Ok(Vec::new());
        }
        let bounds = |b| match b {
            Boundary::Message(r) => self.state.refs.raw_of(r).map(|_| (r, r)),
            Boundary::Block(id) => {
                let block = self.state.block(id).filter(|b| b.restored_inline)?;
                self.state.refs.coverage_bounds(&block.effective)
            }
        };
        let (Some((a, b)), Some((c, d))) = (bounds(start), bounds(end)) else {
            return Ok(Vec::new());
        };
        let (lo, hi) = (a.min(c), b.max(d));
        let pos = |r| self.position(Boundary::Message(r)).ok();
        let visible = pos(lo).zip(pos(hi)).map(|(a, z)| a.min(z)..=a.max(z));
        if visible.is_none()
            && [lo, hi].into_iter().any(|r| {
                pos(r).is_none()
                    && self
                        .state
                        .refs
                        .raw_of(r)
                        .is_none_or(|id| !self.restored.contains(id) && !self.state.is_covered(id))
            })
        {
            // Stale branch refs are not evidence of a hidden restoration.
            return Ok(Vec::new());
        }
        let inside = |id: &MessageId| match &visible {
            Some(span) => self.raw.get(id).is_some_and(|i| span.contains(i)),
            None => self
                .state
                .refs
                .ref_of(id)
                .is_some_and(|r| (lo..=hi).contains(&r)),
        };
        let mut targets = Vec::new();
        for (i, block) in self.state.blocks.iter().enumerate() {
            if block.restored_inline && block.effective.iter().any(&inside) {
                targets.push(i);
            }
        }
        if targets.is_empty() {
            return Ok(targets);
        }
        for &i in &targets {
            let block = &self.state.blocks[i];
            if block.effective.iter().any(|id| self.is_protected(id)) {
                return Err(format!("{} contains protected messages", block.id));
            }
            if !block.effective.iter().all(&inside) {
                return Err(format!(
                    "partially covered {}; use the whole restored span",
                    block.id
                ));
            }
        }
        // Only new work that survives the same protection and pair checks is fresh input.
        if visible.is_some() {
            let projected = self
                .project(Boundary::Message(lo), Boundary::Message(hi))
                .map_err(|(_, detail)| detail)?;
            let direct: HashSet<_> = projected.direct.iter().collect();
            if targets
                .iter()
                .flat_map(|&i| &self.state.blocks[i].effective)
                .any(|id| !direct.contains(id))
            {
                return Err("restored span contains protected or withdrawn messages".into());
            }
            if direct.iter().any(|id| !self.restored.contains(*id)) {
                return Ok(Vec::new());
            }
        } else if self.raw.iter().any(|(id, &i)| {
            self.foldable[i] && !self.is_protected(id) && !self.restored.contains(*id) && inside(id)
        }) {
            return Ok(Vec::new());
        }
        for block in self.state.active_blocks() {
            let in_span = match &visible {
                Some(span) => self
                    .summaries
                    .get(&block.id)
                    .or_else(|| self.anchors.get(&block.id))
                    .is_some_and(|i| span.contains(i)),
                None => block.effective.iter().any(&inside),
            };
            if in_span {
                return Err(format!("blocked by {} (not restored)", block.id));
            }
        }
        Ok(targets)
    }
}

// #5620: imported summaries can contain the only handles for recovering media.
pub(super) fn summary(old: &str, new: &str) -> String {
    const MARKER: &str = "MEDIA REFS (verbatim re-access handles — preserve when distilling):";
    let mut lines = old.lines();
    if !lines.any(|line| line.trim() == MARKER) {
        return new.to_owned();
    }
    let handles: Vec<_> = lines.take_while(|line| line.starts_with("- ")).collect();
    if handles.is_empty() {
        return new.to_owned();
    }
    let mut lines = new.lines().peekable();
    let mut body: Vec<_> = lines
        .by_ref()
        .take_while(|line| line.trim() != MARKER)
        .collect();
    while lines.next_if(|line| line.starts_with("- ")).is_some() {}
    body.extend(lines);
    let section = format!("{MARKER}\n{}", handles.join("\n"));
    let text = body.join("\n");
    match text.trim_end_matches('\n') {
        "" => section,
        base => format!("{base}\n\n{section}"),
    }
}
