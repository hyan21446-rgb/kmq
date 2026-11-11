//! Raft quorum for the controller metadata log.
//!
//! A single voter becomes leader immediately. A larger voter set elects a
//! leader, replicates entries, and commits on a majority.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};

use xkafka_protocol::{RaftEntry, RaftMessage, RaftResponse};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HardState {
    pub term: i32,
    pub voted_for: Option<i32>,
    pub commit_index: i64,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub id: i32,
    pub voters: Vec<i32>,
    pub election_timeout: u32,
    pub heartbeat_timeout: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Envelope {
    Request(RaftMessage),
    Response(RaftResponse),
}

#[derive(Debug)]
pub struct Ready {
    pub messages: Vec<(i32, Envelope)>,
    pub hard_state: Option<HardState>,
    pub appended: Vec<(i64, RaftEntry)>,
    pub truncated_from: Option<i64>,
    pub committed: Vec<(i64, RaftEntry)>,
    /// A follower installed a leader snapshot: (last_index, last_term, data).
    /// The host applies the state machine part and persists the log geometry.
    pub installed_snapshot: Option<(i64, i32, Vec<u8>)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

pub struct Raft {
    id: i32,
    voters: Vec<i32>,
    role: Role,
    term: i32,
    voted_for: Option<i32>,
    log: Vec<RaftEntry>,
    /// Raft index of `log[0] - 1`, i.e. the snapshot point entries before the
    /// physical log were compacted into. -1 means no compaction: `log[0]`
    /// holds Raft index 0.
    base_index: i64,
    /// Term of the entry at `base_index` (the snapshot's last included term).
    base_term: i32,
    commit_index: i64,
    applied_cursor: i64,
    election_elapsed: u32,
    /// Number of election-timeout redraws so far. Feeds the jitter so two
    /// resets in the same microsecond still draw different timeouts.
    jitter_calls: u32,
    election_timeout: u32,
    election_limit: u32,
    heartbeat_elapsed: u32,
    heartbeat_timeout: u32,
    next_index: BTreeMap<i32, i64>,
    match_index: BTreeMap<i32, i64>,
    /// Monotonic tick counter and the tick of the last message from each voter.
    clock: u64,
    last_seen: BTreeMap<i32, u64>,
    votes: BTreeSet<i32>,
    leader_id: Option<i32>,
    messages: Vec<(i32, Envelope)>,
    appended: Vec<(i64, RaftEntry)>,
    truncated_from: Option<i64>,
    hard_dirty: bool,
    /// A snapshot installed this round, waiting to be surfaced in Ready.
    installed: Option<(i64, i32, Vec<u8>)>,
}

impl Raft {
    pub fn restore(config: Config, hard: HardState, log: Vec<RaftEntry>) -> Self {
        Self::restore_with_base(config, hard, log, -1, 0)
    }

    /// Restores with a compaction base: entries before `base_index` live in a
    /// snapshot on disk; the physical log resumes at `base_index + 1`.
    pub fn restore_with_base(
        config: Config,
        hard: HardState,
        log: Vec<RaftEntry>,
        base_index: i64,
        base_term: i32,
    ) -> Self {
        let last = base_index + log.len() as i64;
        let commit = if log.is_empty() {
            // No physical entries: commit cannot be proven past the base
            // unless hard state says so; trust the snapshot point itself.
            hard.commit_index.min(base_index)
        } else {
            hard.commit_index.min(last)
        };
        let mut raft = Self {
            id: config.id,
            voters: config.voters,
            role: Role::Follower,
            term: hard.term,
            voted_for: hard.voted_for,
            log,
            base_index,
            base_term,
            installed: None,
            commit_index: commit,
            applied_cursor: commit,
            election_elapsed: 0,
            jitter_calls: 0,
            election_timeout: config.election_timeout.max(1),
            election_limit: 0,
            heartbeat_elapsed: 0,
            heartbeat_timeout: config.heartbeat_timeout.max(1),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            clock: 0,
            last_seen: BTreeMap::new(),
            votes: BTreeSet::new(),
            leader_id: None,
            messages: Vec::new(),
            appended: Vec::new(),
            truncated_from: None,
            hard_dirty: false,
        };
        raft.randomize_election();
        raft
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn term(&self) -> i32 {
        self.term
    }

    pub fn leader_id(&self) -> Option<i32> {
        self.leader_id
    }

    pub fn commit_index(&self) -> i64 {
        self.commit_index
    }

    pub fn last_index(&self) -> i64 {
        self.base_index + self.log.len() as i64
    }

    pub fn base_index(&self) -> i64 {
        self.base_index
    }

    /// Physical slot for a Raft index, or None when it was compacted away.
    fn pos(&self, index: i64) -> Option<usize> {
        let offset = index - self.base_index - 1;
        if offset < 0 || offset as usize >= self.log.len() {
            None
        } else {
            Some(offset as usize)
        }
    }

    /// Drops entries up to `index` (inclusive) from the physical log; the
    /// caller guarantees the state machine has a snapshot through `index`.
    /// Returns a Ready carrying the truncation signal, or None when the
    /// compaction is a no-op (not committed yet, or already compacted).
    pub fn compact_to(&mut self, index: i64) -> Option<Ready> {
        if index > self.commit_index || index <= self.base_index {
            return None;
        }
        let term = self.term_at(index)?;
        let drop = (index - self.base_index) as usize;
        if drop <= self.log.len() {
            self.log.drain(0..drop);
        } else {
            self.log.clear();
        }
        self.base_index = index;
        self.base_term = term;
        self.truncated_from = Some(0);
        Some(self.take_ready())
    }

    pub fn base_term(&self) -> i32 {
        self.base_term
    }

    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    pub fn tick(&mut self) -> Ready {
        self.clock += 1;
        if self.role == Role::Leader {
            self.heartbeat_elapsed += 1;
            if self.heartbeat_elapsed >= self.heartbeat_timeout {
                self.heartbeat_elapsed = 0;
                self.broadcast();
            }
        } else {
            self.election_elapsed += 1;
            if self.election_elapsed >= self.election_limit {
                self.start_election();
            }
        }
        self.take_ready()
    }

    /// Voters that have not answered for more than `ticks` ticks. Only a leader
    /// tracks this; followers have no peer liveness of their own.
    pub fn stale_voters(&self, ticks: u64) -> Vec<i32> {
        if self.role != Role::Leader {
            return Vec::new();
        }
        self.voters
            .iter()
            .copied()
            .filter(|id| *id != self.id)
            .filter(|id| self.clock.saturating_sub(self.last_seen.get(id).copied().unwrap_or(0)) > ticks)
            .collect()
    }

    pub fn propose(&mut self, data: Vec<u8>) -> Result<Ready, NotLeader> {
        if self.role != Role::Leader {
            return Err(NotLeader);
        }
        self.append_local(RaftEntry { term: self.term, data });
        self.broadcast();
        self.maybe_commit();
        Ok(self.take_ready())
    }

    pub fn step(&mut self, from: i32, envelope: Envelope) -> Ready {
        if from != self.id {
            self.last_seen.insert(from, self.clock);
        }
        match envelope {
            Envelope::Request(RaftMessage::Vote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            }) => {
                let granted = self.grant_vote(term, candidate_id, last_log_index, last_log_term);
                self.messages.push((
                    candidate_id,
                    Envelope::Response(RaftResponse::Vote {
                        term: self.term,
                        voter_id: self.id,
                        granted,
                    }),
                ));
            }
            Envelope::Request(RaftMessage::Append {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            }) => {
                let (success, match_index) = self.accept_append(
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                );
                self.messages.push((
                    leader_id,
                    Envelope::Response(RaftResponse::Append {
                        term: self.term,
                        follower_id: self.id,
                        success,
                        match_index,
                    }),
                ));
            }
            Envelope::Request(RaftMessage::Snapshot {
                term,
                leader_id,
                last_index,
                last_term,
                data,
            }) => {
                // Stale-term snapshots are refused like stale appends.
                if term >= self.term {
                    if term > self.term || self.role != Role::Follower {
                        self.become_follower(term, Some(leader_id));
                    } else {
                        self.leader_id = Some(leader_id);
                    }
                    self.election_elapsed = 0;
                    if last_index > self.base_index || last_index > self.commit_index {
                        self.install_snapshot(leader_id, last_index, last_term, data);
                    }
                    self.messages.push((
                        leader_id,
                        Envelope::Response(RaftResponse::Append {
                            term: self.term,
                            follower_id: self.id,
                            success: true,
                            match_index: self.last_index(),
                        }),
                    ));
                } else {
                    self.messages.push((
                        leader_id,
                        Envelope::Response(RaftResponse::Append {
                            term: self.term,
                            follower_id: self.id,
                            success: false,
                            match_index: -1,
                        }),
                    ));
                }
            }
            Envelope::Response(RaftResponse::Vote { term, granted, .. }) => {
                if term > self.term {
                    self.become_follower(term, None);
                } else if self.role == Role::Candidate && term == self.term && granted {
                    self.votes.insert(from);
                    if self.votes.len() >= self.majority() {
                        self.become_leader();
                    }
                }
            }
            Envelope::Response(RaftResponse::Append {
                term,
                success,
                match_index,
                ..
            }) => {
                if term > self.term {
                    self.become_follower(term, None);
                } else if self.role == Role::Leader && term == self.term {
                    if success {
                        let prev = self.match_index.get(&from).copied().unwrap_or(-1);
                        if match_index > prev {
                            self.match_index.insert(from, match_index);
                            self.next_index.insert(from, match_index + 1);
                        }
                        self.maybe_commit();
                    } else {
                        let next = self.next_index.get(&from).copied().unwrap_or(0);
                        self.next_index.insert(from, (next - 1).max(0));
                        self.send_append(from);
                    }
                }
            }
        }
        self.take_ready()
    }

    fn start_election(&mut self) {
        self.term += 1;
        self.role = Role::Candidate;
        self.voted_for = Some(self.id);
        self.leader_id = None;
        self.votes.clear();
        self.votes.insert(self.id);
        self.randomize_election();
        self.hard_dirty = true;
        if self.voters.len() == 1 {
            self.become_leader();
            return;
        }
        let last_index = self.last_index();
        let last_term = self.term_at(last_index).unwrap_or(0);
        for peer in self.peers() {
            self.messages.push((
                peer,
                Envelope::Request(RaftMessage::Vote {
                    term: self.term,
                    candidate_id: self.id,
                    last_log_index: last_index,
                    last_log_term: last_term,
                }),
            ));
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.leader_id = Some(self.id);
        self.heartbeat_elapsed = 0;
        for peer in self.peers() {
            self.next_index.insert(peer, self.last_index() + 1);
            self.match_index.insert(peer, -1);
            // Liveness is measured from the moment this node took over; peers
            // inherited from the previous term must not look dead instantly.
            self.last_seen.insert(peer, self.clock);
        }
        self.append_local(RaftEntry {
            term: self.term,
            data: Vec::new(),
        });
        self.broadcast();
        self.maybe_commit();
    }

    fn become_follower(&mut self, term: i32, leader: Option<i32>) {
        // A term bump means another node just ran an election; redraw this
        // node's own timeout so the next round does not reuse the point that
        // (possibly) just caused a split vote. Heartbeat-driven resets (same
        // term) keep the existing limit, per the Raft paper.
        let promoted = term > self.term;
        self.term = term;
        self.role = Role::Follower;
        self.voted_for = None;
        self.leader_id = leader;
        self.votes.clear();
        if promoted {
            self.randomize_election();
        } else {
            self.election_elapsed = 0;
        }
        self.hard_dirty = true;
    }

    fn grant_vote(&mut self, term: i32, candidate: i32, last_index: i64, last_term: i32) -> bool {
        if term < self.term {
            return false;
        }
        if term > self.term {
            self.become_follower(term, None);
        }
        let up_to_date = last_term > self.last_term()
            || (last_term == self.last_term() && last_index >= self.last_index());
        let free = self.voted_for.is_none() || self.voted_for == Some(candidate);
        if up_to_date && free {
            self.voted_for = Some(candidate);
            self.election_elapsed = 0;
            self.hard_dirty = true;
            true
        } else {
            false
        }
    }

    fn accept_append(
        &mut self,
        term: i32,
        leader_id: i32,
        prev_index: i64,
        prev_term: i32,
        entries: Vec<RaftEntry>,
        leader_commit: i64,
    ) -> (bool, i64) {
        if term < self.term {
            return (false, -1);
        }
        if term > self.term || self.role != Role::Follower {
            self.become_follower(term, Some(leader_id));
        } else {
            self.leader_id = Some(leader_id);
        }
        self.election_elapsed = 0;
        if prev_index >= 0 {
            match self.term_at(prev_index) {
                Some(found) if found == prev_term => {}
                _ => return (false, -1),
            }
        } else if prev_term != 0 {
            return (false, -1);
        }
        let mut index = prev_index + 1;
        for entry in entries {
            if let Some(existing) = self.pos(index).map(|slot| &self.log[slot]) {
                if existing.term != entry.term {
                    self.truncate_from(index);
                    self.append_local(entry);
                }
            } else if index == self.last_index() + 1 {
                self.append_local(entry);
            } else {
                return (false, -1);
            }
            index += 1;
        }
        if leader_commit > self.commit_index {
            let commit = leader_commit.min(self.last_index());
            if commit != self.commit_index {
                self.commit_index = commit;
                self.hard_dirty = true;
            }
        }
        (true, self.last_index())
    }

    fn append_local(&mut self, entry: RaftEntry) {
        let index = self.last_index() + 1;
        self.appended.push((index, entry.clone()));
        self.log.push(entry);
    }

    fn truncate_from(&mut self, index: i64) {
        let Some(slot) = self.pos(index) else {
            return;
        };
        self.log.truncate(slot);
        if self.truncated_from.is_none() || index < self.truncated_from.unwrap() {
            self.truncated_from = Some(index);
        }
        self.appended.retain(|(idx, _)| *idx < index);
        if self.commit_index >= index {
            self.commit_index = index - 1;
            self.hard_dirty = true;
        }
    }

    fn broadcast(&mut self) {
        for peer in self.peers() {
            self.send_append(peer);
        }
    }

    fn send_append(&mut self, peer: i32) {
        let next = self.next_index.get(&peer).copied().unwrap_or(self.last_index() + 1);
        // The follower needs entries the snapshot already folded: serve the
        // snapshot instead. `data` is back-filled by the host transport (Raft
        // does not own the state machine).
        if next <= self.base_index {
            self.messages.push((
                peer,
                Envelope::Request(RaftMessage::Snapshot {
                    term: self.term,
                    leader_id: self.id,
                    last_index: self.base_index,
                    last_term: self.term_at(self.base_index).unwrap_or(0),
                    data: Vec::new(),
                }),
            ));
            self.next_index.insert(peer, self.base_index + 1);
            return;
        }
        let prev = next - 1;
        let prev_term = if prev < 0 { 0 } else { self.term_at(prev).unwrap_or(0) };
        let entries = if self.pos(next).is_some() {
            let from = (next - self.base_index - 1) as usize;
            let to = (self.last_index() - self.base_index - 1) as usize;
            self.log[from..=to].to_vec()
        } else {
            Vec::new()
        };
        self.messages.push((
            peer,
            Envelope::Request(RaftMessage::Append {
                term: self.term,
                leader_id: self.id,
                prev_log_index: prev,
                prev_log_term: prev_term,
                entries,
                leader_commit: self.commit_index,
            }),
        ));
    }

    fn maybe_commit(&mut self) {
        if self.role != Role::Leader || self.voters.is_empty() {
            return;
        }
        let mut matched: Vec<i64> = self
            .voters
            .iter()
            .map(|id| {
                if *id == self.id {
                    self.last_index()
                } else {
                    self.match_index.get(id).copied().unwrap_or(-1)
                }
            })
            .collect();
        matched.sort_unstable();
        let pick = matched.len() - self.majority();
        let candidate = matched[pick];
        if candidate > self.commit_index && self.term_at(candidate) == Some(self.term) {
            self.commit_index = candidate;
            self.hard_dirty = true;
        }
    }

    fn take_ready(&mut self) -> Ready {
        let mut committed = Vec::new();
        let mut index = self.applied_cursor + 1;
        while index <= self.commit_index {
            if let Some(slot) = self.pos(index) {
                committed.push((index, self.log[slot].clone()));
            }
            index += 1;
        }
        if self.commit_index > self.applied_cursor {
            self.applied_cursor = self.commit_index;
        }
        Ready {
            messages: std::mem::take(&mut self.messages),
            hard_state: if self.hard_dirty {
                self.hard_dirty = false;
                Some(HardState {
                    term: self.term,
                    voted_for: self.voted_for,
                    commit_index: self.commit_index,
                })
            } else {
                None
            },
            appended: std::mem::take(&mut self.appended),
            truncated_from: self.truncated_from.take(),
            committed,
            installed_snapshot: self.installed.take(),
        }
    }

    fn randomize_election(&mut self) {
        let base = self.election_timeout.max(1);
        // The jitter must not be a pure function of (id, term): a deterministic
        // hash hands every node a fixed timeout per term, so a split vote can
        // repeat the same near-simultaneous timeouts round after round — the
        // election storm observed under metadata-log load. A per-reset counter
        // guarantees fresh input even when the clock has not ticked between two
        // resets; wall-clock nanos decorrelate nodes that started together.
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.subsec_nanos())
            .unwrap_or(0) as u32;
        self.jitter_calls = self.jitter_calls.wrapping_add(1);
        let mixed = (self.id as u32)
            .wrapping_mul(1664525)
            .wrapping_add((self.term as u32).wrapping_mul(1013904223))
            .wrapping_add(nanos.wrapping_mul(2654435761))
            .wrapping_add(self.jitter_calls.wrapping_mul(0x9e3779b9));
        self.election_limit = base + ((mixed >> 13) % base);
        self.election_elapsed = 0;
    }

    fn peers(&self) -> Vec<i32> {
        self.voters.iter().copied().filter(|id| *id != self.id).collect()
    }

    fn majority(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    fn last_term(&self) -> i32 {
        self.term_at(self.last_index()).unwrap_or(0)
    }

    fn term_at(&self, index: i64) -> Option<i32> {
        if index < 0 {
            Some(0)
        } else if index == self.base_index {
            Some(self.base_term)
        } else {
            self.pos(index).map(|slot| self.log[slot].term)
        }
    }

    /// Installs a leader snapshot on a lagging follower: replaces the log
    /// geometry, jumps commit/applied to the snapshot point, and surfaces the
    /// payload so the host swaps the state machine and persists both files.
    fn install_snapshot(&mut self, leader_id: i32, last_index: i64, last_term: i32, data: Vec<u8>) {
        self.log.clear();
        self.appended.clear();
        self.base_index = last_index;
        self.base_term = last_term;
        self.commit_index = self.commit_index.max(last_index);
        self.applied_cursor = self.commit_index;
        self.truncated_from = Some(0);
        self.hard_dirty = true;
        self.installed = Some((last_index, last_term, data));
        let _ = leader_id;
    }
}

#[derive(Debug)]
pub struct NotLeader;

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: i32, voters: &[i32], timeout: u32) -> Raft {
        Raft::restore(
            Config {
                id,
                voters: voters.to_vec(),
                election_timeout: timeout,
                heartbeat_timeout: 5,
            },
            HardState {
                term: 0,
                voted_for: None,
                commit_index: -1,
            },
            Vec::new(),
        )
    }

    fn deliver(nodes: &mut BTreeMap<i32, Raft>, from: i32, ready: Ready) {
        let mut queue: Vec<(i32, i32, Envelope)> = ready
            .messages
            .into_iter()
            .map(|(to, envelope)| (from, to, envelope))
            .collect();
        let mut guard = 0;
        while let Some((from, to, envelope)) = queue.pop() {
            guard += 1;
            assert!(guard < 1000, "raft message loop");
            let ready = nodes.get_mut(&to).expect("peer").step(from, envelope);
            for (next_to, next) in ready.messages {
                queue.push((to, next_to, next));
            }
        }
    }

    #[test]
    fn compacted_leader_serves_a_snapshot_to_a_lagging_follower() {
        let voters = [1, 2, 3];
        let mut nodes = BTreeMap::from([
            (1, node(1, &voters, 1)),
            (2, node(2, &voters, 10)),
            (3, node(3, &voters, 10)),
        ]);
        let first = nodes.get_mut(&1).unwrap().tick();
        deliver(&mut nodes, 1, first);
        for _ in 0..10 {
            let ready = nodes.get_mut(&1).unwrap().propose(b"meta".to_vec()).unwrap();
            deliver(&mut nodes, 1, ready);
        }
        // Ten proposals plus the election no-op the leader writes to pin its
        // term: indexes 0..=10.
        assert_eq!(nodes.get(&1).unwrap().last_index(), 10);

        // Compact the leader through index 8: the physical log shrinks but
        // the Raft geometry (last_index, commit) stays identical.
        let ready = nodes.get_mut(&1).unwrap().compact_to(8).expect("compact");
        assert!(ready.truncated_from.is_some());
        assert_eq!(nodes.get(&1).unwrap().last_index(), 10);
        assert_eq!(nodes.get(&1).unwrap().base_index(), 8);

        // A follower that never synced (fresh restart, empty log) probes past
        // the compaction point: it must receive a snapshot install instead of
        // an endless mismatch loop, and catch up to the leader.
        nodes.insert(3, node(3, &voters, 10));
        for _ in 0..12 {
            // One heartbeat walks next_index down through the mismatch probes
            // to the snapshot in a single message chain; the *next* heartbeat
            // ships the tail entries past the compaction point.
            let ready = nodes.get_mut(&1).unwrap().tick();
            deliver(&mut nodes, 1, ready);
        }
        assert_eq!(nodes.get(&3).unwrap().last_index(), 10, "snapshot install catches the follower up");
        assert_eq!(nodes.get(&3).unwrap().commit_index(), 10);
        assert_eq!(nodes.get(&3).unwrap().base_index(), 8);

        // Replication continues normally past the compaction point.
        let ready = nodes.get_mut(&1).unwrap().propose(b"tail".to_vec()).unwrap();
        deliver(&mut nodes, 1, ready);
        for _ in 0..6 {
            let ready = nodes.get_mut(&1).unwrap().tick();
            deliver(&mut nodes, 1, ready);
        }
        assert_eq!(nodes.get(&3).unwrap().last_index(), 11);
        assert_eq!(nodes.get(&3).unwrap().commit_index(), 11);
    }

    #[test]
    fn three_nodes_elect_and_commit() {
        let voters = [1, 2, 3];
        let mut nodes = BTreeMap::from([
            (1, node(1, &voters, 1)),
            (2, node(2, &voters, 10)),
            (3, node(3, &voters, 10)),
        ]);
        let first = nodes.get_mut(&1).unwrap().tick();
        assert_eq!(nodes.get(&1).unwrap().role(), Role::Candidate);
        deliver(&mut nodes, 1, first);
        assert_eq!(nodes.get(&1).unwrap().role(), Role::Leader);
        let proposed = nodes.get_mut(&1).unwrap().propose(b"topic".to_vec()).unwrap();
        deliver(&mut nodes, 1, proposed);
        for id in [1, 2, 3] {
            let data: Vec<_> = nodes.get(&id).unwrap().log.iter().map(|entry| entry.data.clone()).collect();
            assert!(data.iter().any(|data| data == b"topic"), "node {id} missing entry");
        }
        assert!(nodes.get(&1).unwrap().commit_index() >= 1);
    }

    #[test]
    fn leader_reports_silent_voters_as_stale() {
        let voters = [1, 2, 3];
        let mut nodes = BTreeMap::from([
            (1, node(1, &voters, 1)),
            (2, node(2, &voters, 10)),
            (3, node(3, &voters, 10)),
        ]);
        let first = nodes.get_mut(&1).unwrap().tick();
        deliver(&mut nodes, 1, first);
        assert!(nodes.get(&1).unwrap().is_leader());
        assert!(nodes.get(&1).unwrap().stale_voters(3).is_empty(), "a fresh leader has no stale peers");
        assert!(nodes.get(&2).unwrap().stale_voters(3).is_empty(), "followers do not track liveness");

        // Heartbeats are dropped: nobody answers, so both peers age out.
        for _ in 0..5 {
            nodes.get_mut(&1).unwrap().tick();
        }
        assert_eq!(nodes.get(&1).unwrap().stale_voters(3), vec![2, 3]);

        // One answer clears exactly one peer.
        let term = nodes.get(&1).unwrap().term();
        nodes.get_mut(&1).unwrap().step(
            2,
            Envelope::Response(RaftResponse::Append {
                term,
                follower_id: 2,
                success: false,
                match_index: -1,
            }),
        );
        assert_eq!(nodes.get(&1).unwrap().stale_voters(3), vec![3]);
    }

    #[test]
    fn sole_voter_commits_locally() {
        let mut raft = node(1, &[1], 1);
        let ready = raft.tick();
        assert!(raft.is_leader());
        assert!(ready.committed.iter().any(|(_, entry)| entry.data.is_empty()));
        let ready = raft.propose(b"create".to_vec()).unwrap();
        assert!(ready.committed.iter().any(|(_, entry)| entry.data == b"create"));
        assert!(ready.messages.is_empty());
    }

    /// The election timeout must be redrawn with fresh entropy on every reset.
    /// A jitter derived only from (id, term) hands each node a fixed timeout per
    /// term, so nodes whose hashed timeouts land close together split votes
    /// round after round — the election storm seen while creating 128
    /// partitions. 32 redraws at the same (id, term) must yield several
    /// distinct points; the deterministic hash produced exactly one.
    #[test]
    fn election_jitter_redraws_on_every_reset() {
        let mut raft = node(2, &[1, 2, 3], 8);
        let mut distinct = std::collections::BTreeSet::new();
        for _ in 0..32 {
            raft.randomize_election();
            assert!(
                raft.election_limit >= 8 && raft.election_limit < 16,
                "timeout must stay in [base, 2*base), got {}",
                raft.election_limit
            );
            distinct.insert(raft.election_limit);
        }
        assert!(
            distinct.len() >= 4,
            "jitter must vary between resets, saw only {distinct:?}"
        );
    }

    /// A term promotion redraws the timeout (another node just ran an
    /// election); a same-term heartbeat reset keeps the drawn point.
    #[test]
    fn term_promotion_redraws_the_election_timeout() {
        let mut raft = node(2, &[1, 2, 3], 8);
        raft.randomize_election();
        let initial = raft.election_limit;
        let mut changed = false;
        for _ in 0..16 {
            raft.become_follower(raft.term + 1, None);
            if raft.election_limit != initial {
                changed = true;
                break;
            }
        }
        assert!(changed, "a term promotion must redraw the timeout");
        let drawn = raft.election_limit;
        raft.become_follower(raft.term, Some(1));
        assert_eq!(
            raft.election_limit, drawn,
            "a same-term heartbeat reset keeps the drawn timeout"
        );
    }

    /// Two voters started with the *same* election timeout point expire on the
    /// same tick: both become candidates for the same term and reject each
    /// other — a textbook split vote. The timeout redraw after each failed
    /// round must break the tie within a few rounds. With the old deterministic
    /// (id, term) jitter the redrawn points were fixed, so the tie could repeat
    /// with the same shape.
    #[test]
    fn simultaneous_split_vote_converges_in_bounded_rounds() {
        let voters = [1, 2];
        let mut nodes = BTreeMap::from([(1, node(1, &voters, 8)), (2, node(2, &voters, 8))]);
        for raft in nodes.values_mut() {
            raft.randomize_election();
            raft.election_limit = 5;
            raft.election_elapsed = 0;
        }
        for _ in 0..80 {
            let outboxes: Vec<(i32, Ready)> =
                nodes.iter_mut().map(|(&id, raft)| (id, raft.tick())).collect();
            for (id, ready) in outboxes {
                deliver(&mut nodes, id, ready);
            }
            if nodes.values().filter(|raft| raft.is_leader()).count() == 1 {
                return;
            }
        }
        let terms: Vec<i32> = nodes.values().map(|raft| raft.term()).collect();
        panic!("a simultaneous split vote never converged; terms={terms:?}");
    }
}

