//! Classic consumer-group and transaction coordinator state machines.
//!
//! The broker maps these outcomes onto the Kafka wire protocol and persists
//! offset commits. This crate does not do I/O.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};

pub const NONE: i16 = 0;
pub const ILLEGAL_GENERATION: i16 = 22;
pub const INCONSISTENT_GROUP_PROTOCOL: i16 = 23;
pub const UNKNOWN_MEMBER_ID: i16 = 25;
pub const REBALANCE_IN_PROGRESS: i16 = 27;
pub const INVALID_REQUEST: i16 = 42;
pub const INVALID_PRODUCER_EPOCH: i16 = 47;
pub const INVALID_TXN_STATE: i16 = 48;
pub const CONCURRENT_TRANSACTIONS: i16 = 51;
pub const UNKNOWN_PRODUCER_ID: i16 = 59;
pub const MEMBER_ID_REQUIRED: i16 = 79;
pub const FENCED_INSTANCE_ID: i16 = 82;

const RANGE: &str = "range";
const CONSUMER_PROTOCOL: &str = "consumer";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedOffset {
    pub offset: i64,
    pub epoch: i32,
    pub metadata: String,
}

/// Read-only view of one member for DescribeGroups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberInfo {
    pub member_id: String,
    pub metadata: Vec<u8>,
    pub assignment: Vec<u8>,
}

/// Read-only view of one group for DescribeGroups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedGroupInfo {
    pub state: String,
    pub protocol_type: String,
    pub protocol_data: String,
    pub members: Vec<MemberInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinOutcome {
    pub error: i16,
    pub generation: i32,
    pub protocol_name: String,
    pub leader: String,
    pub member_id: String,
    pub members: Vec<(String, Vec<u8>)>,
    pub pending: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedJoin {
    pub group: String,
    pub member_id: String,
    pub outcome: JoinOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncOutcome {
    pub error: i16,
    pub assignment: Vec<u8>,
    pub pending: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedSync {
    pub member_id: String,
    pub outcome: SyncOutcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GroupState {
    Empty,
    Stable,
    Preparing,
    Completing,
}

struct Member {
    metadata: Vec<u8>,
    session_timeout_ms: u64,
    last_seen_ms: u64,
    /// KIP-345 static identity: joins carrying this id take over the slot
    /// regardless of which dynamic member id they arrive with.
    instance: Option<String>,
}

struct Group {
    state: GroupState,
    generation: i32,
    leader: String,
    members: BTreeMap<String, Member>,
    assignments: BTreeMap<String, Vec<u8>>,
    preparing_since: u64,
    pending_join: BTreeSet<String>,
    /// group.instance.id -> current dynamic member id owning the slot.
    instances: BTreeMap<String, String>,
}

pub struct GroupCoordinator {
    groups: BTreeMap<String, Group>,
    offsets: BTreeMap<(String, String, i32), CommittedOffset>,
    next_member: u64,
    rebalance_delay_ms: u64,
    node_id: i32,
}

impl GroupCoordinator {
    /// Groups with any tracked state — for metrics only.
    pub fn group_count(&self) -> usize {
        self.groups.len()
    }
}

impl GroupCoordinator {
    pub fn new(node_id: i32, rebalance_delay_ms: u64) -> Self {
        Self {
            groups: BTreeMap::new(),
            offsets: BTreeMap::new(),
            next_member: 1,
            rebalance_delay_ms,
            node_id,
        }
    }

    pub fn join(
        &mut self,
        group_id: &str,
        member_id: &str,
        instance: Option<&str>,
        protocols: &[(String, Vec<u8>)],
        session_timeout_ms: u64,
        now_ms: u64,
    ) -> JoinOutcome {
        if member_id.is_empty() {
            let issued = self.issue_member();
            return JoinOutcome {
                error: MEMBER_ID_REQUIRED,
                generation: -1,
                protocol_name: String::new(),
                leader: String::new(),
                member_id: issued,
                members: Vec::new(),
                pending: false,
            };
        }
        let Some(metadata) = protocols.iter().find(|(name, _)| name == RANGE).map(|(_, m)| m.clone()) else {
            return failed_join(member_id, INCONSISTENT_GROUP_PROTOCOL);
        };
        let timeout = session_timeout_ms.max(1);
        let group = self.groups.entry(group_id.to_string()).or_insert_with(Group::empty);
        // KIP-345 takeover: a static member rejoining with a fresh dynamic id
        // evicts the slot's previous incarnation instead of growing the group.
        // With an unchanged subscription in a stable group the swap happens in
        // place — no rebalance, the assignment carries over to the new id.
        // Either way the old incarnation's next heartbeat is fenced.
        if let Some(instance) = instance {
            if let Some(previous) = group.instances.get(instance).cloned() {
                if previous != member_id {
                    let old_meta = group.members.get(&previous).map(|member| member.metadata.clone());
                    let old_assignment = group.assignments.get(&previous).cloned();
                    let old_timeout = group.members.get(&previous).map(|member| member.session_timeout_ms);
                    group.drop_member(&previous);
                    if group.leader == previous {
                        group.leader = member_id.to_string();
                    }
                    if old_meta.as_ref() == Some(&metadata) && group.state == GroupState::Stable {
                        let timeout = old_timeout.unwrap_or(timeout);
                        group.add(member_id, Some(instance), metadata, timeout, now_ms);
                        if let Some(assignment) = old_assignment {
                            group.assignments.insert(member_id.to_string(), assignment);
                        }
                        return group.outcome(member_id, NONE, false);
                    }
                }
            }
        }
        if group.members.is_empty() {
            group.add(member_id, instance, metadata, timeout, now_ms);
            let gen = group.generation.saturating_add(1).max(1);
            group.become_stable(gen);
            // Join finished; SyncGroup installs the assignment and moves to Stable.
            group.state = GroupState::Completing;
            trace_group("join_empty_reuse", group_id, member_id, gen);
            return group.outcome(member_id, NONE, false);
        }
        let known = group.members.get(member_id).map(|member| member.metadata.clone());
        match group.state {
            GroupState::Stable if known.as_ref() == Some(&metadata) => {
                group.touch(member_id, timeout, now_ms);
                group.outcome(member_id, NONE, false)
            }
            GroupState::Completing if known.as_ref() == Some(&metadata) => {
                group.touch(member_id, timeout, now_ms);
                trace_group("join_completing_reuse", group_id, member_id, group.generation);
                group.outcome(member_id, NONE, false)
            }
            GroupState::Preparing => {
                group.add(member_id, instance, metadata, timeout, now_ms);
                group.pending_join.insert(member_id.to_string());
                group.outcome(member_id, NONE, true)
            }
            _ => {
                group.add(member_id, instance, metadata, timeout, now_ms);
                group.begin_prepare(now_ms);
                group.pending_join.insert(member_id.to_string());
                group.outcome(member_id, NONE, true)
            }
        }
    }

    pub fn advance(&mut self, now_ms: u64) -> Vec<CompletedJoin> {
        let names: Vec<String> = self.groups.keys().cloned().collect();
        let mut done = Vec::new();
        for name in names {
            self.expire(&name, now_ms);
            let Some(group) = self.groups.get_mut(&name) else {
                continue;
            };
            if group.state != GroupState::Preparing || group.members.is_empty() {
                continue;
            }
            if now_ms < group.preparing_since.saturating_add(self.rebalance_delay_ms) {
                continue;
            }
            let generation = group.generation.saturating_add(1).max(1);
            trace_group("advance_promote", &name, "", generation);
            group.become_stable(generation);
            group.state = GroupState::Completing;
            let pending: Vec<String> = group.pending_join.iter().cloned().collect();
            group.pending_join.clear();
            for member_id in pending {
                if !group.members.contains_key(&member_id) {
                    continue;
                }
                let outcome = group.outcome(&member_id, NONE, false);
                done.push(CompletedJoin {
                    group: name.clone(),
                    member_id,
                    outcome,
                });
            }
        }
        done
    }

    pub fn sync(
        &mut self,
        group_id: &str,
        member_id: &str,
        generation: i32,
        assignments: &[(String, Vec<u8>)],
        now_ms: u64,
    ) -> (SyncOutcome, Vec<CompletedSync>) {
        let Some(group) = self.groups.get_mut(group_id) else {
            return (sync_error(UNKNOWN_MEMBER_ID), Vec::new());
        };
        if !group.members.contains_key(member_id) {
            return (sync_error(UNKNOWN_MEMBER_ID), Vec::new());
        }
        if generation != group.generation {
            return (sync_error(ILLEGAL_GENERATION), Vec::new());
        }
        if group.state == GroupState::Preparing {
            return (sync_error(REBALANCE_IN_PROGRESS), Vec::new());
        }
        group.touch(member_id, group.members[member_id].session_timeout_ms, now_ms);
        if group.state == GroupState::Completing && member_id == group.leader {
            trace_group("sync_install", group_id, member_id, generation);
            group.assignments.clear();
            for (member, assignment) in assignments {
                group.assignments.insert(member.clone(), assignment.clone());
            }
            group.state = GroupState::Stable;
            let woken = group
                .members
                .keys()
                .filter(|id| id.as_str() != member_id)
                .map(|id| CompletedSync {
                    member_id: id.clone(),
                    outcome: SyncOutcome {
                        error: NONE,
                        assignment: group.assignments.get(id).cloned().unwrap_or_default(),
                        pending: false,
                    },
                })
                .collect();
            let own = SyncOutcome {
                error: NONE,
                assignment: group.assignments.get(member_id).cloned().unwrap_or_default(),
                pending: false,
            };
            return (own, woken);
        }
        if let Some(assignment) = group.assignments.get(member_id).cloned() {
            trace_group("sync_member", group_id, member_id, generation);
            return (
                SyncOutcome {
                    error: NONE,
                    assignment,
                    pending: false,
                },
                Vec::new(),
            );
        }
        if group.state == GroupState::Completing {
            return (
                SyncOutcome {
                    error: NONE,
                    assignment: Vec::new(),
                    pending: true,
                },
                Vec::new(),
            );
        }
        (sync_error(REBALANCE_IN_PROGRESS), Vec::new())
    }

    pub fn heartbeat(
        &mut self,
        group_id: &str,
        member_id: &str,
        instance: Option<&str>,
        generation: i32,
        now_ms: u64,
    ) -> i16 {
        let Some(group) = self.groups.get_mut(group_id) else {
            return UNKNOWN_MEMBER_ID;
        };
        if let Some(instance) = instance {
            if group.instances.get(instance).map(String::as_str) != Some(member_id) {
                return FENCED_INSTANCE_ID;
            }
        }
        let Some(member) = group.members.get_mut(member_id) else {
            return UNKNOWN_MEMBER_ID;
        };
        if generation != group.generation {
            return ILLEGAL_GENERATION;
        }
        let timeout = member.session_timeout_ms;
        member.last_seen_ms = now_ms;
        let _ = timeout;
        if group.state == GroupState::Preparing {
            REBALANCE_IN_PROGRESS
        } else {
            NONE
        }
    }

    fn trace_heartbeat(group_id: &str, member_id: &str, code: i16, state: &GroupState) {
        if std::env::var("XKAFKA_GROUP_TRACE").is_ok() {
            eprintln!("[group-trace] hb group={group_id} member={member_id} state={state:?} code={code}");
        }
    }

    pub fn leave(
        &mut self,
        group_id: &str,
        member_id: &str,
        instance: Option<&str>,
        now_ms: u64,
    ) -> i16 {
        let Some(group) = self.groups.get_mut(group_id) else {
            return UNKNOWN_MEMBER_ID;
        };
        if let Some(instance) = instance {
            if group.instances.get(instance).map(String::as_str) != Some(member_id) {
                return FENCED_INSTANCE_ID;
            }
        }
        if !group.members.contains_key(member_id) {
            return UNKNOWN_MEMBER_ID;
        }
        trace_group("leave", group_id, member_id, group.generation);
        group.drop_member(member_id);
        if group.members.is_empty() {
            group.state = GroupState::Empty;
            group.leader.clear();
            return NONE;
        }
        if group.leader == member_id {
            group.leader = group.members.keys().next().cloned().unwrap_or_default();
        }
        if group.state != GroupState::Preparing {
            group.begin_prepare(now_ms);
        }
        NONE
    }

    /// Membership check only. Does not write the offset map.
    pub fn authorize_commit(&self, group_id: &str, member_id: &str, generation: i32) -> i16 {
        if generation < 0 {
            return NONE;
        }
        self.check_member(group_id, member_id, generation)
    }

    pub fn commit_offset(
        &mut self,
        group_id: &str,
        member_id: &str,
        generation: i32,
        topic: &str,
        partition: i32,
        offset: i64,
        epoch: i32,
        metadata: &str,
    ) -> i16 {
        let error = self.authorize_commit(group_id, member_id, generation);
        if error != NONE {
            return error;
        }
        self.store_offset(group_id, topic, partition, offset, epoch, metadata);
        NONE
    }

    pub fn store_offset(
        &mut self,
        group_id: &str,
        topic: &str,
        partition: i32,
        offset: i64,
        epoch: i32,
        metadata: &str,
    ) {
        self.offsets.insert(
            (group_id.to_string(), topic.to_string(), partition),
            CommittedOffset {
                offset,
                epoch,
                metadata: metadata.to_string(),
            },
        );
    }

    pub fn fetch_offset(&self, group_id: &str, topic: &str, partition: i32) -> Option<&CommittedOffset> {
        self.offsets.get(&(group_id.to_string(), topic.to_string(), partition))
    }

    pub fn group_offsets(&self, group_id: &str) -> Vec<(String, i32, CommittedOffset)> {
        self.offsets
            .iter()
            .filter(|((group, _, _), _)| group == group_id)
            .map(|((_, topic, partition), offset)| (topic.clone(), *partition, offset.clone()))
            .collect()
    }

    /// `(group_id, protocol_type)` for every group, in id order — ListGroups.
    pub fn group_summaries(&self) -> Vec<(String, String)> {
        self.groups
            .keys()
            .map(|id| (id.clone(), CONSUMER_PROTOCOL.to_string()))
            .collect()
    }

    /// Read-only group description — DescribeGroups.
    pub fn describe_group(&self, group_id: &str) -> Option<DescribedGroupInfo> {
        let group = self.groups.get(group_id)?;
        let state = match group.state {
            GroupState::Empty => "Empty",
            GroupState::Stable => "Stable",
            GroupState::Preparing => "PreparingRebalance",
            GroupState::Completing => "CompletingRebalance",
        };
        Some(DescribedGroupInfo {
            state: state.to_string(),
            protocol_type: CONSUMER_PROTOCOL.to_string(),
            protocol_data: if group.members.is_empty() {
                String::new()
            } else {
                RANGE.to_string()
            },
            members: group
                .members
                .iter()
                .map(|(id, member)| MemberInfo {
                    member_id: id.clone(),
                    metadata: member.metadata.clone(),
                    assignment: group.assignments.get(id).cloned().unwrap_or_default(),
                })
                .collect(),
        })
    }

    fn check_member(&self, group_id: &str, member_id: &str, generation: i32) -> i16 {
        let Some(group) = self.groups.get(group_id) else {
            return UNKNOWN_MEMBER_ID;
        };
        if !group.members.contains_key(member_id) {
            return UNKNOWN_MEMBER_ID;
        }
        if generation != group.generation {
            return ILLEGAL_GENERATION;
        }
        if group.state == GroupState::Preparing {
            return REBALANCE_IN_PROGRESS;
        }
        NONE
    }

    fn expire(&mut self, group_id: &str, now_ms: u64) {
        let Some(group) = self.groups.get_mut(group_id) else {
            return;
        };
        let dead: Vec<String> = group
            .members
            .iter()
            .filter(|(_, member)| now_ms.saturating_sub(member.last_seen_ms) > member.session_timeout_ms)
            .map(|(id, _)| id.clone())
            .collect();
        if dead.is_empty() {
            return;
        }
        for id in &dead {
            trace_group("expire_drop", group_id, id, group.generation);
            group.drop_member(id);
        }
        if group.members.is_empty() {
            group.state = GroupState::Empty;
            group.leader.clear();
            return;
        }
        if !group.members.contains_key(&group.leader) {
            group.leader = group.members.keys().next().cloned().unwrap_or_default();
        }
        if group.state != GroupState::Preparing {
            group.begin_prepare(now_ms);
        }
    }

    fn issue_member(&mut self) -> String {
        let id = self.next_member;
        self.next_member += 1;
        format!("m-{}-{id}", self.node_id)
    }
}

fn trace_group(what: &str, group: &str, member: &str, generation: i32) {
    if std::env::var("XKAFKA_GROUP_TRACE").is_ok() {
        let ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0);
        eprintln!("[group-trace] {ms} {what} group={group} member={member} gen={generation}");
    }
}

impl Group {
    fn empty() -> Self {
        Self {
            state: GroupState::Empty,
            generation: 0,
            leader: String::new(),
            members: BTreeMap::new(),
            assignments: BTreeMap::new(),
            preparing_since: 0,
            pending_join: BTreeSet::new(),
            instances: BTreeMap::new(),
        }
    }

    fn add(
        &mut self,
        member_id: &str,
        instance: Option<&str>,
        metadata: Vec<u8>,
        session_timeout_ms: u64,
        now_ms: u64,
    ) {
        if let Some(instance) = instance {
            self.instances.insert(instance.to_string(), member_id.to_string());
        }
        self.members.insert(
            member_id.to_string(),
            Member {
                metadata,
                session_timeout_ms,
                last_seen_ms: now_ms,
                instance: instance.map(str::to_string),
            },
        );
    }

    /// Drop a dynamic member id, keeping the instance map consistent.
    fn drop_member(&mut self, member_id: &str) {
        if let Some(member) = self.members.remove(member_id) {
            if let Some(instance) = member.instance {
                if self.instances.get(&instance).map(String::as_str) == Some(member_id) {
                    self.instances.remove(&instance);
                }
            }
        }
        self.pending_join.remove(member_id);
        self.assignments.remove(member_id);
    }

    fn touch(&mut self, member_id: &str, session_timeout_ms: u64, now_ms: u64) {
        if let Some(member) = self.members.get_mut(member_id) {
            member.session_timeout_ms = session_timeout_ms.max(1);
            member.last_seen_ms = now_ms;
        }
    }

    fn become_stable(&mut self, generation: i32) {
        self.generation = generation;
        self.leader = self.members.keys().next().cloned().unwrap_or_default();
        self.state = GroupState::Stable;
        self.assignments.clear();
    }

    fn begin_prepare(&mut self, now_ms: u64) {
        self.state = GroupState::Preparing;
        self.preparing_since = now_ms;
        self.assignments.clear();
    }

    fn outcome(&self, member_id: &str, error: i16, pending: bool) -> JoinOutcome {
        let members = if !pending && member_id == self.leader && error == NONE {
            self.members
                .iter()
                .map(|(id, member)| (id.clone(), member.metadata.clone()))
                .collect()
        } else {
            Vec::new()
        };
        JoinOutcome {
            error,
            generation: if error == NONE { self.generation } else { -1 },
            protocol_name: if error == NONE { RANGE.into() } else { String::new() },
            leader: if error == NONE { self.leader.clone() } else { String::new() },
            member_id: member_id.to_string(),
            members,
            pending,
        }
    }
}

fn failed_join(member_id: &str, error: i16) -> JoinOutcome {
    JoinOutcome {
        error,
        generation: -1,
        protocol_name: String::new(),
        leader: String::new(),
        member_id: member_id.to_string(),
        members: Vec::new(),
        pending: false,
    }
}

fn sync_error(error: i16) -> SyncOutcome {
    SyncOutcome {
        error,
        assignment: Vec::new(),
        pending: false,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TxnState {
    Empty,
    Ongoing,
    /// Commit/abort decided and handed to the broker for durable persistence.
    Prepared(bool),
    /// `None` is a decision written by an older format that did not record it.
    Complete(Option<bool>),
}

/// Durable phase of one transactional id. The broker writes this; the coordinator stays I/O free.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnPhase {
    Empty,
    Ongoing,
    PreparedCommit,
    PreparedAbort,
    /// Completed before the decision was recorded; treated as unknown.
    Complete,
    CompleteCommit,
    CompleteAbort,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SavedTransaction {
    pub transactional_id: String,
    pub producer_id: i64,
    pub epoch: i16,
    pub phase: TxnPhase,
    pub partitions: Vec<(String, i32)>,
    pub pending_offsets: Vec<PendingOffset>,
}

struct Transaction {
    producer_id: i64,
    epoch: i16,
    state: TxnState,
    partitions: BTreeSet<(String, i32)>,
    pending_offsets: Vec<PendingOffset>,
    /// When the txn first entered Ongoing. Drives `expire`; `None` while not
    /// ongoing so restarts do not inherit a stale clock.
    started_ms: Option<u64>,
    /// InitProducerId's transaction_timeout_ms, clamped to at least 1s — a
    /// hung transaction otherwise pins the partition's last stable offset and
    /// starves read_committed consumers forever.
    timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingOffset {
    pub group: String,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub epoch: i32,
    pub metadata: String,
}

#[derive(Debug, Clone)]
pub struct EndPlan {
    pub transactional_id: String,
    pub producer_id: i64,
    pub epoch: i16,
    pub commit: bool,
    pub partitions: Vec<(String, i32)>,
    pub offsets: Vec<PendingOffset>,
}

impl EndPlan {
    fn new(transactional_id: &str, txn: &Transaction, commit: bool) -> Self {
        Self {
            transactional_id: transactional_id.to_string(),
            producer_id: txn.producer_id,
            epoch: txn.epoch,
            commit,
            partitions: txn.partitions.iter().cloned().collect(),
            offsets: if commit { txn.pending_offsets.clone() } else { Vec::new() },
        }
    }
}

pub struct TxnCoordinator {
    next_producer_id: i64,
    by_id: BTreeMap<String, Transaction>,
}

impl TxnCoordinator {
    pub fn new(next_producer_id: i64) -> Self {
        Self {
            next_producer_id: next_producer_id.max(1),
            by_id: BTreeMap::new(),
        }
    }

    pub fn next_producer_id(&self) -> i64 {
        self.next_producer_id
    }

    /// Transactions not in a terminal phase — for metrics only.
    pub fn active_count(&self) -> usize {
        self.by_id
            .values()
            .filter(|txn| !matches!(txn.state, TxnState::Complete(_)))
            .count()
    }

    /// Keeps producer id allocation strictly increasing across a log replay:
    /// ids a previous coordinator already handed out must never be re-issued,
    /// or epoch fencing against the old producer would silently break.
    pub fn ensure_next_producer_id(&mut self, at_least: i64) {
        self.next_producer_id = self.next_producer_id.max(at_least);
    }

    pub fn snapshot(&self) -> Vec<SavedTransaction> {
        self.by_id
            .iter()
            .map(|(id, txn)| SavedTransaction {
                transactional_id: id.clone(),
                producer_id: txn.producer_id,
                epoch: txn.epoch,
                phase: match txn.state {
                    TxnState::Empty => TxnPhase::Empty,
                    TxnState::Ongoing => TxnPhase::Ongoing,
                    TxnState::Prepared(true) => TxnPhase::PreparedCommit,
                    TxnState::Prepared(false) => TxnPhase::PreparedAbort,
                    TxnState::Complete(Some(true)) => TxnPhase::CompleteCommit,
                    TxnState::Complete(Some(false)) => TxnPhase::CompleteAbort,
                    TxnState::Complete(None) => TxnPhase::Complete,
                },
                partitions: txn.partitions.iter().cloned().collect(),
                pending_offsets: txn.pending_offsets.clone(),
            })
            .collect()
    }

    /// Install records written by a previous process. `next_producer_id` never moves backward.
    pub fn restore(&mut self, saved: Vec<SavedTransaction>, restore_now_ms: u64) {
        for txn in saved {
            self.next_producer_id = self.next_producer_id.max(txn.producer_id.saturating_add(1));
            self.by_id.insert(
                txn.transactional_id,
                Transaction {
                    producer_id: txn.producer_id,
                    epoch: txn.epoch,
                    state: match txn.phase {
                        TxnPhase::Empty => TxnState::Empty,
                        TxnPhase::Ongoing => TxnState::Ongoing,
                        TxnPhase::PreparedCommit => TxnState::Prepared(true),
                        TxnPhase::PreparedAbort => TxnState::Prepared(false),
                        TxnPhase::Complete => TxnState::Complete(None),
                        TxnPhase::CompleteCommit => TxnState::Complete(Some(true)),
                        TxnPhase::CompleteAbort => TxnState::Complete(Some(false)),
                    },
                    partitions: txn.partitions.into_iter().collect(),
                    pending_offsets: txn.pending_offsets,
                    // A restored Ongoing txn has no trustworthy start clock;
                    // restart the window from the restore instant.
                    started_ms: if txn.phase == TxnPhase::Ongoing { Some(restore_now_ms) } else { None },
                    timeout_ms: 60_000,
                },
            );
        }
    }

    pub fn init(&mut self, transactional_id: Option<&str>, transaction_timeout_ms: i32) -> (i16, i64, i16) {
        let timeout = transaction_timeout_ms.max(1_000) as u64;
        let Some(transactional_id) = transactional_id else {
            let id = self.allocate();
            return (NONE, id, 0);
        };
        if let Some(txn) = self.by_id.get_mut(transactional_id) {
            // A decided transaction is owned by the recovery path until its markers
            // are durable. Bumping the epoch here would abandon a committed decision.
            if let TxnState::Prepared(_) = txn.state {
                return (CONCURRENT_TRANSACTIONS, txn.producer_id, txn.epoch);
            }
            txn.epoch = txn.epoch.saturating_add(1);
            txn.state = TxnState::Empty;
            txn.partitions.clear();
            txn.pending_offsets.clear();
            txn.started_ms = None;
            txn.timeout_ms = timeout;
            return (NONE, txn.producer_id, txn.epoch);
        }
        let id = self.allocate();
        self.by_id.insert(
            transactional_id.to_string(),
            Transaction {
                producer_id: id,
                epoch: 0,
                state: TxnState::Empty,
                partitions: BTreeSet::new(),
                pending_offsets: Vec::new(),
                started_ms: None,
                timeout_ms: timeout,
            },
        );
        (NONE, id, 0)
    }

    /// Abort every Ongoing transaction whose timeout elapsed and fence its
    /// producer by bumping the epoch. Returns how many moved to Prepared(false);
    /// the broker persists the decisions and the existing recovery loop drives
    /// the abort markers from `pending()`.
    pub fn expire(&mut self, now_ms: u64) -> usize {
        let mut expired = 0;
        for txn in self.by_id.values_mut() {
            if txn.state != TxnState::Ongoing {
                continue;
            }
            let Some(started) = txn.started_ms else { continue };
            if now_ms.saturating_sub(started) < txn.timeout_ms {
                continue;
            }
            // Bump the epoch so the abandoned producer cannot add partitions or
            // stage offsets after the abort decision; its epoch now mismatches.
            txn.epoch = txn.epoch.saturating_add(1);
            txn.state = TxnState::Prepared(false);
            txn.started_ms = None;
            expired += 1;
        }
        expired
    }

    pub fn add_partitions(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
        topics: &[(String, Vec<i32>)],
        now_ms: u64,
    ) -> Vec<(String, i32, i16)> {
        let mut out = Vec::new();
        for (topic, partitions) in topics {
            for partition in partitions {
                let error = self.prepare_produce(transactional_id, producer_id, epoch, topic, *partition, now_ms);
                out.push((topic.clone(), *partition, error));
            }
        }
        out
    }

    pub fn prepare_produce(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
        topic: &str,
        partition: i32,
        now_ms: u64,
    ) -> i16 {
        let Some(txn) = self.by_id.get_mut(transactional_id) else {
            return UNKNOWN_PRODUCER_ID;
        };
        if let Some(error) = txn.check(producer_id, epoch) {
            return error;
        }
        if let Err(error) = txn.begin(now_ms) {
            return error;
        }
        txn.partitions.insert((topic.to_string(), partition));
        NONE
    }

    pub fn add_offsets(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
        _group_id: &str,
        now_ms: u64,
    ) -> i16 {
        let Some(txn) = self.by_id.get_mut(transactional_id) else {
            return UNKNOWN_PRODUCER_ID;
        };
        if let Some(error) = txn.check(producer_id, epoch) {
            return error;
        }
        if let Err(error) = txn.begin(now_ms) {
            return error;
        }
        NONE
    }

    pub fn stage_offsets(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
        offsets: Vec<PendingOffset>,
        now_ms: u64,
    ) -> i16 {
        let Some(txn) = self.by_id.get_mut(transactional_id) else {
            return UNKNOWN_PRODUCER_ID;
        };
        if let Some(error) = txn.check(producer_id, epoch) {
            return error;
        }
        if let Err(error) = txn.begin(now_ms) {
            return error;
        }
        txn.pending_offsets.extend(offsets);
        NONE
    }

    /// Decide commit or abort. The decision is monotonic in memory: once made it
    /// cannot be flipped, and repeating the same request replays the same plan so
    /// the broker can re-drive markers after a failure or restart.
    pub fn end(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
        commit: bool,
    ) -> Result<EndPlan, i16> {
        let Some(txn) = self.by_id.get_mut(transactional_id) else {
            return Err(UNKNOWN_PRODUCER_ID);
        };
        if let Some(error) = txn.check(producer_id, epoch) {
            return Err(error);
        }
        match txn.state {
            // A retry after the outcome was applied is a no-op success, matching
            // Kafka's idempotent EndTxn inside one epoch.
            TxnState::Complete(Some(decided)) if decided == commit => {
                return Ok(EndPlan {
                    transactional_id: transactional_id.to_string(),
                    producer_id,
                    epoch,
                    commit,
                    partitions: Vec::new(),
                    offsets: Vec::new(),
                });
            }
            TxnState::Complete(_) => return Err(INVALID_TXN_STATE),
            TxnState::Prepared(decided) if decided != commit => return Err(INVALID_TXN_STATE),
            TxnState::Prepared(_) => {}
            TxnState::Ongoing => txn.state = TxnState::Prepared(commit),
            TxnState::Empty => return Err(INVALID_TXN_STATE),
        }
        Ok(EndPlan::new(transactional_id, txn, commit))
    }

    /// True when this identity already applied its decision. Callers use it to
    /// avoid replaying offsets when the request and recovery paths race.
    pub fn is_complete(&self, transactional_id: &str, producer_id: i64, epoch: i16) -> bool {
        self.by_id.get(transactional_id).is_some_and(|txn| {
            txn.producer_id == producer_id
                && txn.epoch == epoch
                && matches!(txn.state, TxnState::Complete(_))
        })
    }

    /// Every transaction whose decision is waiting to become durable and complete.
    pub fn pending(&self) -> Vec<EndPlan> {
        self.by_id
            .iter()
            .filter_map(|(id, txn)| match txn.state {
                TxnState::Prepared(commit) => Some(EndPlan::new(id, txn, commit)),
                _ => None,
            })
            .collect()
    }

    /// Drop staged offsets on abort, or assume the caller already appended them
    /// on commit, then move to `Complete`. Call only after local markers succeeded.
    pub fn complete(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
        commit: bool,
    ) -> Result<(), i16> {
        let Some(txn) = self.by_id.get_mut(transactional_id) else {
            return Err(UNKNOWN_PRODUCER_ID);
        };
        if let Some(error) = txn.check(producer_id, epoch) {
            return Err(error);
        }
        match txn.state {
            // The request path and the recovery path may both finish the same
            // decision; finishing twice must stay a success.
            TxnState::Complete(_) => return Ok(()),
            TxnState::Prepared(decided) if decided == commit => {}
            _ => return Err(INVALID_TXN_STATE),
        }
        txn.pending_offsets.clear();
        txn.partitions.clear();
        txn.state = TxnState::Complete(Some(commit));
        Ok(())
    }

    fn allocate(&mut self) -> i64 {
        let id = self.next_producer_id;
        self.next_producer_id = self.next_producer_id.saturating_add(1);
        id
    }
}

impl Transaction {
    /// Start or continue a transaction. A decided transaction owns its data until
    /// the broker finishes replaying markers, so further writes must be rejected.
    fn begin(&mut self, now_ms: u64) -> std::result::Result<(), i16> {
        if let TxnState::Prepared(_) = self.state {
            return Err(INVALID_TXN_STATE);
        }
        if self.started_ms.is_none() {
            self.started_ms = Some(now_ms);
        }
        self.state = TxnState::Ongoing;
        Ok(())
    }

    fn check(&self, producer_id: i64, epoch: i16) -> Option<i16> {
        if self.producer_id != producer_id {
            return Some(UNKNOWN_PRODUCER_ID);
        }
        if self.epoch != epoch {
            return Some(INVALID_PRODUCER_EPOCH);
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transaction_times_out_and_aborts_with_epoch_bump() {
        let mut txns = TxnCoordinator::new(1);
        let (error, producer_id, epoch) = txns.init(Some("t"), 1_000);
        assert_eq!(error, NONE);
        // Open the transaction at t=0 with one partition enrolled.
        assert_eq!(txns.prepare_produce("t", producer_id, epoch, "orders", 0, 0), NONE);

        // Inside the window: nothing expires.
        assert_eq!(txns.expire(999), 0);

        // At/after the timeout the decision is abort, the epoch is bumped to
        // fence the abandoned producer, and the recovery path can see the plan.
        assert_eq!(txns.expire(1_000), 1);
        let pending = txns.pending();
        assert_eq!(pending.len(), 1, "the timed-out txn is driven to completion");
        assert!(!pending[0].commit, "the decision is abort");
        assert_eq!(pending[0].producer_id, producer_id);

        // The abandoned producer is fenced by the epoch bump: further writes
        // and even its own EndTxn retry are rejected with the epoch error.
        let fenced = txns.prepare_produce("t", producer_id, epoch, "orders", 1, 2_000);
        assert_eq!(fenced, INVALID_PRODUCER_EPOCH);
        assert_eq!(txns.end("t", producer_id, epoch, false).unwrap_err(), INVALID_PRODUCER_EPOCH);
    }

    #[test]
    fn completed_and_empty_transactions_never_expire() {
        let mut txns = TxnCoordinator::new(1);
        let (_, producer_id, epoch) = txns.init(Some("done"), 1_000);
        txns.prepare_produce("done", producer_id, epoch, "orders", 0, 0);
        txns.end("done", producer_id, epoch, true).unwrap();
        let (_, _, _) = txns.init(Some("idle"), 60_000);
        assert_eq!(txns.expire(u64::MAX / 2), 0, "only Ongoing txns are expiry candidates");
    }

    #[test]
    fn static_member_takeover_fences_the_old_incarnation() {
        let mut groups = GroupCoordinator::new(1, 0);
        let meta = vec![1u8, 2, 3];
        let first = groups.join("g", "", None, &[("range".into(), meta.clone())], 60_000, 0);
        assert_eq!(first.error, MEMBER_ID_REQUIRED);
        let old_id = first.member_id.clone();

        let joined = groups
            .join("g", &old_id, Some("cli-1"), &[("range".into(), meta.clone())], 60_000, 0);
        assert_eq!(joined.error, NONE);

        // The static consumer restarts: fresh dynamic id, same instance id.
        // The takeover must not grow the member list.
        let rejoined = groups
            .join("g", "m-fresh", Some("cli-1"), &[("range".into(), meta.clone())], 60_000, 0);
        assert_eq!(rejoined.error, NONE);
        assert_eq!(rejoined.generation, joined.generation, "same subscription: no rebalance");
        assert!(!rejoined.pending, "the takeover answers immediately");
        assert_eq!(groups.describe_group("g").unwrap().members.len(), 1, "still one member slot");

        // The old incarnation's heartbeat is fenced; the new one beats fine.
        assert_eq!(groups.heartbeat("g", &old_id, Some("cli-1"), 1, 0), FENCED_INSTANCE_ID);
        assert_eq!(groups.heartbeat("g", "m-fresh", Some("cli-1"), 1, 0), NONE);
    }

    #[test]
    fn first_member_joins_and_second_waits_for_rebalance() {
        let mut groups = GroupCoordinator::new(1, 100);
        let meta = vec![1, 2, 3];
        let first = groups.join("g", "", None, &[("range".into(), meta.clone())], 1_000, 0);
        assert_eq!(first.error, MEMBER_ID_REQUIRED);
        let joined = groups.join("g", &first.member_id, None, &[("range".into(), meta.clone())], 1_000, 0);
        assert_eq!(joined.error, NONE);
        assert!(!joined.pending);
        assert_eq!(joined.generation, 1);
        assert_eq!(joined.leader, first.member_id);
        let (sync, woken) = groups.sync("g", &first.member_id, 1, &[(first.member_id.clone(), b"solo".to_vec())], 1);
        assert_eq!(sync.error, NONE);
        assert_eq!(sync.assignment, b"solo");
        assert!(woken.is_empty());

        let second = groups.join("g", "m-other", None, &[("range".into(), meta.clone())], 1_000, 10);
        assert!(second.pending);
        let early = groups.advance(50);
        assert!(early.is_empty());
        let done = groups.advance(110);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].outcome.generation, 2);
        assert_eq!(done[0].outcome.leader, first.member_id);

        let (sync, woken) = groups.sync(
            "g",
            &first.member_id,
            2,
            &[
                (first.member_id.clone(), b"a".to_vec()),
                ("m-other".into(), b"b".to_vec()),
            ],
            120,
        );
        assert_eq!(sync.assignment, b"a");
        assert_eq!(woken.len(), 1);
        assert_eq!(woken[0].outcome.assignment, b"b");
        assert_eq!(groups.commit_offset("g", &first.member_id, 2, "orders", 0, 4, 0, ""), NONE);
        assert_eq!(groups.fetch_offset("g", "orders", 0).unwrap().offset, 4);
        assert_eq!(groups.commit_offset("g", "nope", -1, "orders", 1, 1, 0, ""), NONE);
    }

    #[test]
    fn transactional_epoch_and_staged_offsets() {
        let mut txns = TxnCoordinator::new(1);
        let (_, id, epoch) = txns.init(Some("t"), 60_000);
        assert_eq!((id, epoch), (1, 0));
        assert_eq!(txns.prepare_produce("t", id, epoch, "orders", 0, 0), NONE);
        assert_eq!(
            txns.stage_offsets(
                "t",
                id,
                epoch,
                vec![PendingOffset {
                    group: "g".into(),
                    topic: "orders".into(),
                    partition: 0,
                    offset: 3,
                    epoch: 0,
                    metadata: String::new(),
                }]
            , 0),
            NONE
        );
        let plan = txns.end("t", id, epoch, false).unwrap();
        assert!(plan.offsets.is_empty());
        assert_eq!(plan.partitions, vec![("orders".into(), 0)]);
        assert!(txns.end("t", id, epoch, false).is_ok());
        assert!(txns.complete("t", id, epoch, false).is_ok());
        assert!(txns.complete("t", id, epoch, false).is_ok(), "finishing twice must stay success");
        assert!(txns.end("t", id, epoch, false).is_ok(), "same outcome repeats idempotently");
        assert_eq!(txns.end("t", id, epoch, true).unwrap_err(), INVALID_TXN_STATE);
        let (_, id2, epoch2) = txns.init(Some("t"), 60_000);
        assert_eq!(id2, id);
        assert_eq!(epoch2, 1);
        assert_eq!(txns.end("t", id2, epoch2, true).unwrap_err(), INVALID_TXN_STATE);
        let _ = INVALID_REQUEST;
    }

    #[test]
    fn prepared_decision_is_monotonic_and_survives_restore() {
        let mut txns = TxnCoordinator::new(1);
        let (_, id, epoch) = txns.init(Some("t"), 60_000);
        assert_eq!(txns.prepare_produce("t", id, epoch, "orders", 0, 0), NONE);
        let plan = txns.end("t", id, epoch, true).unwrap();
        assert_eq!(plan.transactional_id, "t");
        assert_eq!(txns.end("t", id, epoch, false).unwrap_err(), INVALID_TXN_STATE);
        assert_eq!(
            txns.prepare_produce("t", id, epoch, "orders", 1, 0),
            INVALID_TXN_STATE,
            "a decided transaction must not accept more writes"
        );
        assert_eq!(txns.pending().len(), 1);
        // A decided transaction owns its epoch until recovery finishes it.
        let (error, same_id, same_epoch) = txns.init(Some("t"), 60_000);
        assert_eq!((error, same_id, same_epoch), (CONCURRENT_TRANSACTIONS, id, epoch));

        let mut restored = TxnCoordinator::new(1);
        restored.restore(txns.snapshot(), 0);
        let pending = restored.pending();
        assert_eq!(pending.len(), 1);
        assert!(pending[0].commit);
        assert_eq!(restored.end("t", id, epoch, false).unwrap_err(), INVALID_TXN_STATE);
        assert!(restored.complete("t", id, epoch, true).is_ok());
        assert!(restored.pending().is_empty());

        let mut again = TxnCoordinator::new(1);
        again.restore(restored.snapshot(), 0);
        assert!(again.pending().is_empty());
        assert!(again.end("t", id, epoch, true).is_ok(), "same outcome repeats idempotently");
        assert_eq!(again.end("t", id, epoch, false).unwrap_err(), INVALID_TXN_STATE);
    }

    #[test]
    fn restored_ongoing_txn_can_abort_and_init_bumps_epoch() {
        let mut txns = TxnCoordinator::new(1);
        let (_, id, epoch) = txns.init(Some("t"), 60_000);
        assert_eq!(txns.prepare_produce("t", id, epoch, "orders", 0, 0), NONE);
        assert_eq!(
            txns.stage_offsets(
                "t",
                id,
                epoch,
                vec![PendingOffset {
                    group: "g".into(),
                    topic: "orders".into(),
                    partition: 0,
                    offset: 4,
                    epoch: -1,
                    metadata: String::new(),
                }]
            , 0),
            NONE
        );
        let saved = txns.snapshot();
        let next = txns.next_producer_id();
        let mut restored = TxnCoordinator::new(next);
        restored.restore(saved, 0);
        let plan = restored.end("t", id, epoch, false).unwrap();
        assert_eq!(plan.partitions, vec![("orders".into(), 0)]);
        assert!(plan.offsets.is_empty());
        assert!(restored.complete("t", id, epoch, false).is_ok());
        let (_, again, epoch2) = restored.init(Some("t"), 60_000);
        assert_eq!(again, id);
        assert_eq!(epoch2, epoch + 1);
        let (_, other, _) = restored.init(Some("other"), 60_000);
        assert!(other > id);
    }
}
