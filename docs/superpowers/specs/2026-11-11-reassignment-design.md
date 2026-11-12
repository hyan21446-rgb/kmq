# Partition reassignment — design (unimplemented)

Date: 2026-11-11. Status: **implemented 2026-11-12** — see commits
starting `fc062cf`. The shipped shape differs from this sketch in one
respect: there is no in-progress reassignment state machine. A single
`ReassignPartition` record swaps the replica set atomically; catch-up
rides the existing replica_plan/ISR machinery, and the two-step
protocol (add, wait for ISR, remove) is enforced by refusing records
whose ISR intersection is empty when the leader departs.

## Why deferred

Reassignment moves a partition's replica set across brokers (new
replica catches up, leadership moves, old replicas drop). It is the
deepest change in the remaining backlog: it touches the Raft metadata
schema (a reassignment state machine with in-progress/complete states),
the drain planner (new replicas need catch-up fetches before the ISR
grows), leader election for data partitions, and ISR shrinking on the
way out. In a single-host three-process teaching cluster there is no
real load imbalance to fix, and a half-built version risks the
replication core the rest of the suite leans on. Deferred rather than
rushed at the tail of an autonomous run.

## Shape when it lands

1. Metadata: `MetadataRecord::StartReassignment { topic, partition,
   target_replicas }` commits the target set; the controller applies it
   as "reassigning" state, not by mutating the live replica list.
2. Catch-up: the drain planner adds the new replicas (not yet voters of
   ISR) as catch-up fetchers; they build local logs first.
3. Cutover: when the new replicas reach the HW, the controller commits
   `CompleteReassignment` — the target set becomes the replica list,
   leadership moves to the best-caught-up new replica, and old replicas
   stop fetching and delete their local copies on the next retention
   tick (reusing the delete path).
4. Client surface: AlterReassignPartitions-style admin API over the
   same serial dispatch; progress observable via DescribeTopics.

Safety invariants throughout: acks=all never waits on a replica that is
not yet an ISR member; a failed reassignment rolls back to the previous
replica list; the topic remains available (reads and writes) at every
step except the unavoidable leader-change blip.
