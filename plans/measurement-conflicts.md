# Newest value wins for measurements

**Status** — Implemented. The [operator guide](../docs/active-active.md#different-values-for-one-measurement) covers its use.

**Goal** — When both writers of an active/active pair record a different value for the same measurement field, keep the value that was processed last. This is the only rule.

This changes the conflict rule of the [active/active design](active-active.md). Delivery, verification, catalog ownership and ordinary SQL tables stay as they are.

## Why change it

Until now every different value for one point made the field `NULL` until an administrator picked one. That never hides a disagreement, but it has costs:

- It also happens without an outage. A collector that corrects a reading by sending it again turns it into `NULL`.
- Nothing resolves by itself, so a long outage can leave thousands of fields to review.
- After a decision, later values for that field are ignored.
- Tables with required measurement fields can only be written on the catalog owner, because a dispute cannot be shown as `NULL`.

## Decisions

| Decision | Choice |
| --- | --- |
| Rule | The newest value wins per field, for every time series. |
| Review | Removed, without an option to turn it on. A first version offered `CONFLICTS REVIEW` per table. Nobody is expected to review such collisions, and the option kept a second merge rule, an API and a dashboard page alive. |
| Meaning of newest | The order in which the writers committed the values, by the same transaction timestamp that ordinary tables use. The sample time does not matter. On an exact tie node 2 wins. |
| Unit of a conflict | One field. Different fields of one point still complement each other. |
| Omitted field | Changes nothing. |
| Explicit `NULL` | A value like any other. The newest one wins. |
| Same field twice in one batch | The last one wins. |
| Required measurement fields | Writable on both nodes. |

## Existing pairs

Pairs from 0.4.0 and 0.4.1 used the review rule. Their writers can have applied different batches when they stop. Replaying the rest by another rule on one side would make them diverge, so an upgrade in place is refused before anything is changed. A [verified backup restored into a new pair](../docs/active-active.md#upgrade-a-pair-from-040-or-041) works, because both writers then start from the same values.

A backup with undecided fields is rejected. They are stored as `NULL` and the archive has no timestamps for the alternatives, so picking one would be a guess. Decide them with the old version first.

New writers record the rule next to their identity. The peers compare a protocol tag and refuse to exchange data with a build that uses another rule.

## Ordering

Ordinary tables already keep one timestamp per commit and find it through the version stored with each row. Measurements reuse that history. A field needs its own timestamp only when the fields of one point were last written by different commits.

- **Uniform point:** all fields with a value come from the same commit. The row version identifies the timestamp. This is the normal case and needs no extra data.
- **Mixed point:** the journal stores the timestamps of its fields until both writers have moved past them.

A timestamp is dropped once no earlier batch can still arrive from either side. The values stay. An arriving value that is older than the stored one is skipped and counted.

Verification compares the remaining timestamps in addition to the values. Both are independent of the order of delivery, including points whose older timestamps have expired on one side.

## Costs and limits

- The older value is replaced. It is not kept for review.
- A wrong clock can make the wrong value win after a split. The existing `max_clock_drift_ms` limit applies.
- During an outage the history grows by one entry per measurement commit, and by one entry per mixed point. It is held in memory and written with each checkpoint. Send larger batches, with all fields of a point together, to keep it small.
- Time series do not support `UPDATE` and `DELETE` in any mode. Send a corrected value instead.

## Work

1. Remove the review: merge rule, correction protocol, system view, API and dashboard page. Refuse older data directories.
2. Field ordering in [the SQL history](../src/active/rows.rs) and [the merge](../src/active/merge.rs). Verification digest and checkpoint validation.
3. Randomized delivery test against a full-history oracle, with checkpoints, equal clocks, clock rollback, explicit `NULL` and required fields.
4. Live tests on two servers.
5. Dashboard texts, API descriptions and guides.

## Later

- A smaller history for long outages with many commits.
