---
title: Schedule an event to be appended later
description: ScheduleAppend makes Chronicle append an event at a due time, durably, replaceable and cancellable by key.
---

`ScheduleAppend` tells Chronicle to append an event when it is due. Chronicle stores the
intent durably and appends the event itself, so you write no timer, poller or cron job, and
nothing is lost when your application restarts or runs on several instances.

Use it for a fact that is known when you schedule it and does not depend on the state of the
world when it comes due: a trial that ends, a grace period that lapses, a contract that
expires.

A schedule is stored intent, not a future event. Nothing takes a sequence number, reaches an
observer or appears in a read model until the event is due.

## Schedule

```go
result, err := store.EventLog().ScheduleAppend(ctx, "trial:vessel-1", endsAt, "vessel-1",
    TrialEnded{EndsAt: endsAt.Format(time.RFC3339)})
if err != nil {
    return err // refused before dispatch, or the outcome is unknown
}
if result.Status == eventsequences.ScheduleRejected {
    return fmt.Errorf("not scheduled: %v", result.Errors)
}
```

The key names the intent and is unique in the event sequence; choose it from the business
meaning so that anything that needs to replace or cancel the intent can build the same key.

| Scheduling a key that is… | Status |
| --- | --- |
| new | `Scheduled`, revision 1 |
| pending with different content or due time | `Scheduled`, the next revision replaces it |
| pending with the same content and due time | `AlreadyScheduled`; nothing changes |
| being delivered right now | `ScheduleDelivering`; nothing changes, check the outcome before retrying |
| delivered, cancelled or failed | `Scheduled`, a new revision |

The event is prepared exactly as for `Append`, so `WithRoute`, `WithEventSource`,
`WithSubject`, `WithTags`, `WithNamedTags`, `WithOccurred` and `WithCorrelation` apply. A
schedule reads nothing when it is delivered, so it sends no concurrency scope and `WithScope`
is refused with `ErrInvalidConfiguration`. Without `WithOccurred` the event occurred when it
was due.

Chronicle rejects an event it cannot hold: an unregistered type, content that does not satisfy
its schema, or personal or protected data, which it would hold unprotected until the event is
due. That is a `ScheduleRejected` result with its `Errors`, not an error.

## Schedule together with an append

A command that records a fact and the moment it ends makes two changes that belong together.
As two calls they fail apart: scheduling first leaves a schedule for a trial that never started
when the append is refused, and appending first leaves a trial that never ends when the process
dies in between. `AppendBatchWithSchedules` sends both in one append, and Chronicle commits them
in one transaction: the events and the schedules exist together or not at all.

```go
result, err := store.EventLog().AppendBatchWithSchedules(ctx,
    []eventsequences.Entry{{Source: "vessel-1", Event: TrialGranted{Days: 14}}},
    []eventsequences.ScheduledEntry{{
        // The key comes from the business meaning. Granting again replaces the pending end.
        Key: "trial:vessel-1", Due: endsAt,
        Entry: eventsequences.Entry{Source: "vessel-1", Event: TrialEnded{EndsAt: endsAt.Format(time.RFC3339)}},
    }})
if err != nil {
    return err // refused before dispatch, or the outcome is unknown
}
if result.Disposition != eventsequences.Committed {
    return fmt.Errorf("nothing was appended or scheduled: %v", result.Errors)
}
```

`result.Schedules` has one `ScheduleResult` per schedule, in order. A refused event (a
constraint, a concurrency check), a refused schedule (an invalid key, an unregistered type,
personal or protected data) or a key that is being delivered right now refuses the whole call:
the result is `Rejected`, its `Errors` start with `SchedulesRefused` or `SchedulesDelivering`
(retry the latter), and nothing was appended or scheduled. A key can appear once in an append,
and the append needs at least one entry. Chronicle 19.245.0 or later is required: an older
kernel fails the call with `ErrUnsupported` before anything is sent, and it never falls back to
two calls.

## Cancel

```go
result, err := store.EventLog().CancelScheduledAppend(ctx, "trial:vessel-1")
if err != nil {
    return err
}
cancelled := result.IsCancelled() // the event is guaranteed never to be appended by this schedule
```

A cancel and the delivery cannot both win; whichever Chronicle commits first decides. A
schedule that is being delivered or was delivered is not cancelled, and `result.Status` says
which (`CancelDelivering`, `CancelDelivered`). Cancelling twice reports `AlreadyCancelled`.

## Read

`GetScheduledAppend` returns one schedule and whether it exists. `GetScheduledAppends` returns
the schedules of the event sequence, earliest due first, narrowed by event source and state and
limited to 100 by default and 1000 at most. A schedule is `SchedulePending`,
`ScheduleInDelivery`, `ScheduleDelivered`, `ScheduleCancelled` or `ScheduleFailed`; a delivered
one carries the sequence number the event got. Delivered, cancelled and failed schedules are
kept for 30 days.

## What Chronicle appends

When the schedule is due Chronicle appends the event with an idempotency key made of the
schedule key and its revision, so it is appended once however delivery repeats after a crash or
failover. The event is appended as the identity that scheduled it, with the causation of the
request that scheduled it followed by a `ScheduledAppend` entry that names the key, the
revision and the due time.

The event is frozen when you schedule it. If it can be superseded by later events, include
enough in it for the folds that read it to ignore a stale one, such as the end it refers to.

A delivery Chronicle cannot append, for example because a constraint refuses the event, is
retried with a growing delay and then stops as `ScheduleFailed` with its last error.
Scheduling the same key again replaces a failed schedule, which is how you retry it.

## Requirements

Chronicle 19.244.0 or later. Against an older kernel every call returns an error matching
`ErrUnsupported`, and nothing is sent. After an `OutcomeUnknownError`, retrying with the same
key, content and due time is safe only while the schedule is still pending. If it may already
have been delivered, reconcile state with `GetScheduledAppend` and the event stream if needed
before retrying; a retry can start a new revision.

The in-process `chronicletest` kernel does not run schedules.
