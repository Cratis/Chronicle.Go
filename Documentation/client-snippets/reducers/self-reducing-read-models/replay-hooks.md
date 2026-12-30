```go
import (
    "context"
    "github.com/cratis/chronicle.go/events"
    "log/slog"
)

type SelfReplayBalanceAdded struct {
    Amount float64 `json:"amount"`
}

type SelfReplayBalance struct {
    ID      string  `json:"id" chronicle:"key"`
    Balance float64 `json:"balance"`
}

func (SelfReplayBalance) Added(event SelfReplayBalanceAdded, current *SelfReplayBalance, ec events.Context) *SelfReplayBalance {
    next := SelfReplayBalance{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.Balance += event.Amount
    return &next
}

// BeginReplay and EndReplay run around a whole replay.
func (SelfReplayBalance) BeginReplay(ctx context.Context) error { return audit(ctx, "begin") }
func (SelfReplayBalance) EndReplay(ctx context.Context) error   { return audit(ctx, "end") }

// BeginReplayPartition and EndReplayPartition run around one event source's replay.
func (SelfReplayBalance) BeginReplayPartition(ctx context.Context, key events.SourceID) error {
    return audit(ctx, "begin partition "+string(key))
}

func (SelfReplayBalance) EndReplayPartition(ctx context.Context, key events.SourceID) error {
    return audit(ctx, "end partition "+string(key))
}

func audit(ctx context.Context, message string) error {
    slog.InfoContext(ctx, message)
    return ctx.Err()
}
```
