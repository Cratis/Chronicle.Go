```go
import (
    "context"

    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type AccountService struct {
    eventLog *eventsequences.Sequence
}

func (s AccountService) Withdraw(ctx context.Context, accountID events.SourceID, amount float64) error {
    result, err := s.eventLog.Append(ctx, accountID, WithdrawalMade{Amount: amount})
    if err != nil {
        return err
    }

    if err := result.Err(); err != nil {
        // Decide whether to retry or surface a conflict to the caller.
        return err
    }
    return nil
}
```
