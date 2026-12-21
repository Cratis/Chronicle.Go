```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/jobs"
)

func manageJob(ctx context.Context, store *chronicle.EventStore, jobID jobs.ID) error {
    if err := store.Jobs().Stop(ctx, jobID); err != nil {
        return err
    }
    if err := store.Jobs().Resume(ctx, jobID); err != nil {
        return err
    }
    return store.Jobs().Delete(ctx, jobID)
}
```
