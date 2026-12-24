```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/jobs"
)

func getJob(ctx context.Context, store *chronicle.EventStore, jobID jobs.ID) (*jobs.Job, error) {
    return store.Jobs().Get(ctx, jobID)
}
```
