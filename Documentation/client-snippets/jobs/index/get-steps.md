```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/jobs"
)

func getSteps(ctx context.Context, store *chronicle.EventStore, jobID jobs.ID) ([]jobs.Step, error) {
    return store.Jobs().Steps(ctx, jobID)
}
```
