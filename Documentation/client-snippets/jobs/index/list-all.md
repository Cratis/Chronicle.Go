```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/jobs"
)

func getAllJobs(ctx context.Context, store *chronicle.EventStore) ([]jobs.Job, error) {
    return store.Jobs().List(ctx)
}
```
