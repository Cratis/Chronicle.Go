```go
import (
    "context"
    "github.com/cratis/chronicle.go/metadata"
)

func currentCorrelation(ctx context.Context) metadata.CorrelationID {
    return metadata.Correlation(ctx)
}

func setForRequest(ctx context.Context) (context.Context, error) {
    id, err := metadata.NewCorrelationID()
    if err != nil {
        return ctx, err
    }
    return metadata.WithCorrelation(ctx, id), nil
}
```
