```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecNRPerfApiRequestCompleted struct {
    Endpoint             string `json:"endpoint"`
    StatusCode           int32  `json:"statusCode"`
    DurationMilliseconds int64  `json:"durationMilliseconds"`
}

type DecNRPerfPerformanceMetric struct {
    ID        string    `json:"id" chronicle:"key"`
    Timestamp time.Time `json:"timestamp"`
}

func decNRPerfPerformanceMetric(
    model readmodels.Model[DecNRPerfPerformanceMetric],
    apiRequestCompleted events.Type[DecNRPerfApiRequestCompleted],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("not-rewindable-performance-use-case", model,
        projections.NotRewindable())
    projections.From(builder, apiRequestCompleted, func(from *projections.FromBuilder[DecNRPerfPerformanceMetric, DecNRPerfApiRequestCompleted]) {
        projections.Context(from, projections.Path[DecNRPerfPerformanceMetric, time.Time]("timestamp"), "occurred")
    })
    return builder.Build()
}
```
