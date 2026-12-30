```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
    "github.com/google/uuid"
)

type SurrogateNationalID string

type SurrogateName string

type SurrogateEmployeeRegistered struct {
    NationalID SurrogateNationalID `json:"nationalId"`
    Name       SurrogateName       `json:"name"`
}

func registerSurrogateEmployeeRegistered(ctx context.Context, registry *chronicle.Registry, store *chronicle.EventStore) error {
    if _, err := chronicle.RegisterEvent[SurrogateEmployeeRegistered](registry, events.WithID("surrogate-employee-registered"),
        events.WithProtection(
            compliance.For[SurrogateNationalID](compliance.Classification{PII: true}),
            compliance.For[SurrogateName](compliance.Classification{PII: true}))); err != nil {
        return err
    }
    // The surrogate key identifies the event source; the sensitive values live in PII-marked types.
    _, err := store.EventLog().Append(ctx, events.SourceID(uuid.NewString()), SurrogateEmployeeRegistered{NationalID: "19900101-1234", Name: "Ada"})
    return err
}
```
