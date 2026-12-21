```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CmU6ScheduleVersionRegistered struct {
    VersionID string `json:"versionId" chronicle:"unique(name=\"ScheduleVersionId\")"`
}

type CmU6ScheduleVersionsRemoved struct{}

func registerCmU6(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[CmU6ScheduleVersionRegistered](registry, events.WithID("cm-u6-schedule-version-registered")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[CmU6ScheduleVersionsRemoved](registry, events.WithID("cm-u6-schedule-versions-removed"), events.WithRemoveConstraints("ScheduleVersionId"))
    return err
}
```
