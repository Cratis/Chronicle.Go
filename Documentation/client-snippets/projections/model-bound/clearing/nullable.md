```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbClrNullShiftPlanned struct {
    Assignee string `json:"assignee"`
    Hours    int32  `json:"hours"`
}

type MbClrNullShiftReleased struct{}

type MbClrNullShift struct {
    ID       string  `json:"id" chronicle:"key"`
    Assignee *string `json:"assignee" chronicle:"clear(MbClrNullShiftReleased)"`
    Hours    *int32  `json:"hours" chronicle:"clear(MbClrNullShiftReleased)"`
}

func registerMbClrNullShift(registry *chronicle.Registry) (readmodels.Model[MbClrNullShift], error) {
    shiftPlanned, err := chronicle.RegisterEvent[MbClrNullShiftPlanned](registry, events.WithID("mb-clr-null-shift-planned"))
    if err != nil {
        return readmodels.Model[MbClrNullShift]{}, err
    }
    _, err = chronicle.RegisterEvent[MbClrNullShiftReleased](registry, events.WithID("mb-clr-null-shift-released"))
    if err != nil {
        return readmodels.Model[MbClrNullShift]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbClrNullShift](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(shiftPlanned)))
}
```
