```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type NestedCommandItem struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type SliceWithNestedCommand struct {
    ID      string             `json:"id" chronicle:"key"`
    Name    string             `json:"name"`
    Command *NestedCommandItem `json:"command"`
}

func registerSliceWithNestedCommand(registry *chronicle.Registry) (readmodels.Model[SliceWithNestedCommand], error) {
    return chronicle.RegisterReadModel[SliceWithNestedCommand](registry)
}
```
