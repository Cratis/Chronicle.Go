```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbNParentChild struct {
    Name        string `json:"name"`
    Description string `json:"description"`
}

type MbNParentParent struct {
    ID    string          `json:"id" chronicle:"key"`
    Child *MbNParentChild `json:"child" chronicle:"nested"`
}

func registerMbNParent(registry *chronicle.Registry) (readmodels.Model[MbNParentParent], error) {
    return chronicle.RegisterReadModel[MbNParentParent](registry)
}
```
