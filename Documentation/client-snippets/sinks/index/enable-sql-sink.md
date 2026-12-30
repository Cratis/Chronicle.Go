```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

func sqlSinkOptions() []chronicle.ClientOption {
    return []chronicle.ClientOption{chronicle.WithDefaultSinkType(readmodels.SQL)}
}
```
