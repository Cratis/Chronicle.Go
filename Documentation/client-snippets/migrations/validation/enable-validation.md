```go
import (
    chronicle "github.com/cratis/chronicle.go"
)

func enableValidation(registry *chronicle.Registry) (*chronicle.Client, error) {
    return chronicle.NewClient(chronicle.WithRegistry(registry), chronicle.WithEventTypeGenerationValidation(true))
}
```
