```go
import (
    "github.com/cratis/chronicle.go/serialization"
    chronicle "github.com/cratis/chronicle.go"
)

func newClient() (*chronicle.Client, error) {
    // Go property names are mapped to camelCase JSON names by default; set the policy explicitly if you replace it.
    return chronicle.NewClient(chronicle.WithNamingPolicy(serialization.CamelCase))
}
```
