```go
import (
    chronicle "github.com/cratis/chronicle.go"
)

func optionsSkippingValidation() chronicle.ClientOption {
    return chronicle.WithConnectionString("chronicle://localhost:35000?skipTlsValidation=true")
}
```
