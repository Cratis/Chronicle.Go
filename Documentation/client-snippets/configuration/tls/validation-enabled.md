```go
import (
    chronicle "github.com/cratis/chronicle.go"
)

func optionsWithValidation() chronicle.ClientOption {
    return chronicle.WithConnectionString("chronicle://my-server:35000?skipTlsValidation=false")
}
```
