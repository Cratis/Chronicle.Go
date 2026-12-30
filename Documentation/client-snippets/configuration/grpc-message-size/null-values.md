```go
import (
    chronicle "github.com/cratis/chronicle.go"
)

// The Go client always applies a limit: pass the size in bytes. There is no "unlimited" setting.
func messageSizeOptions() []chronicle.ClientOption {
    return []chronicle.ClientOption{
        chronicle.WithMaxReceiveMessageSize(1 << 30),
        chronicle.WithMaxSendMessageSize(1 << 30),
    }
}
```
