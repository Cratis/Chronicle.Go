```go
import (
    chronicle "github.com/cratis/chronicle.go"
)

func newLargeMessageClient() (*chronicle.Client, error) {
    return chronicle.NewClient(
        chronicle.WithConnectionString("chronicle://localhost:35000"),
        chronicle.WithMaxReceiveMessageSize(200*1024*1024), // 200 MB
        chronicle.WithMaxSendMessageSize(200*1024*1024))    // 200 MB
}
```
