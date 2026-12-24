```go
import (
    "crypto/tls"
    chronicle "github.com/cratis/chronicle.go"
)

func newClientWithCertificate(certificate tls.Certificate) (*chronicle.Client, error) {
    return chronicle.NewClient(
        chronicle.WithConnectionString("chronicle://localhost:35000"),
        chronicle.WithTLS(&tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{certificate}}))
}
```
