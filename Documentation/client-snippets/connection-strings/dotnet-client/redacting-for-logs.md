```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "log/slog"
)

func logConnectionTarget(logger *slog.Logger) error {
    connectionString, err := chronicle.ParseConnectionString("chronicle://clientId:clientSecret@server.example.com:35000")
    if err != nil {
        return err
    }
    // Credentials are redacted in String() and in %+v and %#v formatting.
    logger.Info("Connecting", "connectionString", connectionString.String())
    return nil
}
```
