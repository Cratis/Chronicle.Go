```go
import (
    "github.com/cratis/chronicle.go/identities"
    "context"
    "github.com/cratis/chronicle.go/metadata"
)

func setForRequest(ctx context.Context, subject, name, userName string) context.Context {
    return metadata.WithIdentity(ctx, identities.Identity{Subject: subject, Name: name, UserName: userName})
}

func currentIdentity(ctx context.Context) identities.Identity {
    return metadata.Identity(ctx)
}
```
