```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/google/uuid"
    "fmt"
)

func eventSourceIDConversions() {
    // From a uuid.UUID: common for aggregate-style identifiers.
    fromGUID := events.SourceID(uuid.New().String())

    // From a string: useful for natural keys.
    fromString := events.SourceID("order-42")

    // Generate a new random identifier.
    generated := events.SourceID(uuid.NewString())
    fmt.Println(fromGUID, fromString, generated)
}
```
