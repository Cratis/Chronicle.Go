```go
import (
    "context"
    "fmt"

    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

func addBookAndWait(ctx context.Context, store *chronicle.EventStore, book events.SourceID) error {
    appended, err := store.EventLog().AppendWithMetadata(ctx, book, BookAdded{Title: "The Pragmatic Programmer", Isbn: "978-0135957059"})
    if err != nil {
        return err
    }

    // A zero timeout selects the default wait for the observers of the appended event.
    processed, err := appended.WaitForCompletion(ctx, store.Observers(), 0)
    if err != nil {
        return err
    }
    if !processed.IsSuccess() {
        return fmt.Errorf("processing incomplete: timed out=%t, outstanding=%v", processed.TimedOut(), processed.OutstandingObservers())
    }
    return nil
}
```
