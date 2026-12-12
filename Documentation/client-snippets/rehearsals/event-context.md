```go
func describe(eventContext events.Context) string {
    switch {
    case eventContext.Branch != nil:
        return fmt.Sprintf("branch %s/%s", eventContext.Branch.Name, eventContext.Branch.ID)
    case eventContext.Rehearsal != "":
        return "rehearsal " + string(eventContext.Rehearsal)
    default:
        return "production"
    }
}
```
