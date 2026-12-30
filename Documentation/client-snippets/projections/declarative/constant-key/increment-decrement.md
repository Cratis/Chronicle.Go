```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ConstantKeyUserRegistered struct {
    Name string `json:"name"`
}

type ConstantKeyUserLoggedIn struct{}

type ConstantKeyUserLoggedOut struct{}

type ConstantKeySiteStatistics struct {
    ID             string `json:"id" chronicle:"key"`
    TotalUsers     int32  `json:"totalUsers"`
    ActiveSessions int32  `json:"activeSessions"`
}

func constantKeySiteStatistics(
    model readmodels.Model[ConstantKeySiteStatistics],
    registered events.Type[ConstantKeyUserRegistered],
    loggedIn events.Type[ConstantKeyUserLoggedIn],
    loggedOut events.Type[ConstantKeyUserLoggedOut],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("constant-key-site-statistics", model)
    projections.From(builder, registered, func(from *projections.FromBuilder[ConstantKeySiteStatistics, ConstantKeyUserRegistered]) {
        projections.Count(from, projections.Path[ConstantKeySiteStatistics, int32]("totalUsers"))
    }, projections.UsingConstantKey("site"))
    projections.From(builder, loggedIn, func(from *projections.FromBuilder[ConstantKeySiteStatistics, ConstantKeyUserLoggedIn]) {
        projections.Increment(from, projections.Path[ConstantKeySiteStatistics, int32]("activeSessions"))
    }, projections.UsingConstantKey("site"))
    projections.From(builder, loggedOut, func(from *projections.FromBuilder[ConstantKeySiteStatistics, ConstantKeyUserLoggedOut]) {
        projections.Decrement(from, projections.Path[ConstantKeySiteStatistics, int32]("activeSessions"))
    }, projections.UsingConstantKey("site"))
    return builder.Build()
}
```
