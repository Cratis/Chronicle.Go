```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecDictionarySeriesAssigned struct {
    Slot     string `json:"slot"`
    SeriesId string `json:"seriesId"`
}

type DecDictionarySlotCleared struct {
    Slot string `json:"slot"`
}

type DecDictionarySchedule struct {
    ID             string            `json:"id" chronicle:"key"`
    SeriesBySlot   map[string]string `json:"seriesBySlot"`
}

func decDictionarySchedule(model readmodels.Model[DecDictionarySchedule], assigned events.Type[DecDictionarySeriesAssigned], cleared events.Type[DecDictionarySlotCleared]) (projections.Declaration, error) {
    series := projections.Path[DecDictionarySchedule, map[string]string]("seriesBySlot")
    builder := projections.NewBuilder("dec-dictionary-schedule", model)
    projections.From(builder, assigned, func(from *projections.FromBuilder[DecDictionarySchedule, DecDictionarySeriesAssigned]) {
        slot := projections.KeyFromEvent(projections.Path[DecDictionarySeriesAssigned, string]("slot"))
        projections.Map(from, projections.Entry(series, slot), projections.Path[DecDictionarySeriesAssigned, string]("seriesId"))
    })
    projections.From(builder, cleared, func(from *projections.FromBuilder[DecDictionarySchedule, DecDictionarySlotCleared]) {
        slot := projections.KeyFromEvent(projections.Path[DecDictionarySlotCleared, string]("slot"))
        projections.RemoveKey(from, projections.Entry(series, slot))
    })
    return builder.Build()
}
```
