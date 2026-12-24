```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type RgISomethingHappened struct {
    Value string `json:"value"`
}

type RgISignatureReactor struct{}

func (*RgISignatureReactor) WithoutContext(event RgISomethingHappened) {

}

func (*RgISignatureReactor) WithContext(event RgISomethingHappened, ec events.Context) {
    _ = ec
}

func (*RgISignatureReactor) Returning(event RgISomethingHappened) RgISomethingHappened {
    return RgISomethingHappened{Value: event.Value}
}

func registerRgISignatureReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RgISomethingHappened](registry, events.WithID("rg-i-something-happened")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*RgISignatureReactor](registry, func() *RgISignatureReactor { return &RgISignatureReactor{} })
}
```
