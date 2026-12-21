// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle_test

import (
	"context"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
)

func TestAppendUsesTheNamedTagRouteOnlyWhenThereAreNamedTags(t *testing.T) {
	for _, tc := range []struct {
		name     string
		enricher events.EventTagEnricher
		wantTag  string
	}{
		{name: "no enrichment configured"},
		{name: "enricher returns no tags", enricher: func(context.Context, events.EventTagContext) ([]events.NamedTag, error) { return nil, nil }},
		{name: "enricher supplies a tag", enricher: func(context.Context, events.EventTagContext) ([]events.NamedTag, error) {
			return []events.NamedTag{{Name: "region", Value: "north"}}, nil
		}, wantTag: "north"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requests := make(chan any, 1)
			kernel := &fakeKernel{
				append: func(_ context.Context, request *sequences.AppendRequest) (*sequences.CommandResult_AppendResponse, error) {
					requests <- request
					return success(request, 0), nil
				},
				named: func(_ context.Context, request *sequences.AppendWithNamedTagsRequest) (*sequences.CommandResult_AppendResponse, error) {
					requests <- request
					return &sequences.CommandResult_AppendResponse{IsAuthorized: true, Response: &sequences.AppendResponse{IsSuccess: true}}, nil
				},
			}
			var options []chronicle.ClientOption
			if tc.enricher != nil {
				options = append(options, chronicle.WithEventTagEnrichers(tc.enricher))
			}
			client, _ := testClient(t, kernel, options...)
			ctx := testContext(t)
			store, err := client.EventStore(ctx, "customers", chronicle.WithNamespace("tenant"))
			if err != nil {
				t.Fatal(err)
			}
			result, err := store.EventLog().Append(ctx, "source", &CustomerRegistered{Name: "Ada"}, eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoCheck()}))
			if err != nil || result.Disposition != eventsequences.Committed {
				t.Fatalf("result=%+v err=%v", result, err)
			}
			select {
			case sent := <-requests:
				if tc.wantTag == "" {
					if request, ok := sent.(*sequences.AppendRequest); !ok || request.GetContent() != `{"name":"Ada"}` {
						t.Fatalf("expected the unchanged append: %T %v", sent, sent)
					}
				} else if request, ok := sent.(*sequences.AppendWithNamedTagsRequest); !ok || len(request.GetNamedTags()) != 1 || request.NamedTags[0].Name != "region" || request.NamedTags[0].Value != tc.wantTag {
					t.Fatalf("expected the enriched append: %T %v", sent, sent)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}
