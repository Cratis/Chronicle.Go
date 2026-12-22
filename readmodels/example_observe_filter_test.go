// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package readmodels_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/readmodels"
	"google.golang.org/grpc"
)

// observe-filter:start
// Account is a read model for an account's open status.
type Account struct {
	ID   string `json:"id"`
	Open bool   `json:"open"`
}

// observeOpenAccounts reports the open accounts in each received window.
func observeOpenAccounts(ctx context.Context, accounts *readmodels.Reader[Account], report func([]Account)) error {
	windows, err := accounts.Materialized().ObserveInstances(ctx, &readmodels.Window{Take: readmodels.UnlimitedInstances})
	if err != nil {
		return err
	}
	for window, err := range windows.Values() {
		if err != nil {
			return err
		}
		report(slices.DeleteFunc(window, func(account Account) bool { return !account.Open }))
	}
	return nil
}

// observe-filter:end

func TestObserveInstancesFilteredByTheCaller(t *testing.T) {
	model, err := readmodels.Define[Account](readmodels.WithObserver(readmodels.Projection, "accounts"))
	if err != nil {
		t.Fatal(err)
	}
	kernel := &watchKernel{observe: func(r *contracts.ObserveInstancesRequest, stream grpc.ServerStreamingServer[contracts.ObserveInstancesResponse]) error {
		if r.Page != 0 || r.PageSize != math.MaxInt32 {
			t.Errorf("page = %d, size = %d; want page 0, size %d", r.Page, r.PageSize, math.MaxInt32)
		}
		for _, window := range [][]string{
			{`{"id":"a","open":true}`, `{"id":"b","open":false}`},
			{`{"id":"a","open":true}`, `{"id":"b","open":true}`},
			{`{"id":"a","open":false}`, `{"id":"b","open":true}`},
			{`{"id":"a","open":false}`},
		} {
			if err := stream.Send(&contracts.ObserveInstancesResponse{Instances: window}); err != nil {
				return err
			}
		}
		return nil
	}}
	service, ctx := watchFixture(t, kernel, model.Descriptor())
	var reports [][]string
	err = observeOpenAccounts(ctx, readmodels.For(service, model), func(accounts []Account) {
		ids := make([]string, len(accounts))
		for i, account := range accounts {
			ids[i] = account.ID
		}
		reports = append(reports, ids)
	})
	want := [][]string{{"a"}, {"a", "b"}, {"b"}, {}}
	if len(reports) != len(want) {
		t.Fatalf("reported IDs = %v, want %v", reports, want)
	}
	for i, ids := range reports {
		if !slices.Equal(ids, want[i]) {
			t.Errorf("report %d IDs = %v, want %v", i+1, ids, want[i])
		}
	}
	if !errors.Is(err, readmodels.ErrInterrupted) {
		t.Fatalf("observation error = %v, want %v", err, readmodels.ErrInterrupted)
	}
}
