//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	readmodelcontracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/jobs"
	"github.com/cratis/chronicle.go/observation"
	"github.com/cratis/chronicle.go/readmodels"
)

// replayProjection replays an observer and waits for the read-model occurrence
// the replay records.
//
// The kernel removes a successful replay job, so its terminal status can be gone
// before a client sees it. The occurrence is stored only after the rebuilt
// container was promoted without failed partitions, and it outlives the job. An
// unchanged read-back is not evidence, because it can be pre-replay state.
func replayProjection(t *testing.T, f *kernelFixture, store *chronicle.EventStore, model readmodels.Descriptor, observer observation.ID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(f.ctx, time.Minute)
	defer cancel()
	explorer := readmodelcontracts.NewReadModelsClient(f.conn)
	recorded := func() int {
		response, err := explorer.GetOccurrences(ctx, &readmodelcontracts.GetOccurrencesRequest{
			EventStore: string(f.storeName),
			Namespace:  string(chronicle.DefaultNamespace),
			Type:       &readmodelcontracts.ReadModelType{Identifier: string(model.Identifier()), Generation: uint32(model.Generation())},
		})
		if err != nil {
			t.Fatal("replay occurrences unavailable", err)
		}
		count := 0
		for _, occurrence := range response.Occurrences {
			if occurrence.GetObserverId() == string(observer) {
				count++
			}
		}
		return count
	}
	before := recorded()
	handle, err := store.Observers().Replay(ctx, observer, events.EventLog)
	if err != nil {
		t.Fatal(err)
	}
	final, err := store.Jobs().WaitForTerminalOrAbsent(ctx, handle.ID(), 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if final != nil && final.Status() != jobs.CompletedSuccessfully {
		t.Fatalf("replay job %s status=%d", handle.ID(), final.Status())
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for recorded() <= before {
		select {
		case <-ctx.Done():
			t.Fatal("replay recorded no read-model occurrence", ctx.Err())
		case <-ticker.C:
		}
	}
	t.Logf("replay job %s recorded a read-model occurrence", handle.ID())
}
