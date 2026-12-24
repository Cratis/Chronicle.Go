//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/observation"
	"github.com/google/uuid"
)

const (
	partitionRecoveryReactor   = "go-partition-recovery"
	partitionRecoverySource    = "failed-partition"
	partitionRecoveryHealthy   = "healthy-partition"
	partitionRecoveryHealthyID = 4
)

func TestKernelOperationsRetryFailedPartition(t *testing.T) {
	// The fixture lives for at most 60s after startup. The automatic reminder
	// cannot deliver before the explicit retry or stand in for it afterwards.
	f := newPartitionRecoveryKernel(t, 300, 10)
	store, probe := registerPartitionRecoveryReactor(t, f)

	appendSuccessfully(t, f.ctx, store, partitionRecoverySource, OperationsEvent{1})
	waitOperations(t, f.ctx, func() bool {
		failure := partitionRecoveryFailure(t, f.ctx, store)
		return failure != nil && !failure.IsResolved() && len(failure.Attempts()) > 0
	})
	appendSuccessfully(t, f.ctx, store, partitionRecoverySource, OperationsEvent{2})
	appendSuccessfully(t, f.ctx, store, partitionRecoverySource, OperationsEvent{3})
	appendSuccessfully(t, f.ctx, store, partitionRecoveryHealthy, OperationsEvent{partitionRecoveryHealthyID})
	awaitHealthyPartition(t, f.ctx, store, probe)
	if got := probe.handled(); !slices.Equal(got, []int{partitionRecoveryHealthyID}) {
		t.Fatalf("handled while partition was failed: %v; want only the healthy partition", got)
	}
	failure := partitionRecoveryFailure(t, f.ctx, store)
	if failure == nil || failure.IsResolved() || failure.IsQuarantined() || len(failure.Attempts()) != 1 {
		t.Fatal("expected the original retryable failure with one recorded attempt before explicit retry")
	}
	if got := probe.failedPartitionCalls.Load(); got != 1 {
		t.Fatalf("failed partition handler ran %d times before explicit retry; want 1", got)
	}

	probe.healed.Store(true)
	outcome, err := store.Observers().RetryPartition(f.ctx, partitionRecoveryReactor, events.EventLog, partitionRecoverySource)
	if err != nil || outcome != observation.RecoveryAccepted {
		t.Fatalf("retry failed partition: outcome=%v err=%v", outcome, err)
	}
	assertPartitionRecovered(t, f.ctx, store, probe, []int{partitionRecoveryHealthyID, 1, 2, 3})
}

func TestKernelOperationsQuarantinedPartitionRecovery(t *testing.T) {
	// One automatic retry exhausts the budget. A 15s backoff also leaves enough
	// room after clearing the fence to distinguish immediate retry from a reminder.
	f := newPartitionRecoveryKernel(t, 15, 1)
	store, probe := registerPartitionRecoveryReactor(t, f)

	quarantine, stopWaiting := context.WithTimeout(f.ctx, 30*time.Second)
	defer stopWaiting()
	appendSuccessfully(t, quarantine, store, partitionRecoverySource, OperationsEvent{1})
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var failure *observation.FailedPartition
	for {
		failure = partitionRecoveryFailure(t, quarantine, store)
		if failure != nil && failure.IsQuarantined() && !failure.IsResolved() {
			break
		}
		select {
		case <-quarantine.Done():
			t.Fatalf("partition did not quarantine within 30s (handler calls: %d)", probe.failedPartitionCalls.Load())
		case <-ticker.C:
		}
	}
	calls := probe.failedPartitionCalls.Load()
	if calls < 2 {
		t.Fatalf("partition quarantined without a failing retry (handler calls: %d)", calls)
	}
	attempts := len(failure.Attempts())
	outcome, err := store.Observers().RetryPartition(f.ctx, partitionRecoveryReactor, events.EventLog, partitionRecoverySource)
	if err != nil || outcome != observation.RecoveryAccepted {
		t.Fatalf("retry quarantined partition: outcome=%v err=%v", outcome, err)
	}
	// The kernel lets an operator retry a partition that ran out of automatic
	// retries. It keeps the spent budget, so one more failure quarantines again.
	waitOperations(t, f.ctx, func() bool {
		current := partitionRecoveryFailure(t, f.ctx, store)
		return probe.failedPartitionCalls.Load() > calls && current != nil &&
			current.IsQuarantined() && !current.IsResolved() && len(current.Attempts()) > attempts
	})
	if got := probe.handled(); len(got) != 0 {
		t.Fatalf("handled while the partition still failed: %v", got)
	}

	immediate, cancel := context.WithTimeout(f.ctx, 10*time.Second)
	defer cancel()
	probe.healed.Store(true)
	result, err := store.Observers().ClearPartitionQuarantine(immediate, partitionRecoveryReactor, events.EventLog, partitionRecoverySource, true)
	if err != nil || result.Outcome != observation.QuarantineAccepted || !result.RetryRequested || result.RetryOutcome != observation.RecoveryAccepted {
		t.Fatalf("clear partition quarantine with retry: result=%+v err=%v", result, err)
	}
	waitOperations(t, immediate, func() bool { return immediate.Err() == nil && len(probe.handled()) > 0 })
	assertPartitionRecovered(t, f.ctx, store, probe, []int{1})
}

// awaitHealthyPartition reports how long the unaffected partition took, and what
// the observer looked like if it never arrived.
func awaitHealthyPartition(t *testing.T, parent context.Context, store *chronicle.EventStore, probe *partitionRecoveryProbe) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	started := time.Now()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for len(probe.handled()) == 0 {
		select {
		case <-ctx.Done():
			observer, err := store.Observers().Get(parent, partitionRecoveryReactor, events.EventLog)
			t.Fatalf("healthy partition was not handled within %s: failed partition calls=%d observer=%+v err=%v",
				time.Since(started), probe.failedPartitionCalls.Load(), observer, err)
		case <-ticker.C:
		}
	}
	t.Logf("healthy partition handled after %s", time.Since(started))
}

type partitionRecoveryProbe struct {
	healed               atomic.Bool
	failedPartitionCalls atomic.Int32
	mu                   sync.Mutex
	delivered            []int
}

func registerPartitionRecoveryReactor(t *testing.T, f *kernelFixture) (*chronicle.EventStore, *partitionRecoveryProbe) {
	t.Helper()
	probe := &partitionRecoveryProbe{}
	registry := integrationRegistry[OperationsEvent](t)
	if err := chronicle.RegisterReactorHandler(registry, partitionRecoveryReactor, probe.handle); err != nil {
		t.Fatal(err)
	}
	store, err := f.client(registry).EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.WaitForRegistration(f.ctx); err != nil {
		t.Fatal(err)
	}
	// Registration can finish while the kernel is still starting the observer. An
	// event appended then arrives through startup catch-up, and a failure there can
	// hold back unrelated partitions. These cases are about live delivery.
	waitOperations(t, f.ctx, func() bool {
		observer, err := store.Observers().Get(f.ctx, partitionRecoveryReactor, events.EventLog)
		return err == nil && observer.IsSubscribed() && observer.RunningState() == observation.Active
	})
	return store, probe
}

func (p *partitionRecoveryProbe) handle(_ context.Context, e OperationsEvent) error {
	if e.Number != partitionRecoveryHealthyID {
		p.failedPartitionCalls.Add(1)
		if !p.healed.Load() {
			return errors.New("deliberate partition failure")
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.delivered = append(p.delivered, e.Number)
	return nil
}

func (p *partitionRecoveryProbe) handled() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.delivered)
}

func partitionRecoveryFailure(t *testing.T, ctx context.Context, store *chronicle.EventStore) *observation.FailedPartition {
	t.Helper()
	all, err := store.Observers().FailedPartitions(ctx, partitionRecoveryReactor)
	if err != nil {
		t.Fatal(err)
	}
	for _, failure := range all {
		if failure.Partition() == partitionRecoverySource {
			return &failure
		}
	}
	return nil
}

func assertPartitionRecovered(t *testing.T, ctx context.Context, store *chronicle.EventStore, probe *partitionRecoveryProbe, want []int) {
	t.Helper()
	waitOperations(t, ctx, func() bool { return len(probe.handled()) >= len(want) })
	waitOperations(t, ctx, func() bool {
		failure := partitionRecoveryFailure(t, ctx, store)
		return failure == nil || (failure.IsResolved() && !failure.IsQuarantined())
	})
	if got := probe.handled(); !slices.Equal(got, want) {
		t.Fatalf("handled after recovery: got %v, want %v", got, want)
	}
}

// Each case owns a development kernel and a loopback port; the shared integration
// service is never reconfigured or stopped.
func newPartitionRecoveryKernel(t *testing.T, backoff, maxRetries int) *kernelFixture {
	t.Helper()
	for _, key := range []string{"DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG"} {
		if _, set := os.LookupEnv(key); set {
			t.Fatalf("partition recovery requires the local Docker socket; unset %s", key)
		}
	}
	docker := func(ctx context.Context, args ...string) *exec.Cmd {
		return exec.CommandContext(ctx, "docker", append([]string{"--host", "unix:///var/run/docker.sock"}, args...)...)
	}
	startup, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	name := "chronicle-go-partition-" + uuid.NewString()
	const options = "Cratis__Chronicle__Observers__"
	if err := docker(startup, "run", "--detach", "--rm", "--name", name, "--publish", "127.0.0.1::35000",
		"--env", options+"BackoffDelay="+strconv.Itoa(backoff),
		"--env", options+"ExponentialBackoffDelayFactor=1",
		"--env", options+"MaxRetryAttempts="+strconv.Itoa(maxRetries),
		"cratis/chronicle:19.275.0-development").Run(); err != nil {
		t.Fatalf("start disposable partition recovery kernel: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if t.Failed() {
			output, err := docker(ctx, "logs", "--tail", "400", name).CombinedOutput()
			t.Logf("disposable partition recovery kernel log (err=%v):\n%s", err, output)
		}
		if err := docker(ctx, "stop", name).Run(); err != nil {
			t.Errorf("stop disposable partition recovery kernel %s: %v", name, err)
		}
	})
	published, err := docker(startup, "port", name, "35000/tcp").Output()
	if err != nil {
		t.Fatalf("find disposable kernel port: %v", err)
	}
	host, port, err := net.SplitHostPort(strings.TrimSpace(string(published)))
	if _, portErr := strconv.ParseUint(port, 10, 16); err != nil || portErr != nil || host != "127.0.0.1" {
		t.Fatal("disposable kernel did not publish a single loopback port")
	}
	address := net.JoinHostPort(host, port)
	awaitPartitionRecoveryKernel(t, startup, address)
	t.Setenv("CHRONICLE_INTEGRATION_CONNECTION_STRING", "chronicle://"+address)
	return newKernelFixture(t)
}

func awaitPartitionRecoveryKernel(t *testing.T, ctx context.Context, address string) {
	t.Helper()
	// The only target is the disposable loopback kernel with its development certificate.
	transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 2 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+address+"/health", nil)
		if err != nil {
			t.Fatal(err)
		}
		if response, err := client.Do(req); err == nil {
			body, err := io.ReadAll(io.LimitReader(response.Body, 64))
			_ = response.Body.Close()
			if err == nil && response.StatusCode == http.StatusOK && strings.TrimSpace(string(body)) == "Healthy" {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("disposable partition recovery kernel did not become healthy: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}
