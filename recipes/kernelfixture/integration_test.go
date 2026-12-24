//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package kernelfixture

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/google/uuid"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

const testLabel = "org.cratis.kernelfixture.test"

type customerRegistered struct {
	Name string `json:"name"`
}

func TestConsumerAppendsAndReadsBackThroughTheMappedPort(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	docker := newDockerWitness(t)
	kernel, err := Start(ctx, docker.options()...)
	if err != nil {
		t.Fatal(err)
	}
	closeAfterTest(t, kernel)

	registry := chronicle.NewRegistry()
	if _, err := chronicle.RegisterEvent[customerRegistered](registry, events.WithID("kernel-fixture-customer-registered")); err != nil {
		t.Fatal(err)
	}
	endpoint := url.URL{Scheme: "chronicle", User: url.UserPassword(kernel.Credentials()), Host: kernel.Address()}
	consumer, err := chronicle.Dial(ctx,
		chronicle.WithConnectionString(endpoint.String()),
		chronicle.WithTLS(kernel.TLSConfig()),
		chronicle.WithRegistry(registry),
		chronicle.WithConnectTimeout(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	containersAtClientClose := -1
	if err := kernel.OnClose(func(ctx context.Context) error {
		err := consumer.CloseContext(ctx)
		containersAtClientClose = docker.count(ctx, "running")
		return err
	}); err != nil {
		t.Fatal(errors.Join(err, consumer.Close()))
	}

	store, err := consumer.EventStore(ctx, chronicle.StoreName("kernel-fixture-"+uuid.NewString()))
	if err != nil {
		t.Fatal(err)
	}
	const source = "customer-1"
	result, err := store.EventLog().Append(ctx, source, customerRegistered{Name: "Ada"})
	if err != nil {
		t.Fatal(err)
	}
	if err := result.Err(); err != nil {
		t.Fatal(err)
	}
	history, err := store.EventLog().ReadSource(ctx, source, eventsequences.SourceFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 1 {
		t.Fatalf("read %d events, want 1", len(history))
	}
	var read customerRegistered
	if err := json.Unmarshal(history[0].Content, &read); err != nil {
		t.Fatal(err)
	}
	if read.Name != "Ada" {
		t.Fatalf("read back %+v", read)
	}

	if err := kernel.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if containersAtClientClose != 1 {
		t.Errorf("%d kernels were running when the client had closed, want 1", containersAtClientClose)
	}
	docker.requireNoContainer(t)
}

func TestCanceledStartLeavesNoContainer(t *testing.T) {
	tests := []struct {
		name  string
		hooks func(created func(), cancel func()) testcontainers.ContainerLifecycleHooks
	}{
		{"while Docker creates the container", func(created, cancel func()) testcontainers.ContainerLifecycleHooks {
			return testcontainers.ContainerLifecycleHooks{
				PreCreates:  []testcontainers.ContainerRequestHook{func(context.Context, testcontainers.ContainerRequest) error { cancel(); return nil }},
				PostCreates: []testcontainers.ContainerHook{func(context.Context, testcontainers.Container) error { created(); return nil }},
			}
		}},
		{"while the kernel becomes ready", func(created, cancel func()) testcontainers.ContainerLifecycleHooks {
			return testcontainers.ContainerLifecycleHooks{
				PostStarts: []testcontainers.ContainerHook{func(context.Context, testcontainers.Container) error { created(); cancel(); return nil }},
			}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			docker := newDockerWitness(t)
			created := false
			hooks := testcontainers.WithAdditionalLifecycleHooks(test.hooks(func() { created = true }, cancel))
			kernel, err := Start(ctx, docker.options(hooks)...)
			if !errors.Is(err, context.Canceled) {
				closeAfterTest(t, kernel)
				t.Fatalf("Start = %v, want context.Canceled", err)
			}
			if !created {
				t.Fatalf("Start failed before Docker created a container: %v", err)
			}
			docker.requireNoContainer(t)
		})
	}
}

func TestKernelThatNeverBecomesReadyTimesOutAndLeavesNoContainer(t *testing.T) {
	docker := newDockerWitness(t)
	docker.requireImage(t) // Otherwise a pull could consume the short startup budget.
	started := false
	// The kernel answers 200 on unknown paths, so run a container that never listens.
	options := docker.options(
		testcontainers.WithEntrypoint("sh", "-c", `trap "exit 0" TERM; while :; do sleep 1; done`),
		testcontainers.WithAdditionalLifecycleHooks(testcontainers.ContainerLifecycleHooks{
			PostStarts: []testcontainers.ContainerHook{func(context.Context, testcontainers.Container) error { started = true; return nil }},
		}))
	kernel, err := Start(t.Context(), append(options, WithStartupTimeout(15*time.Second))...)
	if !errors.Is(err, context.DeadlineExceeded) {
		closeAfterTest(t, kernel)
		t.Fatalf("Start = %v, want context.DeadlineExceeded", err)
	}
	if !started {
		t.Fatalf("the startup budget ended before the container ran: %v", err)
	}
	docker.requireNoContainer(t)
}

func TestRepeatedAndConcurrentCloseShareOneShutdown(t *testing.T) {
	docker := newDockerWitness(t)
	kernel, err := Start(t.Context(), docker.options()...)
	if err != nil {
		t.Fatal(err)
	}
	var closers sync.WaitGroup
	for range 4 {
		closers.Go(func() {
			if err := kernel.Close(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	closers.Wait()
	if err := kernel.Close(t.Context()); err != nil {
		t.Error(err)
	}
	docker.requireNoContainer(t)
}

func closeAfterTest(t *testing.T, kernel *Kernel) {
	t.Helper()
	if kernel == nil {
		return
	}
	t.Cleanup(func() {
		if err := kernel.Close(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
}

// dockerWitness asks Docker itself which containers exist for one test's label.
type dockerWitness struct {
	client *testcontainers.DockerClient
	label  string
	image  string
}

func newDockerWitness(t *testing.T) *dockerWitness {
	t.Helper()
	docker, err := testcontainers.NewDockerClientWithOpts(t.Context())
	if err != nil {
		t.Fatalf("these tests require Docker and never skip: %v", err)
	}
	t.Cleanup(func() {
		if err := docker.Close(); err != nil {
			t.Error(err)
		}
	})
	image := os.Getenv("CHRONICLE_KERNELFIXTURE_IMAGE")
	if image == "" {
		image = DefaultImage
	}
	return &dockerWitness{client: docker, label: uuid.NewString(), image: image}
}

func (d *dockerWitness) options(customizers ...testcontainers.ContainerCustomizer) []Option {
	return []Option{WithImage(d.image), func(c *config) {
		c.customizers = append(customizers, testcontainers.WithLabels(map[string]string{testLabel: d.label}))
	}}
}

// count returns -1 when Docker cannot answer, which no assertion accepts.
func (d *dockerWitness) count(ctx context.Context, statuses ...string) int {
	filters := client.Filters{}.Add("label", testLabel+"="+d.label)
	if len(statuses) > 0 {
		filters.Add("status", statuses...)
	}
	found, err := d.client.ContainerList(ctx, client.ContainerListOptions{All: true, Filters: filters})
	if err != nil {
		return -1
	}
	return len(found.Items)
}

func (d *dockerWitness) requireNoContainer(t *testing.T) {
	t.Helper()
	if count := d.count(t.Context()); count != 0 {
		t.Errorf("Docker reports %d containers for this test, want 0", count)
	}
}

func (d *dockerWitness) requireImage(t *testing.T) {
	t.Helper()
	_, err := d.client.ImageInspect(t.Context(), d.image)
	if errdefs.IsNotFound(err) {
		var provider testcontainers.GenericProvider
		if provider, err = testcontainers.ProviderDocker.GetProvider(); err == nil {
			err = errors.Join(provider.PullImage(t.Context(), d.image), provider.Close())
		}
	}
	if err != nil {
		t.Fatal(err)
	}
}
