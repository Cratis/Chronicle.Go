// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle_test

import (
	"context"
	"errors"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/branches"
	"github.com/cratis/chronicle.go/contracts/bcl"
	branchcontracts "github.com/cratis/chronicle.go/contracts/branches"
	"github.com/cratis/chronicle.go/contracts/clients"
	constraintcontracts "github.com/cratis/chronicle.go/contracts/events/constraints"
	"github.com/cratis/chronicle.go/contracts/eventstores"
	"github.com/cratis/chronicle.go/contracts/eventtypes"
	"github.com/cratis/chronicle.go/contracts/namespaces"
	"github.com/cratis/chronicle.go/contracts/sequences"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

// branchKernel records the Branches requests and keeps the branches it started.
type branchKernel struct {
	branchcontracts.UnimplementedBranchesServer
	mu       sync.Mutex
	requests []any
	branches map[string]*branchcontracts.BranchInformationResponse
	failNext string
	appends  []*sequences.AppendRequest
	ensured  []string
}

// scopeRefusingNamespaces ensures namespaces as kernels from 19.240.0 do: a name
// containing the branch separator is refused with the kernel's own message.
type scopeRefusingNamespaces struct {
	namespaces.NamespacesServer
	kernel *branchKernel
}

func (n scopeRefusingNamespaces) EnsureNamespace(_ context.Context, request *namespaces.EnsureNamespaceRequest) (*namespaces.CommandResult, error) {
	n.kernel.mu.Lock()
	defer n.kernel.mu.Unlock()
	n.kernel.ensured = append(n.kernel.ensured, request.Namespace)
	if strings.Contains(request.Namespace, "~") {
		return &namespaces.CommandResult{IsAuthorized: true, ValidationResults: []*namespaces.ValidationResult{{
			Message: "The namespace name must not contain '~'. It separates a namespace from its rehearsals and branches in physical names.",
		}}}, nil
	}
	return &namespaces.CommandResult{IsAuthorized: true}, nil
}

func (k *branchKernel) ensuredNamespaces() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]string(nil), k.ensured...)
}

func (k *branchKernel) appended() []*sequences.AppendRequest {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]*sequences.AppendRequest(nil), k.appends...)
}

func (k *branchKernel) record(request any) *branchcontracts.CommandResult {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.requests = append(k.requests, request)
	if k.failNext != "" {
		message := k.failNext
		k.failNext = ""
		return &branchcontracts.CommandResult{IsAuthorized: true, ExceptionMessages: []string{message}}
	}
	return &branchcontracts.CommandResult{IsAuthorized: true}
}

func (k *branchKernel) setStatus(name, id string, status branchcontracts.BranchStatus) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if branch := k.branches[name+"/"+id]; branch != nil {
		branch.Status = status
	}
}

func (k *branchKernel) StartBranch(_ context.Context, request *branchcontracts.StartBranchRequest) (*branchcontracts.CommandResult, error) {
	result := k.record(request)
	k.mu.Lock()
	defer k.mu.Unlock()
	k.branches[request.Name+"/"+request.Id] = &branchcontracts.BranchInformationResponse{
		Name: request.Name, Id: request.Id, Kind: branchcontracts.BranchKind_Branch, Origin: request.Origin, ForkPoint: 41, Tags: request.Tags,
		LeaseDuration: &bcl.TimeSpan{Value: 2, Scale: bcl.TimeSpanScale_DAYS}, GracePeriod: &bcl.TimeSpan{Value: 7, Scale: bcl.TimeSpanScale_DAYS},
		Started:      &branchcontracts.SerializableDateTimeOffset{Value: "2026-12-12T10:00:00.0000000+01:00"},
		LeaseExpires: &branchcontracts.SerializableDateTimeOffset{Value: "2026-12-14T10:00:00.0000000+01:00"},
		Namespace:    request.Namespace + "~main~abcdefghij", Suffix: "abcdefghij",
	}
	return result, nil
}

func (k *branchKernel) GetBranch(_ context.Context, request *branchcontracts.GetBranchRequest) (*branchcontracts.QueryResult_BranchInformationResponse, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return &branchcontracts.QueryResult_BranchInformationResponse{IsAuthorized: true, Data: k.branches[request.Name+"/"+request.Id]}, nil
}

func (k *branchKernel) GetOpenBranches(_ context.Context, request *branchcontracts.GetOpenBranchesRequest) (*branchcontracts.QueryResult_IEnumerable_BranchInformationResponse, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	rehearsal := &branchcontracts.BranchInformationResponse{Name: request.Name, Id: "Staging", Kind: branchcontracts.BranchKind_Rehearsal, Namespace: "Default~staging"}
	result := &branchcontracts.QueryResult_IEnumerable_BranchInformationResponse{IsAuthorized: true, Data: []*branchcontracts.BranchInformationResponse{rehearsal}}
	for _, branch := range k.branches {
		if branch.Name == request.Name {
			result.Data = append(result.Data, branch)
		}
	}
	return result, nil
}

func (k *branchKernel) RenewBranch(_ context.Context, request *branchcontracts.RenewBranchRequest) (*branchcontracts.CommandResult, error) {
	return k.record(request), nil
}

func (k *branchKernel) DiscardBranch(_ context.Context, request *branchcontracts.DiscardBranchRequest) (*branchcontracts.CommandResult, error) {
	result := k.record(request)
	k.setStatus(request.Name, request.Id, branchcontracts.BranchStatus_Discarded)
	return result, nil
}

func (k *branchKernel) MergeBranch(_ context.Context, request *branchcontracts.MergeBranchRequest) (*branchcontracts.CommandResult, error) {
	result := k.record(request)
	k.setStatus(request.Name, request.Id, branchcontracts.BranchStatus_Merged)
	return result, nil
}

func (k *branchKernel) MergeRehearsal(_ context.Context, request *branchcontracts.MergeRehearsalRequest) (*branchcontracts.CommandResult, error) {
	return k.record(request), nil
}

func (k *branchKernel) RegisterRehearsal(_ context.Context, request *branchcontracts.RegisterRehearsalRequest) (*branchcontracts.CommandResult, error) {
	return k.record(request), nil
}

func (k *branchKernel) recorded() []any {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]any(nil), k.requests...)
}

func protoEqual(got, want any) bool {
	gotMessage, gotOK := got.(proto.Message)
	wantMessage, wantOK := want.(proto.Message)
	return gotOK && wantOK && proto.Equal(gotMessage, wantMessage)
}

func branchesFixture(t *testing.T) (*chronicle.EventStore, *branchKernel) {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	branchesKernel := &branchKernel{branches: map[string]*branchcontracts.BranchInformationResponse{}}
	kernel := &fakeKernel{append: func(_ context.Context, request *sequences.AppendRequest) (*sequences.CommandResult_AppendResponse, error) {
		branchesKernel.mu.Lock()
		defer branchesKernel.mu.Unlock()
		branchesKernel.appends = append(branchesKernel.appends, request)
		return success(request, 42), nil
	}}
	clients.RegisterConnectionServiceServer(server, kernel)
	eventstores.RegisterEventStoresServer(server, kernel)
	eventtypes.RegisterEventTypesServer(server, kernel)
	constraintcontracts.RegisterConstraintsServer(server, kernel)
	namespaces.RegisterNamespacesServer(server, scopeRefusingNamespaces{NamespacesServer: kernel, kernel: branchesKernel})
	sequences.RegisterEventSequencesServer(server, kernel)
	branchcontracts.RegisterBranchesServer(server, branchesKernel)
	done := make(chan struct{})
	t.Cleanup(func() { server.Stop(); _ = listener.Close(); <-done })
	go serveKernelFixture(server, listener, done, t.Error)
	conn, err := grpc.NewClient("passthrough:///branches", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return listener.DialContext(ctx)
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	registry := chronicle.NewRegistry()
	if _, err := chronicle.RegisterEvent[SimulatedPriceChanged](registry); err != nil {
		t.Fatal(err)
	}
	client, err := chronicle.NewClient(chronicle.WithGRPCConnection(conn), chronicle.WithNoAuthentication(), chronicle.WithRegistry(registry))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	store, err := client.EventStore(testContext(t), "shop")
	if err != nil {
		t.Fatal(err)
	}
	return store, branchesKernel
}

var simulationLease = branches.Lease{Duration: 48 * time.Hour, GracePeriod: 7 * 24 * time.Hour}

func TestStartingABranchSendsItsLeaseInTicksAndReadsItBack(t *testing.T) {
	store, kernel := branchesFixture(t)
	branch, err := store.Branches().Start(testContext(t), "Simulation", "42", simulationLease, "what-if")
	if err != nil {
		t.Fatal(err)
	}
	want := &branchcontracts.StartBranchRequest{EventStore: "shop", Namespace: "Default", Name: "Simulation", Id: "42", Origin: "Main", Tags: []string{"what-if"},
		LeaseDuration: &bcl.TimeSpan{Value: 48 * 36_000_000_000, Scale: bcl.TimeSpanScale_TICKS}, GracePeriod: &bcl.TimeSpan{Value: 168 * 36_000_000_000, Scale: bcl.TimeSpanScale_TICKS}}
	if got := kernel.recorded(); len(got) != 1 || !protoEqual(got[0], want) {
		t.Fatalf("requests = %v", got)
	}
	if branch.Reference() != (branches.Reference{Name: "Simulation", ID: "42"}) || branch.Origin() != "Main" || branch.ForkPoint() != 41 || !reflect.DeepEqual(branch.Tags(), []string{"what-if"}) {
		t.Fatalf("branch = %+v", branch)
	}
	if branch.Lease() != simulationLease || branch.Status() != branches.Active || branch.Namespace() != "Default~main~abcdefghij" {
		t.Fatalf("branch = %+v", branch)
	}
	if !branch.LeaseExpires().Equal(time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)) || !branch.Started().Equal(time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)) {
		t.Fatalf("started %v, expires %v", branch.Started(), branch.LeaseExpires())
	}
}

func TestStartingABranchOfARehearsalUsesTheRehearsalAsOrigin(t *testing.T) {
	store, kernel := branchesFixture(t)
	if _, err := store.Branches().StartFromRehearsal(testContext(t), "Staging", "Simulation", "42", simulationLease); err != nil {
		t.Fatal(err)
	}
	if got := kernel.recorded(); len(got) != 1 || got[0].(*branchcontracts.StartBranchRequest).Origin != "Staging" {
		t.Fatalf("requests = %v", got)
	}
}

func TestInvalidBranchInputIsRefusedBeforeReachingTheKernel(t *testing.T) {
	store, kernel := branchesFixture(t)
	ctx := testContext(t)
	for name, call := range map[string]func() error{
		"missing lease": func() error { _, err := store.Branches().Start(ctx, "Simulation", "42", branches.Lease{}); return err },
		"blank id":      func() error { _, err := store.Branches().Start(ctx, "Simulation", " ", simulationLease); return err },
		"reserved rehearsal origin": func() error {
			_, err := store.Branches().StartFromRehearsal(ctx, "Main", "Simulation", "42", simulationLease)
			return err
		},
		"invalid rehearsal registration": func() error { return store.Branches().RegisterRehearsal(ctx, "Production", false) },
		"invalid rehearsal merge":        func() error { return store.Branches().MergeRehearsal(ctx, "staging_1") },
		"invalid rehearsal store": func() error {
			_, err := store.Branches().ForRehearsal(ctx, "")
			return err
		},
	} {
		if err := call(); !errors.Is(err, chronicle.ErrInvalidConfiguration) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if got := kernel.recorded(); len(got) != 0 {
		t.Fatalf("requests = %v", got)
	}
}

func TestGettingAnUnknownBranchReportsItAsNotFound(t *testing.T) {
	store, _ := branchesFixture(t)
	branch, found, err := store.Branches().Get(testContext(t), "Simulation", "unknown")
	if err != nil || found || branch != nil {
		t.Fatalf("branch = %v, found = %v, error = %v", branch, found, err)
	}
}

func TestListingOpenBranchesLeavesOutRehearsals(t *testing.T) {
	store, _ := branchesFixture(t)
	if _, err := store.Branches().Start(testContext(t), "Simulation", "42", simulationLease); err != nil {
		t.Fatal(err)
	}
	open, err := store.Branches().ListOpen(testContext(t), "Simulation")
	if err != nil || len(open) != 1 || open[0].ID() != "42" {
		t.Fatalf("open = %v, error = %v", open, err)
	}
}

func TestBranchCommandsReturnTheBranchAsTheKernelReportsItAfterwards(t *testing.T) {
	store, kernel := branchesFixture(t)
	ctx := testContext(t)
	branch, err := store.Branches().Start(ctx, "Simulation", "42", simulationLease)
	if err != nil {
		t.Fatal(err)
	}
	renewed, err := branch.Renew(ctx)
	if err != nil || renewed.Status() != branches.Active {
		t.Fatalf("renewed = %v, error = %v", renewed, err)
	}
	merged, err := branch.Merge(ctx, 43, 45)
	if err != nil || merged.Status() != branches.Merged || branch.Status() != branches.Active {
		t.Fatalf("merged = %v, error = %v", merged, err)
	}
	discarded, err := branch.Discard(ctx)
	if err != nil || discarded.Status() != branches.Discarded {
		t.Fatalf("discarded = %v, error = %v", discarded, err)
	}
	got := kernel.recorded()
	want := []any{
		&branchcontracts.RenewBranchRequest{EventStore: "shop", Namespace: "Default", Name: "Simulation", Id: "42"},
		&branchcontracts.MergeBranchRequest{EventStore: "shop", Namespace: "Default", Name: "Simulation", Id: "42", SequenceNumbers: []uint64{43, 45}},
		&branchcontracts.DiscardBranchRequest{EventStore: "shop", Namespace: "Default", Name: "Simulation", Id: "42"},
	}
	if len(got) != 4 {
		t.Fatalf("requests = %v", got)
	}
	for i, request := range want {
		if !protoEqual(got[i+1], request) {
			t.Fatalf("request %d = %v, want %v", i+1, got[i+1], request)
		}
	}
}

func TestBranchCommandsReportAFailedEnvelopeAndAVanishedBranch(t *testing.T) {
	store, kernel := branchesFixture(t)
	ctx := testContext(t)
	branch, err := store.Branches().Start(ctx, "Simulation", "42", simulationLease)
	if err != nil {
		t.Fatal(err)
	}
	kernel.mu.Lock()
	kernel.failNext = "branch has expired"
	kernel.mu.Unlock()
	var envelope *chronicle.EnvelopeError
	if _, err = branch.Renew(ctx); !errors.As(err, &envelope) || envelope.ExceptionMessages[0] != "branch has expired" {
		t.Fatal(err)
	}
	kernel.mu.Lock()
	delete(kernel.branches, "Simulation/42")
	kernel.mu.Unlock()
	if _, err = branch.Renew(ctx); !errors.Is(err, branches.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestRehearsalsAreRegisteredAndMergedForTheNamespace(t *testing.T) {
	store, kernel := branchesFixture(t)
	ctx := testContext(t)
	if err := store.Branches().RegisterRehearsal(ctx, "Staging", true); err != nil {
		t.Fatal(err)
	}
	if err := store.Branches().MergeRehearsal(ctx, "Staging"); err != nil {
		t.Fatal(err)
	}
	got := kernel.recorded()
	want := []any{
		&branchcontracts.RegisterRehearsalRequest{EventStore: "shop", Namespace: "Default", Rehearsal: "Staging", AllowMerge: true},
		&branchcontracts.MergeRehearsalRequest{EventStore: "shop", Namespace: "Default", Rehearsal: "Staging"},
	}
	if len(got) != len(want) || !protoEqual(got[0], want[0]) || !protoEqual(got[1], want[1]) {
		t.Fatalf("requests = %v", got)
	}
}

func TestWorkingInARehearsalOrBranchOpensItsScopedNamespace(t *testing.T) {
	store, _ := branchesFixture(t)
	ctx := testContext(t)
	rehearsal, err := store.Branches().ForRehearsal(ctx, "Staging")
	if err != nil || rehearsal.Name() != "shop" || rehearsal.Namespace() != "Default~staging" {
		t.Fatalf("rehearsal = %v, error = %v", rehearsal, err)
	}
	branch, err := store.Branches().Start(ctx, "Simulation", "42", simulationLease)
	if err != nil {
		t.Fatal(err)
	}
	simulation, err := branch.EventStore(ctx)
	if err != nil || simulation.Name() != "shop" || simulation.Namespace() != "Default~main~abcdefghij" {
		t.Fatalf("simulation = %v, error = %v", simulation, err)
	}
}

func TestWorkingInARehearsalOrBranchNeverEnsuresItsScopedNamespace(t *testing.T) {
	store, kernel := branchesFixture(t)
	ctx := testContext(t)
	rehearsal, err := store.Branches().ForRehearsal(ctx, "Staging")
	if err != nil {
		t.Fatal(err)
	}
	branch, err := store.Branches().Start(ctx, "Simulation", "42", simulationLease)
	if err != nil {
		t.Fatal(err)
	}
	simulation, err := branch.EventStore(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, scoped := range []*chronicle.EventStore{rehearsal, simulation} {
		result, err := scoped.EventLog().Append(ctx, "product-1", SimulatedPriceChanged{Price: 9.5})
		if err != nil {
			t.Fatal(err)
		}
		if err = result.Err(); err != nil {
			t.Fatal(err)
		}
	}
	if ensured := kernel.ensuredNamespaces(); !reflect.DeepEqual(ensured, []string{"Default"}) {
		t.Fatalf("ensured namespaces = %v, want only the production namespace", ensured)
	}
	appended := kernel.appended()
	if len(appended) != 2 || appended[0].Namespace != "Default~staging" || appended[1].Namespace != "Default~main~abcdefghij" {
		t.Fatalf("appended = %v", appended)
	}
}
