//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/externalservices"
	"github.com/cratis/chronicle.go/metadata"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcmetadata "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

type GrpcLedgerOpened struct {
	Name string `json:"name"`
}
type GrpcLedgerClosed struct{}

// GrpcLedgerAccount is the shape the gRPC service stores.
type GrpcLedgerAccount struct {
	ID   string `json:"id" chronicle:"key"`
	Name string `json:"name"`
}

type grpcLedgerCall struct {
	Method, Key, Idempotency, Correlation string
	Name                                  string
}

// grpcLedger is a unary gRPC service whose messages exist only as a descriptor set: no generated code.
type grpcLedger struct {
	mu          sync.Mutex
	calls       []grpcLedgerCall
	accounts    map[string]string
	files       *descriptorpb.FileDescriptorSet
	account     protoreflect.MessageDescriptor
	putRequest  protoreflect.MessageDescriptor
	keyRequest  protoreflect.MessageDescriptor
	acknowledge protoreflect.MessageDescriptor
	url         string
}

func stringField(name string, number int32) *descriptorpb.FieldDescriptorProto {
	return &descriptorpb.FieldDescriptorProto{Name: proto.String(name), JsonName: proto.String(name), Number: proto.Int32(number), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()}
}

func newGrpcLedger(t *testing.T) *grpcLedger {
	t.Helper()
	l := &grpcLedger{accounts: map[string]string{}}
	file := &descriptorpb.FileDescriptorProto{
		Name: proto.String("ledger.proto"), Package: proto.String("ledger"), Syntax: proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Account"), Field: []*descriptorpb.FieldDescriptorProto{stringField("id", 1), stringField("name", 2)}},
			{Name: proto.String("PutRequest"), Field: []*descriptorpb.FieldDescriptorProto{stringField("accountId", 1), {Name: proto.String("account"), JsonName: proto.String("account"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".ledger.Account")}}},
			{Name: proto.String("KeyRequest"), Field: []*descriptorpb.FieldDescriptorProto{stringField("accountId", 1)}},
			{Name: proto.String("Ack")},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{{Name: proto.String("Accounts"), Method: []*descriptorpb.MethodDescriptorProto{
			{Name: proto.String("Put"), InputType: proto.String(".ledger.PutRequest"), OutputType: proto.String(".ledger.Ack")},
			{Name: proto.String("Delete"), InputType: proto.String(".ledger.KeyRequest"), OutputType: proto.String(".ledger.Ack")},
			{Name: proto.String("Get"), InputType: proto.String(".ledger.KeyRequest"), OutputType: proto.String(".ledger.Account")},
		}}},
	}
	l.files = &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{file}}
	fd, err := protodesc.NewFile(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	l.account, l.putRequest, l.keyRequest, l.acknowledge = fd.Messages().ByName("Account"), fd.Messages().ByName("PutRequest"), fd.Messages().ByName("KeyRequest"), fd.Messages().ByName("Ack")

	server := grpc.NewServer()
	handler := func(name string, call func(context.Context, *dynamicpb.Message) (proto.Message, error), in protoreflect.MessageDescriptor) grpc.MethodDesc {
		return grpc.MethodDesc{MethodName: name, Handler: func(_ any, ctx context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			request := dynamicpb.NewMessage(in)
			if err := decode(request); err != nil {
				return nil, err
			}
			return call(ctx, request)
		}}
	}
	server.RegisterService(&grpc.ServiceDesc{ServiceName: "ledger.Accounts", HandlerType: (*any)(nil), Metadata: "ledger.proto", Methods: []grpc.MethodDesc{
		handler("Put", l.put, l.putRequest), handler("Delete", l.delete, l.keyRequest), handler("Get", l.get, l.keyRequest),
	}}, struct{}{})
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	host := os.Getenv("CHRONICLE_INTEGRATION_EXTERNAL_HOST")
	if host == "" {
		host = "host.docker.internal"
	}
	_, port, _ := net.SplitHostPort(listener.Addr().String())
	l.url = "http://" + net.JoinHostPort(host, port)
	return l
}

func (l *grpcLedger) record(ctx context.Context, method string, request *dynamicpb.Message) (string, string) {
	incoming, _ := grpcmetadata.FromIncomingContext(ctx)
	first := func(key string) string {
		if values := incoming.Get(key); len(values) > 0 {
			return values[0]
		}
		return ""
	}
	key := request.Get(request.Descriptor().Fields().ByName("accountId")).String()
	call := grpcLedgerCall{Method: method, Key: key, Idempotency: first("idempotency-key"), Correlation: first("x-correlation-id")}
	if account := request.Descriptor().Fields().ByName("account"); account != nil && request.Has(account) {
		call.Name = request.Get(account).Message().Get(l.account.Fields().ByName("name")).String()
	}
	l.calls = append(l.calls, call)
	return key, call.Name
}

func (l *grpcLedger) put(ctx context.Context, request *dynamicpb.Message) (proto.Message, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	key, name := l.record(ctx, "Put", request)
	l.accounts[key] = name
	return dynamicpb.NewMessage(l.acknowledge), nil
}

func (l *grpcLedger) delete(ctx context.Context, request *dynamicpb.Message) (proto.Message, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	key, _ := l.record(ctx, "Delete", request)
	delete(l.accounts, key)
	return dynamicpb.NewMessage(l.acknowledge), nil
}

func (l *grpcLedger) get(ctx context.Context, request *dynamicpb.Message) (proto.Message, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	key, _ := l.record(ctx, "Get", request)
	name, ok := l.accounts[key]
	if !ok {
		return nil, status.Error(codes.NotFound, "no such account")
	}
	response := dynamicpb.NewMessage(l.account)
	response.Set(l.account.Fields().ByName("id"), protoreflect.ValueOfString(key))
	response.Set(l.account.Fields().ByName("name"), protoreflect.ValueOfString(name))
	return response, nil
}

func (l *grpcLedger) count(method, key string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, c := range l.calls {
		if c.Method == method && c.Key == key {
			n++
		}
	}
	return n
}

func (l *grpcLedger) last(method, key string) grpcLedgerCall {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := len(l.calls) - 1; i >= 0; i-- {
		if l.calls[i].Method == method && l.calls[i].Key == key {
			return l.calls[i]
		}
	}
	return grpcLedgerCall{}
}

func (l *grpcLedger) await(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			l.mu.Lock()
			defer l.mu.Unlock()
			t.Fatalf("timed out waiting for %s; calls: %+v", what, l.calls)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestKernelGrpcExternalServiceSinkWritesRemovesAndReadsBack(t *testing.T) {
	f := newKernelFixture(t)
	ledger := newGrpcLedger(t)
	descriptors, err := proto.Marshal(ledger.files)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := f.client(chronicle.NewRegistry()).EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if err = admin.ExternalServices().Register(f.ctx, "Ledger",
		externalservices.GRPC(ledger.url),
		externalservices.WithDescriptorSet(descriptors),
		externalservices.AllowWrites(),
		externalservices.GRPCUpsertWithIdempotency("PutAccount", "ledger.Accounts/Put", "accountId", externalservices.OperationIdempotent, externalservices.WithBodyField("account")),
		externalservices.GRPCRemoveWithIdempotency("DeleteAccount", "ledger.Accounts/Delete", "accountId", externalservices.OperationIdempotent),
		externalservices.GRPCRead("GetAccount", "ledger.Accounts/Get", "accountId")); err != nil {
		t.Fatal(err)
	}

	r := chronicle.NewRegistry()
	opened, err := chronicle.RegisterEvent[GrpcLedgerOpened](r)
	if err != nil {
		t.Fatal(err)
	}
	closed, err := chronicle.RegisterEvent[GrpcLedgerClosed](r)
	if err != nil {
		t.Fatal(err)
	}
	model, err := chronicle.RegisterReadModel[GrpcLedgerAccount](r, readmodels.WithExternalServiceSink("Ledger", "PutAccount", "GetAccount", readmodels.WithRemoveOperation("DeleteAccount")))
	if err != nil {
		t.Fatal(err)
	}
	if err = r.AddProjection(projections.ModelBound(model, projections.WithIdentifier("grpc-ledger-accounts"), projections.FromEvent(opened), projections.RemovedWith(closed))); err != nil {
		t.Fatal(err)
	}
	store, err := f.client(r).EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.WaitForRegistration(f.ctx); err != nil {
		t.Fatal(err)
	}
	key := uuid.NewString()
	correlation, err := metadata.NewCorrelationID()
	if err != nil {
		t.Fatal(err)
	}
	appendSuccessfully(t, metadata.WithCorrelation(f.ctx, correlation), store, events.SourceID(key), GrpcLedgerOpened{Name: "Ada"})
	ledger.await(t, "upsert", func() bool { return ledger.count("Put", key) >= 1 })
	put := ledger.last("Put", key)
	if put.Name != "Ada" || put.Idempotency == "" || !strings.EqualFold(put.Correlation, correlation.String()) {
		t.Fatalf("upsert %+v, want name Ada, an idempotency-key and correlation %s", put, correlation)
	}

	// The same state again is read back and not written.
	appendSuccessfully(t, f.ctx, store, events.SourceID(key), GrpcLedgerOpened{Name: "Ada"})
	ledger.await(t, "read-back", func() bool { return ledger.count("Get", key) >= 2 })
	time.Sleep(2 * time.Second)
	if got := ledger.count("Put", key); got != 1 {
		t.Fatalf("unchanged state was written again: %d writes", got)
	}

	appendSuccessfully(t, f.ctx, store, events.SourceID(key), GrpcLedgerClosed{})
	ledger.await(t, "remove", func() bool { return ledger.count("Delete", key) >= 1 })
	if del := ledger.last("Delete", key); del.Idempotency == "" || del.Correlation == "" {
		t.Fatalf("remove call %+v", del)
	}
}
