// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package secrets_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	contracts "github.com/cratis/chronicle.go/contracts/secrets"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/secrets"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type transport struct {
	method  string
	request proto.Message
	reply   func(any)
	err     error
}

func (c *transport) Invoke(_ context.Context, method string, request, reply any, _ ...grpc.CallOption) error {
	c.method, c.request = method, request.(proto.Message)
	if c.err != nil {
		return c.err
	}
	if c.reply != nil {
		c.reply(reply)
	}
	return nil
}
func (*transport) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("unexpected stream")
}

func newService(t *testing.T, conn *transport) *secrets.Service {
	t.Helper()
	service, err := secrets.New("store", "tenant-a", conn)
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func authorized(reply any) {
	switch r := reply.(type) {
	case *contracts.CommandResult:
		r.IsAuthorized = true
	case *contracts.CommandResult_Boolean:
		r.IsAuthorized = true
	}
}

func TestSetSendsTheScopeAsTheEventStoreNamespaceOrGlobalRequest(t *testing.T) {
	for name, tc := range map[string]struct {
		scope  secrets.Scope
		method string
		want   proto.Message
	}{
		"event store": {secrets.ScopeEventStore, contracts.Secrets_SetSecret_FullMethodName, &contracts.SetSecretRequest{EventStore: "store", Name: "api-key", Value: "v"}},
		"namespace":   {secrets.ScopeNamespace, contracts.Secrets_SetSecret_FullMethodName, &contracts.SetSecretRequest{EventStore: "store", Namespace: "tenant-a", Name: "api-key", Value: "v"}},
		"global":      {secrets.ScopeGlobal, contracts.Secrets_SetGlobalSecret_FullMethodName, &contracts.SetGlobalSecretRequest{Name: "api-key", Value: "v"}},
	} {
		t.Run(name, func(t *testing.T) {
			conn := &transport{reply: authorized}
			if err := newService(t, conn).Set(t.Context(), "api-key", "v", tc.scope); err != nil {
				t.Fatal(err)
			}
			if conn.method != tc.method || !proto.Equal(conn.request, tc.want) {
				t.Fatalf("sent %s %v", conn.method, conn.request)
			}
		})
	}
}

func TestRemoveReportsWhetherTheSecretExisted(t *testing.T) {
	for name, tc := range map[string]struct {
		scope  secrets.Scope
		method string
		want   proto.Message
	}{
		"namespace": {secrets.ScopeNamespace, contracts.Secrets_RemoveSecret_FullMethodName, &contracts.RemoveSecretRequest{EventStore: "store", Namespace: "tenant-a", Name: "n"}},
		"global":    {secrets.ScopeGlobal, contracts.Secrets_RemoveGlobalSecret_FullMethodName, &contracts.RemoveGlobalSecretRequest{Name: "n"}},
	} {
		for _, existed := range []bool{true, false} {
			t.Run(name, func(t *testing.T) {
				conn := &transport{reply: func(reply any) {
					r := reply.(*contracts.CommandResult_Boolean)
					r.IsAuthorized, r.Response = true, existed
				}}
				got, err := newService(t, conn).Remove(t.Context(), "n", tc.scope)
				if err != nil || got != existed || conn.method != tc.method || !proto.Equal(conn.request, tc.want) {
					t.Fatalf("got %v %v, sent %s %v", got, err, conn.method, conn.request)
				}
			})
		}
	}
}

func TestListReturnsNamesScopesAndNoValues(t *testing.T) {
	conn := &transport{reply: func(reply any) {
		r := reply.(*contracts.QueryResult_IEnumerable_SecretInformationResponse)
		r.IsAuthorized = true
		r.Data = []*contracts.SecretInformationResponse{
			{Name: "a", Scope: contracts.SecretScope_EventStore, EventStore: "store", Modified: &contracts.SerializableDateTimeOffset{Value: "2025-03-01T10:00:00.0000000+02:00"}},
			{Name: "b", Scope: contracts.SecretScope_Namespace, Namespace: "tenant-a"},
			{Name: "c", Scope: contracts.SecretScope_Global},
		}
	}}
	got, err := newService(t, conn).List(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(conn.request, &contracts.AllSecretsRequest{EventStore: "store"}) || len(got) != 3 {
		t.Fatalf("sent %v, got %v", conn.request, got)
	}
	if got[0].Name != "a" || got[0].Scope != secrets.ScopeEventStore || !got[0].Modified.Equal(time.Date(2025, 3, 1, 8, 0, 0, 0, time.UTC)) {
		t.Fatalf("first = %+v", got[0])
	}
	if got[1].Scope != secrets.ScopeNamespace || got[1].Namespace != "tenant-a" || got[2].Scope != secrets.ScopeGlobal || !got[2].Modified.IsZero() {
		t.Fatalf("scopes = %+v", got)
	}
}

func TestListRefusesAScopeOrTimeItDoesNotKnow(t *testing.T) {
	for name, item := range map[string]*contracts.SecretInformationResponse{
		"scope": {Name: "a", Scope: contracts.SecretScope(9)},
		"time":  {Name: "a", Modified: &contracts.SerializableDateTimeOffset{Value: "yesterday"}},
	} {
		t.Run(name, func(t *testing.T) {
			conn := &transport{reply: func(reply any) {
				r := reply.(*contracts.QueryResult_IEnumerable_SecretInformationResponse)
				r.IsAuthorized, r.Data = true, []*contracts.SecretInformationResponse{item}
			}}
			if _, err := newService(t, conn).List(t.Context()); !errors.Is(err, faults.ErrProtocol) {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

func TestAFailureNeverCarriesTheValue(t *testing.T) {
	const value = "super-secret-value-123"
	for name, conn := range map[string]*transport{
		"not authorized": {reply: func(any) {}},
		"validation": {reply: func(reply any) {
			r := reply.(*contracts.CommandResult)
			r.IsAuthorized = true
			r.ValidationResults = []*contracts.ValidationResult{{Severity: contracts.ValidationResultSeverity_Error, Message: "The name is not valid."}}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			err := newService(t, conn).Set(t.Context(), "n", value, secrets.ScopeEventStore)
			if err == nil || strings.Contains(err.Error(), value) {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

func TestInvalidArgumentsAreRefusedBeforeAnyCall(t *testing.T) {
	conn := &transport{reply: authorized}
	service := newService(t, conn)
	if err := service.Set(t.Context(), " ", "v", secrets.ScopeEventStore); !errors.Is(err, faults.ErrInvalidConfiguration) {
		t.Fatalf("blank name: %v", err)
	}
	if err := service.Set(t.Context(), "n", "v", secrets.Scope(7)); !errors.Is(err, faults.ErrInvalidConfiguration) {
		t.Fatalf("unknown scope: %v", err)
	}
	if _, err := secrets.New("", "n", conn); !errors.Is(err, faults.ErrInvalidConfiguration) {
		t.Fatalf("store: %v", err)
	}
	if conn.method != "" {
		t.Fatalf("a call was made: %s", conn.method)
	}
}
