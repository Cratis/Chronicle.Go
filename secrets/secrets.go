// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package secrets keeps the write-only secret store of the kernel. A secret is set by name and scope and can be removed
// and listed by name, but no call returns a value: an external service operation names a secret
// (externalservices.WithSecretHeader, externalservices.WithSecretValue) and the kernel looks the value up when it builds
// the request. Values are never logged or put in an error by this package.
package secrets

import (
	"context"
	"fmt"
	"strings"
	"time"

	contracts "github.com/cratis/chronicle.go/contracts/secrets"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/metadata"
	"google.golang.org/grpc"
)

// Scope says who sees a secret. Where several scopes hold the same name, the narrowest wins: namespace, then event
// store, then global.
type Scope uint8

const (
	// ScopeEventStore is a secret of the event store, seen by every namespace of it. It is the zero value.
	ScopeEventStore Scope = iota
	// ScopeNamespace is a secret of the namespace of the client, taking precedence over one of the event store.
	ScopeNamespace
	// ScopeGlobal is a secret seen by every event store, so only an administrator can set or remove it.
	ScopeGlobal
)

// String names the scope.
func (s Scope) String() string {
	switch s {
	case ScopeEventStore:
		return "event store"
	case ScopeNamespace:
		return "namespace"
	case ScopeGlobal:
		return "global"
	}
	return fmt.Sprintf("Scope(%d)", uint8(s))
}

// Description names a stored secret. It carries no value, and there is no way to read one.
type Description struct {
	// Name is the name of the secret.
	Name string
	// Scope is where it is stored.
	Scope Scope
	// Namespace is the namespace of a namespace secret, empty otherwise.
	Namespace string
	// Modified is when it was last set; zero when the kernel did not say.
	Modified time.Time
}

// Service is concurrent-safe, borrows its connection and owns no goroutines. Each call uses its caller's context.
type Service struct {
	store     metadata.StoreName
	namespace metadata.Namespace
	client    contracts.SecretsClient
}

// New constructs a service without I/O. The namespace is the one ScopeNamespace refers to.
func New(store metadata.StoreName, namespace metadata.Namespace, conn grpc.ClientConnInterface) (*Service, error) {
	if strings.TrimSpace(string(store)) == "" || strings.TrimSpace(string(namespace)) == "" || conn == nil {
		return nil, invalid("store, namespace and connection required")
	}
	return &Service{store, namespace, contracts.NewSecretsClient(conn)}, nil
}

// Set stores the secret, replacing one of the same name and scope. The name is 1..200 of letters, digits and
// _ . - @ : and space, and the value 1..65536 characters; the kernel refuses anything else without repeating the value.
func (s *Service) Set(ctx context.Context, name, value string, scope Scope) error {
	if err := s.check(ctx, name, scope); err != nil {
		return err
	}
	var (
		response *contracts.CommandResult
		err      error
	)
	if scope == ScopeGlobal {
		response, err = s.client.SetGlobalSecret(ctx, &contracts.SetGlobalSecretRequest{Name: name, Value: value})
	} else {
		response, err = s.client.SetSecret(ctx, &contracts.SetSecretRequest{EventStore: string(s.store), Namespace: s.namespaceOf(scope), Name: name, Value: value})
	}
	if err != nil {
		return err
	}
	return wire.CheckEnvelope(response)
}

// Remove removes the secret and reports whether it existed.
func (s *Service) Remove(ctx context.Context, name string, scope Scope) (bool, error) {
	if err := s.check(ctx, name, scope); err != nil {
		return false, err
	}
	var (
		response *contracts.CommandResult_Boolean
		err      error
	)
	if scope == ScopeGlobal {
		response, err = s.client.RemoveGlobalSecret(ctx, &contracts.RemoveGlobalSecretRequest{Name: name})
	} else {
		response, err = s.client.RemoveSecret(ctx, &contracts.RemoveSecretRequest{EventStore: string(s.store), Namespace: s.namespaceOf(scope), Name: name})
	}
	if err != nil {
		return false, err
	}
	if err := wire.CheckEnvelope(response); err != nil {
		return false, err
	}
	return response.GetResponse(), nil
}

// List describes every secret the event store sees: its own, those of its namespaces and the global ones. Only names
// and scopes come back.
func (s *Service) List(ctx context.Context) ([]Description, error) {
	if ctx == nil {
		return nil, invalid("context required")
	}
	response, err := s.client.AllSecrets(ctx, &contracts.AllSecretsRequest{EventStore: string(s.store)})
	if err != nil {
		return nil, err
	}
	if err := wire.CheckQueryEnvelope(response); err != nil {
		return nil, err
	}
	out := make([]Description, 0, len(response.GetData()))
	for _, item := range response.GetData() {
		scope, ok := fromContract(item.GetScope())
		if !ok {
			return nil, fmt.Errorf("%w: unknown secret scope %d", faults.ErrProtocol, item.GetScope())
		}
		description := Description{Name: item.GetName(), Scope: scope, Namespace: item.GetNamespace()}
		if text := item.GetModified().GetValue(); text != "" {
			modified, parseErr := time.Parse(time.RFC3339Nano, text)
			if parseErr != nil {
				return nil, fmt.Errorf("%w: secret modified time", faults.ErrProtocol)
			}
			description.Modified = modified
		}
		out = append(out, description)
	}
	return out, nil
}

func (s *Service) check(ctx context.Context, name string, scope Scope) error {
	if ctx == nil {
		return invalid("context required")
	}
	if strings.TrimSpace(name) == "" {
		return invalid("secret name required")
	}
	if scope > ScopeGlobal {
		return invalid("unknown scope")
	}
	return nil
}

func (s *Service) namespaceOf(scope Scope) string {
	if scope == ScopeNamespace {
		return string(s.namespace)
	}
	return ""
}

func fromContract(scope contracts.SecretScope) (Scope, bool) {
	switch scope {
	case contracts.SecretScope_Global:
		return ScopeGlobal, true
	case contracts.SecretScope_EventStore:
		return ScopeEventStore, true
	case contracts.SecretScope_Namespace:
		return ScopeNamespace, true
	}
	return 0, false
}

func invalid(message string) error {
	return fmt.Errorf("%w: secrets %s", faults.ErrInvalidConfiguration, message)
}
