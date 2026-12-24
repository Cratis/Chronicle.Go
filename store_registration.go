// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/cratis/chronicle.go/contracts/eventstores"
	"github.com/cratis/chronicle.go/contracts/eventtypes"
	"github.com/cratis/chronicle.go/contracts/namespaces"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/serialization"
)

type registrationStage struct {
	name string
	run  func(context.Context) error
}

func (s *EventStore) registerStages(ctx context.Context, g *generation, root *definitionRoot) ([]ArtifactRegistration, error) {
	if s.restricted() {
		return runStages(ctx, s.restrictedStages(g))
	}
	// Refuse the entire pass before sending any definitions to an older kernel.
	if need := kernelcapability.NeedClosesStreamConstraints; !need.Satisfied(g.capabilities) && hasClosingConstraints(root.snapshot.constraints) {
		err := need.Refusal()
		return []ArtifactRegistration{{Name: "constraints", Failure: err}}, err
	}
	if need := kernelcapability.NeedProtectedGenerations; !need.Satisfied(g.capabilities) {
		err := need.Refusal()
		if artifact := s.refuseProtectedGenerationPlans(g, root, err); artifact != "" {
			return []ArtifactRegistration{{Name: artifact, Failure: err}}, err
		}
	}
	full, release := s.joinDefinitionPass(g, root)
	defer release()
	return runStages(ctx, append(s.catalogStages(g), s.definitionRegistrationStages(g, root, full)...))
}

// Capability refusal precedes dispatch, so it is definitive for pending
// additions. Established plans still fail closed and are not rolled back.
func (s *EventStore) refuseProtectedGenerationPlans(g *generation, root *definitionRoot, err error) string {
	var artifact string
	for _, plan := range s.reducerPlansFor(root) {
		if !plan.RequiresGenerationRelease() || plan.IsPassive() {
			continue
		}
		artifact = "reducers"
		s.discardRuntimeStage(g, root, runtimeStage{name: artifact, kind: runtimeReducerKind, id: string(plan.Identifier())}, err)
	}
	for _, plan := range s.reactorPlansFor(root) {
		if !plan.RequiresGenerationRelease() {
			continue
		}
		artifact = "reactors"
		s.discardRuntimeStage(g, root, runtimeStage{name: artifact, kind: runtimeReactorKind, id: string(plan.Identifier())}, err)
	}
	return artifact
}

// catalogStages ensures the store and namespace and registers the event types.
func (s *EventStore) catalogStages(g *generation) []registrationStage {
	stages := []registrationStage{
		{"store", func(ctx context.Context) error {
			return s.sharedStage(ctx, g, "store", func(ctx context.Context) error {
				result, err := eventstores.NewEventStoresClient(g.transport).EnsureEventStore(ctx, &eventstores.EnsureEventStoreRequest{Name: string(s.name)})
				if err != nil {
					return err
				}
				return wire.CheckEnvelope(result)
			})
		}},
	}
	// A rehearsal or branch is not a namespace of its own: the kernel keeps it
	// when the rehearsal is registered or the branch is started, and refuses to
	// ensure a namespace containing '~'. Like .NET's OpenScope, a scoped store
	// runs every other stage without ensuring its namespace.
	if !isScopedNamespace(s.namespace) {
		stages = append(stages, registrationStage{"namespace", func(ctx context.Context) error {
			result, err := namespaces.NewNamespacesClient(g.transport).EnsureNamespace(ctx, &namespaces.EnsureNamespaceRequest{EventStore: string(s.name), Namespace: string(s.namespace)})
			if err != nil {
				return err
			}
			return wire.CheckEnvelope(result)
		}})
	}
	stages = append(stages, registrationStage{"event-types", func(ctx context.Context) error {
		return s.sharedStage(ctx, g, "event-types", func(ctx context.Context) error { return s.registerEventTypes(ctx, g) })
	}})
	return stages
}

func (s *EventStore) definitionRegistrationStages(g *generation, root *definitionRoot, full bool) []registrationStage {
	stages := make([]registrationStage, 0, 4)
	// C# EventStore.RegisterAllArtifacts registers event types and read models
	// first, then constraints and observers.
	var sent map[readmodels.Identifier]bool
	if root.registersDefinitionReadModels() {
		stages = append(stages, registrationStage{"read-models", func(ctx context.Context) error {
			var err error
			sent, err = s.registerReadModels(ctx, g, root, full)
			return err
		}})
	}
	if root.reducerRevision != 0 {
		stages = append(stages, registrationStage{"reducer-models", func(ctx context.Context) error { return s.registerReducerModels(ctx, g, root, sent) }})
	}
	stages = append(stages, registrationStage{"constraints", func(ctx context.Context) error {
		// The kernel upserts by name; older roots only carry a subset of a newer set.
		key := definitionStageKey(s.name, root.constraintRevision, "constraints", false)
		return s.definitionStageWithKey(ctx, g, root, runtimeStage{name: "constraints", kind: runtimeConstraintKind}, key, func(ctx context.Context) error {
			return s.registerConstraints(ctx, g, root)
		})
	}})
	if registersProjections(root.snapshot) {
		stages = append(stages, registrationStage{"projections", func(ctx context.Context) error { return s.registerProjections(ctx, g, root, full) }})
	}
	return stages
}

func (s *EventStore) sharedStage(ctx context.Context, g *generation, name string, run func(context.Context) error) error {
	return s.sharedStageWithKey(ctx, g, name, fmt.Sprintf("%s:%q", name, s.name), run)
}

func (s *EventStore) sharedStageWithKey(ctx context.Context, g *generation, name, key string, run func(context.Context) error) error {
	policy := s.client.config.registrationRetry
	policy.MaxAttempts = 1 // The outer namespace pass owns backoff; no multiplied retry loop.
	outcome := g.registrations.For(key).Run(ctx, g.number, policy, retryRegistration, func(ctx context.Context) ([]ArtifactRegistration, error) {
		err := run(ctx)
		return []ArtifactRegistration{{Name: name, Failure: err}}, err
	})
	return outcome.Failure
}

func (s *EventStore) registerEventTypes(ctx context.Context, g *generation) error {
	request := &eventtypes.RegisterEventTypesRequest{EventStore: string(s.name), DisableValidation: !s.client.config.validateEventTypes}
	registrations := make(map[events.TypeID]*eventtypes.EventTypeRegistration)
	descriptors := s.catalog.Descriptors()
	for _, descriptor := range descriptors {
		var err error
		if ctx, err = nestedProtectionAdmission(ctx, g, descriptor.Schema()); err != nil {
			return err
		}
	}
	for _, descriptor := range descriptors {
		if descriptor.IsHistorical() {
			continue
		}
		ref := descriptor.Ref()
		registration := &eventtypes.EventTypeRegistration{
			Type: &eventtypes.EventType{Id: string(ref.ID), Generation: uint32(ref.Generation), Tombstone: false}, Schema: descriptor.Schema(), EventStore: descriptor.SourceStore(),
			Visibility: registrationVisibility(descriptor.Visibility()),
		}
		registrations[ref.ID] = registration
		request.Types = append(request.Types, registration)
	}
	allowDefaults := !request.DisableValidation || s.client.config.borrowedSubstitute
	if err := addEventTypeGenerations(registrations, descriptors, allowDefaults); err != nil {
		return err
	}
	if !s.client.config.borrowedSubstitute {
		var err error
		if ctx, err = propertyDefaultsAdmission(ctx, g, descriptors); err != nil {
			return err
		}
	}
	for _, registration := range request.Types {
		slices.SortFunc(registration.Generations, func(a, b *eventtypes.EventTypeGenerationDefinition) int {
			return cmp.Compare(a.Generation, b.Generation)
		})
	}
	for _, migration := range s.catalog.Migrations() {
		registration := registrations[migration.EventType]
		registration.Migrations = append(registration.Migrations, &eventtypes.EventTypeMigrationDefinition{FromGeneration: uint32(migration.From), ToGeneration: uint32(migration.To), UpcastJmesPath: migration.UpcastJSON, DowncastJmesPath: migration.DowncastJSON})
	}
	if len(request.Types) == 0 {
		return nil
	}
	result, err := eventtypes.NewEventTypesClient(g.transport).RegisterEventTypes(ctx, request)
	if err != nil {
		return err
	}
	return wire.CheckEnvelope(result)
}

func addEventTypeGenerations(registrations map[events.TypeID]*eventtypes.EventTypeRegistration, descriptors []events.Descriptor, allowDefaults bool) error {
	for _, descriptor := range descriptors {
		ref := descriptor.Ref()
		defaults := descriptor.PropertyDefaults()
		if len(defaults) != 0 && !allowDefaults {
			return fmt.Errorf("%w: event %q generation %d declares property defaults; enable WithEventTypeGenerationValidation(true)", ErrInvalidConfiguration, ref.ID, ref.Generation)
		}
		registration := registrations[ref.ID]
		registration.Generations = append(registration.Generations, &eventtypes.EventTypeGenerationDefinition{
			Generation: uint32(ref.Generation), Schema: descriptor.Schema(), PropertyDefaults: defaults,
		})
	}
	return nil
}

// An older kernel ignores declared defaults and can store the addition without
// them, which a later kernel upgrade does not repair. Refuse registration, before
// any RPC, unless the kernel of the generation being registered on supports them;
// the returned context makes its transport re-check that generation at dispatch.
func propertyDefaultsAdmission(ctx context.Context, g *generation, descriptors []events.Descriptor) (context.Context, error) {
	if !slices.ContainsFunc(descriptors, func(d events.Descriptor) bool { return len(d.PropertyDefaults()) != 0 }) {
		return ctx, nil
	}
	need := kernelcapability.NeedEventPropertyDefaults
	if !need.Satisfied(g.capabilities) {
		return ctx, need.Refusal()
	}
	return kernelcapability.With(ctx, need), nil
}

func registrationVisibility(visibility events.Visibility) eventtypes.EventTypeVisibility {
	switch visibility {
	case events.VisibilityPrivate:
		return eventtypes.EventTypeVisibility_Private
	case events.VisibilityPublic:
		return eventtypes.EventTypeVisibility_Public
	default:
		return eventtypes.EventTypeVisibility_Unspecified
	}
}

// Kernels before 19.32.2 skip protection beneath unprotected maps and on
// collection-valued array elements (Chronicle#4551, #4552) and would store those
// values unprotected. Refuse registration, before any RPC, unless the kernel of
// the generation being registered on is known to apply that metadata; the
// returned context makes its transport re-check that generation at dispatch.
// Each reconnect registers again on its own generation. The refusal is
// deterministic and is not retried.
func nestedProtectionAdmission(ctx context.Context, g *generation, schema string) (context.Context, error) {
	if !serialization.NestedCollectionProtection(schema) {
		return ctx, nil
	}
	need := kernelcapability.NeedNestedCollectionProtection
	if !need.Satisfied(g.capabilities) {
		return ctx, need.Refusal()
	}
	return kernelcapability.With(ctx, need), nil
}
