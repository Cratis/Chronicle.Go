// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"

	contracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/metadata"
	"github.com/cratis/chronicle.go/readmodels"
)

// ReadModels returns a namespace-bound service and its immutable model catalog.
// Reads retain the store's registration barrier across connection generations.
func (s *EventStore) ReadModels() *readmodels.Service {
	s.client.mu.Lock()
	defer s.client.mu.Unlock()
	if s.latestReaders != nil {
		return s.latestReaders
	}
	return s.readModels
}

func (s *EventStore) initializeReadModels() error {
	snapshot, err := s.client.selectedStoreSnapshot(s.name)
	if err != nil {
		return err
	}
	s.client.mu.Lock()
	s.definitions = s.client.definitions[s.name]
	s.client.mu.Unlock()
	return s.initializeReadModelsFromSnapshot(snapshot)
}

func (s *EventStore) initializeReadModelsFromSnapshot(snapshot registrySnapshot) error {
	s.projectionSnapshot = snapshot.projections
	s.readModelReactorSnapshot = snapshot.readModelReactors
	s.initializeDecisions(snapshot)
	transport := &clientTransport{client: s.client, store: s, decisionSnapshot: s.decisionCatalog}
	replayValidator, err := projectionReplayValidatorFor(snapshot, transport)
	if err != nil {
		return err
	}
	service, err := readmodels.New(s.name, s.namespace, snapshot.models, transport, readmodels.WithReleasedPassiveReader(s.readPassiveReducer), readmodels.WithReducerCollectionReader(s.readReducerCollection), readmodels.WithProjectionReplayValidator(replayValidator), readmodels.WithSnapshotEventCatalog(snapshot.events), readmodels.WithReductionChanges(&s.readModelChanges))
	if err != nil {
		return err
	}
	s.readModels, s.latestReaders = service, service
	if s.definitions != nil {
		s.readerRoot = s.definitions.root
	}
	return nil
}
func (s *EventStore) registerReadModels(ctx context.Context, g *generation, root *definitionRoot, full bool) error {
	return s.definitionStage(ctx, g, root, "read-models", full, func(ctx context.Context) error {
		if !full {
			return s.registerModelDefinitions(ctx, g, root, []readmodels.Descriptor{root.delta.Model()}, nil)
		}
		var graphModels []*contracts.ReadModelDefinition
		for _, graph := range root.snapshot.graphs {
			graphModels = append(graphModels, graph.ReadModel())
		}
		return s.registerModelDefinitions(ctx, g, root, root.snapshot.models.Descriptors(), graphModels)
	})
}

func reducerModelsKey(name StoreName, revision uint64) string {
	return definitionStageKey(name, revision, "reducer-models", false)
}

func (s *EventStore) registerReducerModels(ctx context.Context, g *generation, root *definitionRoot) error {
	return s.definitionStageWithKey(ctx, g, root, "reducer-models", reducerModelsKey(s.name, root.reducerRevision), func(ctx context.Context) error {
		return s.registerModelDefinitions(ctx, g, root, root.reducerModels, nil)
	})
}

func (s *EventStore) registerModelDefinitions(ctx context.Context, g *generation, root *definitionRoot, models []readmodels.Descriptor, graphs []*contracts.ReadModelDefinition) error {
	request := &contracts.RegisterManyRequest{EventStore: string(s.name), Owner: contracts.ReadModelOwner_Client, Source: contracts.ReadModelSource_Code}
	for _, model := range models {
		var err error
		if ctx, err = nestedProtectionAdmission(ctx, g, model.Schema()); err != nil {
			return err
		}
		request.ReadModels = append(request.ReadModels, readModelDefinitionFor(model))
	}
	request.ReadModels = append(request.ReadModels, graphs...)
	result, err := contracts.NewReadModelsClient(s.definitionTransport(g, root, false)).RegisterMany(ctx, request)
	if err != nil {
		return wire.RPCError(err)
	}
	if result == nil {
		return ErrProtocol
	}
	return nil
}

func readModelDefinitionFor(d readmodels.Descriptor) *contracts.ReadModelDefinition {
	sink := d.Sink()
	// Admission already validated canonical UUID text, without exporting a UUID dependency.
	configuration, _ := metadata.ParseCorrelationID(sink.ConfigurationID)
	kind, observer := d.Observer()
	definition := &contracts.ReadModelDefinition{Type: &contracts.ReadModelType{Identifier: string(d.Identifier()), Generation: uint32(d.Generation())}, ContainerName: d.ContainerName(), DisplayName: d.DisplayName(), Schema: d.Schema(), Sink: &contracts.SinkDefinition{ConfigurationId: wire.Guid(configuration), TypeId: string(sink.Type)}, ObserverType: contracts.ReadModelObserverType(kind), ObserverIdentifier: observer}
	for _, path := range d.Indexes() {
		definition.Indexes = append(definition.Indexes, &contracts.IndexDefinition{PropertyPath: path})
	}
	return definition
}
