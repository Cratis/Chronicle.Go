// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"time"

	contracts "github.com/cratis/chronicle.go/contracts/projections"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/projections"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Polling bounds for a projection registration the kernel applies in the
// background, as in the .NET client's WaitForAcceptedRegistration.
const (
	projectionRegistrationFirstPoll = 50 * time.Millisecond
	projectionRegistrationMaxPoll   = 2 * time.Second
)

// ErrProjectionRegistrationOutcomeUnknown means a failed batch may have applied
// some projections. The status does not identify which projections applied.
var ErrProjectionRegistrationOutcomeUnknown = errors.New("chronicle: projection registration outcome unknown")

// ProjectionRegistrationNotAppliedError reports a failed batch accepted for
// background application. It matches ErrProjectionRegistrationOutcomeUnknown;
// a batch failure does not establish that none of its projections applied.
type ProjectionRegistrationNotAppliedError struct {
	// Reason is the kernel's description of the batch failure, omitted from Error.
	Reason string
}

func (e *ProjectionRegistrationNotAppliedError) Error() string {
	return ErrProjectionRegistrationOutcomeUnknown.Error()
}

// Is preserves an outcome check independent of the server's failure text.
func (e *ProjectionRegistrationNotAppliedError) Is(target error) bool {
	return target == ErrProjectionRegistrationOutcomeUnknown
}

// Projections returns a detached list of this store's immutable compiled
// definitions. Use QueryProjection for kernel-executed, unregistered PDL queries.
func (s *EventStore) Projections() []projections.Definition {
	return slices.Clone(s.projectionDefinitions())
}
func (s *EventStore) projectionDefinitions() []projections.Definition {
	if s.definitions != nil {
		return s.definitionRoot().snapshot.projections
	}
	if s.projectionSnapshot != nil {
		return s.projectionSnapshot
	}
	if definitions, ok := s.client.storeProjections[s.name]; ok {
		return definitions
	}
	return s.client.projections
}
func (s *EventStore) registerProjections(ctx context.Context, g *generation, root *definitionRoot, full bool) error {
	stage := runtimeStage{name: "projections", kind: runtimeProjectionKind}
	if !full {
		stage.id = root.delta.Identifier()
	}
	return s.definitionStage(ctx, g, root, stage, full, func(ctx context.Context) error {
		request := &contracts.RegisterRequest{EventStore: string(s.name), Owner: contracts.ProjectionOwner_PROJECTION_OWNER_Client, FullSet: full}
		definitions := root.snapshot.projections
		if !full {
			definitions = []projections.Definition{root.delta}
		}
		for _, definition := range definitions {
			request.Projections = append(request.Projections, definition.KernelDefinition())
		}
		if full {
			// The registration is the full set, so graph projections travel in it.
			for _, graph := range root.snapshot.graphs {
				request.Projections = append(request.Projections, graph.Projection())
			}
		}
		registrant, err := projectionSubmissionRegistrant(request)
		if err != nil {
			return err
		}
		request.Registrant = registrant
		response, err := contracts.NewProjectionsClient(s.definitionTransport(g, root, full)).Register(ctx, request, grpc.ForceCodec(projectionRegistrationCodec{}))
		if err != nil {
			return wire.RPCError(err)
		}
		if response == nil {
			return ErrProtocol
		}
		return s.awaitProjectionRegistration(ctx, g, registrant)
	})
}

// Hash the exact payload before assigning the registrant or connection ID. A
// different submission must not change the status of a deduplicated replay.
// At Chronicle 19.261.2 an empty registrant did not retire projections. With
// content registrants the same registrant always submits the same set, so there
// is still nothing to retire. A shared projection ID can acquire this registrant
// and no longer be retired by another application's stable registrant.
func projectionSubmissionRegistrant(request *contracts.RegisterRequest) (string, error) {
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(request)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return "chronicle.go/" + hex.EncodeToString(digest[:16]), nil
}

// Since Chronicle 19.240.0 Register acknowledges acceptance, not application.
// Poll the exact submission until applied. Older kernels apply synchronously
// and report Unimplemented for status.
func (s *EventStore) awaitProjectionRegistration(ctx context.Context, g *generation, registrant string) error {
	client := contracts.NewProjectionsClient(g.transport)
	delay := projectionRegistrationFirstPoll
	for {
		result, err := client.GetRegistrationStatus(ctx, &contracts.GetRegistrationStatusRequest{EventStore: string(s.name), Registrant: registrant})
		if status.Code(err) == codes.Unimplemented {
			return nil
		}
		if err != nil {
			return wire.RPCError(err)
		}
		if result == nil {
			return ErrProtocol
		}
		switch result.GetState() {
		case contracts.RegistrationState_Applied:
			return nil
		case contracts.RegistrationState_Failed:
			return &ProjectionRegistrationNotAppliedError{Reason: result.GetFailure()}
		case contracts.RegistrationState_Pending:
		default:
			return ErrProtocol
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, projectionRegistrationMaxPoll)
	}
}
