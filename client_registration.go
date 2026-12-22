// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/internal/registration"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RegistrationOutcome records a generation-scoped pass, acknowledged stages,
// failures, attempts and whether a delayed retry is pending. Zero is not success.
type RegistrationOutcome = registration.Outcome

// ArtifactRegistration records a registration-stage acknowledgement or failure.
type ArtifactRegistration = registration.Artifact

// RegistrationError preserves both partial progress and the inspectable cause.
type RegistrationError struct {
	// Outcome is the completed pass; modifying its slices does not affect the client.
	Outcome RegistrationOutcome
}

func (e *RegistrationError) Error() string {
	return fmt.Sprintf("chronicle: registration failed: %v", e.Outcome.Failure)
}

// Unwrap preserves context, envelope and transport error inspection.
func (e *RegistrationError) Unwrap() error { return e.Outcome.Failure }

// WaitForRegistration connects if necessary and joins or starts a required pass
// for this namespace and current generation. Failures are explicit and retryable
// on a later call; successful store-wide definitions are shared across namespaces.
// Definition passes use the generation's lifetime and configured registration retry
// budget. Canceling ctx stops only this caller's wait, not the shared pass.
// A failed reactor Open is reported with its ID while subscription retries continue;
// a later call observes successful readiness once Open recovers.
func (s *EventStore) WaitForRegistration(ctx context.Context) (RegistrationOutcome, error) {
	return s.waitForRegistration(ctx, nil)
}

// Explicit runtime publication retains its caller's authorization context and
// stage-level cancellation outcome; ordinary readiness only waits on owned work.
func (s *EventStore) waitForRegistration(ctx context.Context, addition *runtimeAddition) (RegistrationOutcome, error) {
	for {
		g, attemptCtx, done, err := s.client.acquireRegistrationReady(ctx)
		if err != nil {
			return RegistrationOutcome{}, err
		}
		outcome, err := s.registerWithOwnership(attemptCtx, g, true, addition)
		if err == nil {
			err = g.ctx.Err()
		}
		if err == nil {
			err = attemptCtx.Err()
		}
		retry := g.ctx.Err() != nil && retryReadiness(ctx, err)
		done()
		if !retry {
			return outcome, err
		}
	}
}

// Ready waits for a healthy generation and registrations for cached handles
// captured when called. A pass captured before EvictEventStores may still finish;
// later passes omit detached handles, even if they remain in use. Connect alone
// does not imply artifact readiness. Concurrently created stores carry their own
// barrier. Terminal failures are not retried here.
func (c *Client) Ready(ctx context.Context) error {
	if err := c.requirePrepared("ready", false); err != nil {
		return err
	}
	stores := c.storeSnapshot()
	for {
		g, attemptCtx, done, err := c.acquireRegistrationReady(ctx)
		if err != nil {
			return err
		}
		err = registerStoreSnapshot(attemptCtx, g, stores)
		retry := g.ctx.Err() != nil && retryReadiness(ctx, err)
		done()
		if !retry {
			return err
		}
	}
}

func retryReadiness(ctx context.Context, err error) bool {
	return err != nil && ctx.Err() == nil && !errors.Is(err, ErrNotPrepared) && !errors.Is(err, ErrPreparationInProgress) && !terminalConnectionError(err)
}

func registerStoreSnapshot(ctx context.Context, g *generation, stores []*EventStore) error {
	for _, store := range stores {
		if _, err := store.register(ctx, g); err != nil {
			return err
		}
	}
	if err := g.ctx.Err(); err != nil {
		return err
	}
	return ctx.Err()
}

// acquireReady tolerates a generation disappearing between connection readiness
// and admission. It never retries a dispatched application operation.
func (c *Client) acquireReady(ctx context.Context) (*generation, context.Context, func(), error) {
	for {
		if err := c.connect(ctx, false); err != nil {
			if retryReadiness(ctx, err) {
				continue
			}
			return nil, nil, nil, err
		}
		g, attemptCtx, done, err := c.acquire(ctx)
		if !retryReadiness(ctx, err) {
			return g, attemptCtx, done, err
		}
	}
}

// Explicit registration is caller-owned preparation until final raw admission.
// In particular an application token callback must not retain its own RPC join
// lease while calling Close. Destructive dispatch acquires its short lease only
// after authorization; cancellation still follows the selected generation.
func (c *Client) acquireRegistrationReady(ctx context.Context) (*generation, context.Context, func(), error) {
	g, _, release, err := c.acquireReady(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	release()
	attemptCtx, done := registrationAttemptContext(ctx, g)
	return g, attemptCtx, done, nil
}

func registrationAttemptContext(ctx context.Context, g *generation) (context.Context, func()) {
	attemptCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(g.ctx, cancel)
	return attemptCtx, func() { stop(); cancel() }
}

func (s *EventStore) registerForAdmission(ctx context.Context, g *generation) error {
	attemptCtx, done := registrationAttemptContext(ctx, g)
	defer done()
	if _, err := s.register(attemptCtx, g); err != nil {
		return err
	}
	if err := g.ctx.Err(); err != nil {
		return err
	}
	return attemptCtx.Err()
}

// storeSnapshot is registration membership, never the resource ownership set.
func (c *Client) storeSnapshot() []*EventStore {
	c.mu.Lock()
	stores := make([]*EventStore, 0, len(c.stores)+len(c.restrictedStores))
	for _, store := range c.stores {
		stores = append(stores, store)
	}
	for _, store := range c.restrictedStores {
		stores = append(stores, store)
	}
	c.mu.Unlock()
	sort.Slice(stores, func(i, j int) bool {
		if stores[i].name != stores[j].name {
			return stores[i].name < stores[j].name
		}
		if stores[i].namespace != stores[j].namespace {
			return stores[i].namespace < stores[j].namespace
		}
		return stores[i].mode < stores[j].mode
	})
	return stores
}

func retryRegistration(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
		return true
	default:
		return false
	}
}

func registrationKey(name StoreName, namespace Namespace, revision uint64) string {
	return fmt.Sprintf("namespace:%q:%q:%d", name, namespace, revision)
}

func (s *EventStore) register(ctx context.Context, g *generation) (RegistrationOutcome, error) {
	return s.registerWithReadiness(ctx, g, true)
}

func (s *EventStore) registerWithReadiness(ctx context.Context, g *generation, waitReady bool) (RegistrationOutcome, error) {
	return s.registerWithOwnership(ctx, g, waitReady, nil)
}

func (s *EventStore) registerWithOwnership(ctx context.Context, g *generation, waitReady bool, addition *runtimeAddition) (RegistrationOutcome, error) {
	for {
		if err := ctx.Err(); err != nil {
			return RegistrationOutcome{}, err
		}
		root := s.definitionRoot()
		outcome, err := s.registerRoot(ctx, g, waitReady, root, addition != nil)
		if addition != nil && s.runtimeAdditionFailed(addition) {
			return outcome, err
		}
		if !s.definitionCurrent(root) || errors.Is(err, errDefinitionSuperseded) {
			continue
		}
		return outcome, err
	}
}

func (s *EventStore) registerRoot(ctx context.Context, g *generation, waitReady bool, root *definitionRoot, callerOwned bool) (RegistrationOutcome, error) {
	// Registration is shared by every caller of this generation, whichever one
	// drives it; a gated caller's needs would refuse, and fail, all artifacts.
	// Stages that need a fix track it themselves (nestedProtectionAdmission).
	ctx = kernelcapability.Without(ctx)
	outcome := s.registerDefinitionStages(ctx, g, root, callerOwned)
	if outcome.Failure != nil {
		return outcome, &RegistrationError{Outcome: outcome}
	}
	if s.restricted() {
		return outcome, nil
	}
	// Seeding must follow observer registration sends even during background
	// replay. Without seeds, retain the nonblocking observer startup path.
	hasExternalSubscriptions := len(s.externalSubscriptions()) > 0
	waitReady = s.registrationNeedsReadiness(waitReady, hasExternalSubscriptions)
	if name, err := s.startRegistrationObservers(ctx, g, root, waitReady); err != nil {
		outcome.Failure = err
		outcome.RetryPending = ctx.Err() == nil && g.ctx.Err() == nil
		outcome.Artifacts = append(outcome.Artifacts, ArtifactRegistration{Name: name, Failure: err})
		return outcome, &RegistrationError{Outcome: outcome}
	}
	// C# registers external subscriptions after every observer and before
	// read-model reactors and seeding. Do not use the barrier transport here.
	outcome = s.registerSubscriptionStage(ctx, g, hasExternalSubscriptions, outcome)
	if outcome.Failure != nil {
		return outcome, &RegistrationError{Outcome: outcome}
	}
	if err := s.startReadModelReactors(ctx, g, waitReady); err != nil {
		outcome.Failure = err
		outcome.Artifacts = append(outcome.Artifacts, ArtifactRegistration{Name: "read-model-reactors", Failure: err})
		return outcome, &RegistrationError{Outcome: outcome}
	}
	outcome = s.registerSeedStage(ctx, g, outcome)
	if outcome.Failure != nil {
		return outcome, &RegistrationError{Outcome: outcome}
	}
	return outcome, nil
}

func (s *EventStore) registerDefinitionStages(ctx context.Context, g *generation, root *definitionRoot, callerOwned bool) RegistrationOutcome {
	barrier := g.registrations.For(s.barrierKey(root.revision))
	run := func(ctx context.Context) ([]ArtifactRegistration, error) { return s.registerStages(ctx, g, root) }
	if callerOwned {
		return barrier.Run(ctx, g.number, s.client.config.registrationRetry, retryRegistration, run)
	}
	return barrier.RunShared(ctx, g.number, s.client.config.registrationRetry, retryRegistration, run,
		func(run func(context.Context)) error { return s.client.startRegistration(g, run) })
}

func (s *EventStore) registrationNeedsReadiness(waitReady, hasExternalSubscriptions bool) bool {
	return waitReady || !s.seedDefinition().IsEmpty() || hasExternalSubscriptions
}

func (s *EventStore) startRegistrationObservers(ctx context.Context, g *generation, root *definitionRoot, waitReady bool) (string, error) {
	if err := s.startReactors(ctx, g, root, waitReady); err != nil {
		return "reactors", err
	}
	if err := s.startReducers(ctx, g, root, waitReady); err != nil {
		return "reducers", err
	}
	return "", nil
}

func (s *EventStore) registerSubscriptionStage(ctx context.Context, g *generation, enabled bool, outcome RegistrationOutcome) RegistrationOutcome {
	if !enabled {
		return outcome
	}
	err := s.registerExternalSubscriptions(ctx, g)
	outcome.Artifacts = append(outcome.Artifacts, ArtifactRegistration{Name: "external-subscriptions", Failure: err})
	if err != nil {
		outcome.Failure, outcome.RetryPending = err, retryRegistration(err)
	}
	return outcome
}

func (s *EventStore) registerSeedStage(ctx context.Context, g *generation, outcome RegistrationOutcome) RegistrationOutcome {
	if s.seedDefinition().IsEmpty() {
		return outcome
	}
	seedOutcome := s.registerSeeds(ctx, g)
	outcome.Artifacts = append(outcome.Artifacts, seedOutcome.Artifacts...)
	outcome.Attempts = max(outcome.Attempts, seedOutcome.Attempts)
	outcome.Failure, outcome.RetryPending = seedOutcome.Failure, seedOutcome.RetryPending
	return outcome
}

func (s *EventStore) needsRegistrationReplay(g *generation) bool {
	outcome := g.registrations.For(s.barrierKey(s.definitionRoot().revision)).Snapshot()
	if !outcome.HasRun || outcome.RetryPending {
		return true
	}
	return !s.restricted() && (s.needsSeedRegistration(g) || s.needsExternalSubscriptionRegistration(g))
}

func (c *Client) replayRegistrations(g *generation) {
	timer := time.NewTimer(c.config.registrationRetry.MaximumDelay)
	defer timer.Stop()
	stores := g.initialStores
	g.initialStores = nil
	for {
		for _, store := range stores {
			if g.ctx.Err() != nil {
				return
			}
			if store.needsRegistrationReplay(g) {
				// Ordinary replay starts observer workers without waiting. Seeded
				// stores must await their registration before dispatching seed data.
				_, _ = store.registerWithReadiness(g.ctx, g, false)
			}
		}
		select {
		case <-g.ctx.Done():
			return
		case <-timer.C:
		}
		timer.Reset(c.config.registrationRetry.MaximumDelay)
		stores = c.storeSnapshot()
	}
}
