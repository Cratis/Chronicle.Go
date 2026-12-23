// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package readmodels_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	contracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/readmodels"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// An in-process transport keeps RPCs and retry timers on the same synthetic clock.
// The generated clients still choose the method, reply type and call options.
type retryTransport func(context.Context, string, any, any, ...grpc.CallOption) error

func (f retryTransport) Invoke(ctx context.Context, method string, request, reply any, opts ...grpc.CallOption) error {
	return f(ctx, method, request, reply, opts...)
}

func (retryTransport) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("unexpected stream")
}

func withRetryAfter(value string, opts []grpc.CallOption) {
	for _, opt := range opts {
		if trailer, ok := opt.(grpc.TrailerCallOption); ok {
			*trailer.TrailerAddr = metadata.Pairs("retry-after", value)
		}
	}
}

func retryReader(t *testing.T, call retryTransport) *readmodels.Reader[Person] {
	t.Helper()
	return retryReaderOnConnection(t, call)
}

func retryReaderOnConnection(t *testing.T, conn grpc.ClientConnInterface) *readmodels.Reader[Person] {
	t.Helper()
	model := watchedPerson(t)
	catalog, err := readmodels.NewCatalog(model.Descriptor())
	if err != nil {
		t.Fatal(err)
	}
	service, err := readmodels.New("store", "tenant-a", catalog, conn)
	if err != nil {
		t.Fatal(err)
	}
	return readmodels.For(service, model)
}

func TestReadModelUnavailableThenSuccess(t *testing.T) {
	for _, method := range []string{
		contracts.ReadModels_GetInstanceByKey_FullMethodName,
		contracts.ReadModels_GetAllInstances_FullMethodName,
		contracts.MaterializedReadModels_GetInstances_FullMethodName,
	} {
		t.Run(method, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var attempts int
				reader := retryReader(t, func(_ context.Context, got string, _, reply any, opts ...grpc.CallOption) error {
					if got != method {
						t.Fatalf("RPC = %s, want %s", got, method)
					}
					attempts++
					if attempts == 1 {
						withRetryAfter("2", opts)
						return status.Error(codes.Unavailable, "promotion in progress")
					}
					const document = `{"id":"person","name":"Ada"}`
					switch reply := reply.(type) {
					case *contracts.GetInstanceByKeyResponse:
						reply.ReadModel = document
					case *contracts.GetAllInstancesResponse:
						reply.Instances = []string{document}
					case *contracts.GetInstancesResponse:
						reply.Instances = []string{document}
					}
					return nil
				})
				start := time.Now()
				ctx := t.Context()
				switch method {
				case contracts.ReadModels_GetInstanceByKey_FullMethodName:
					got, err := reader.Get(ctx, "person")
					if err != nil || !got.Exists || got.Value.Name != "Ada" {
						t.Fatalf("read = %+v, %v", got, err)
					}
				case contracts.ReadModels_GetAllInstances_FullMethodName:
					got, err := reader.GetAll(ctx, nil)
					if err != nil || len(got.Instances) != 1 || got.Instances[0].Value.Name != "Ada" {
						t.Fatalf("collection = %+v, %v", got, err)
					}
				case contracts.MaterializedReadModels_GetInstances_FullMethodName:
					got, err := reader.Materialized().GetInstances(ctx, nil)
					if err != nil || len(got) != 1 || got[0].Name != "Ada" {
						t.Fatalf("window = %+v, %v", got, err)
					}
				}
				if elapsed := time.Since(start); attempts != 2 || elapsed < 2*time.Second || elapsed > 2400*time.Millisecond {
					t.Fatalf("attempts = %d, elapsed = %v", attempts, elapsed)
				}
			})
		})
	}
}

func TestReadModelRetryLimitsAndStatus(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "promotion in progress")
	lastUnavailable := status.Error(codes.Unavailable, "still promoting")
	invalid := status.Error(codes.InvalidArgument, "invalid read")
	beforeDispatch := &faults.BeforeDispatch{Cause: unavailable}
	for _, tc := range []struct {
		name       string
		trailers   []string
		deadline   time.Duration
		attempts   int
		minWait    time.Duration
		maxWait    time.Duration
		insideRead time.Duration
		want       error
	}{
		{name: "five attempts even with long RPCs", attempts: 5, insideRead: 11 * time.Second, minWait: 6500 * time.Millisecond, maxWait: 9750 * time.Millisecond, want: lastUnavailable},
		{name: "deadline", trailers: []string{"2"}, deadline: 2 * time.Second, attempts: 1, want: lastUnavailable},
		{name: "other status", attempts: 1, want: invalid},
		{name: "before dispatch", attempts: 1, want: beforeDispatch},
		{name: "wait budget", trailers: []string{"6", "5"}, attempts: 2, minWait: 6 * time.Second, maxWait: 7200 * time.Millisecond, want: lastUnavailable},
		{name: "large valid trailer", trailers: []string{"99999999999999999999"}, attempts: 1, want: lastUnavailable},
		{name: "malformed trailer", trailers: []string{"99999999999999999999x", "11"}, attempts: 2, minWait: 800 * time.Millisecond, maxWait: 1200 * time.Millisecond, want: lastUnavailable},
		{name: "fresh trailer", trailers: []string{"3", "", "11"}, attempts: 3, minWait: 4200 * time.Millisecond, maxWait: 5400 * time.Millisecond, want: lastUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				if tc.deadline > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.deadline)
					defer cancel()
				}
				var attempts int
				reader := retryReader(t, func(_ context.Context, _ string, _, _ any, opts ...grpc.CallOption) error {
					if attempts < len(tc.trailers) && tc.trailers[attempts] != "" {
						withRetryAfter(tc.trailers[attempts], opts)
					}
					attempts++
					time.Sleep(tc.insideRead)
					if attempts == tc.attempts {
						return tc.want
					}
					return unavailable
				})
				start := time.Now()
				_, err := reader.Get(ctx, "person")
				wait := time.Since(start) - time.Duration(attempts)*tc.insideRead
				if attempts != tc.attempts || wait < tc.minWait || wait > tc.maxWait || !errors.Is(err, tc.want) || status.Code(err) != status.Code(tc.want) {
					t.Fatalf("attempts = %d, wait = %v, error = %v (status %v)", attempts, wait, err, status.Code(err))
				}
			})
		})
	}
}

func TestReadModelCancellationWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var attempts int
		reader := retryReader(t, func(context.Context, string, any, any, ...grpc.CallOption) error {
			attempts++
			return status.Error(codes.Unavailable, "promotion in progress")
		})
		start := time.Now()
		done := make(chan error, 1)
		go func() {
			_, err := reader.Get(ctx, "person")
			done <- err
		}()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("read completed before cancellation: %v", err)
		default:
		}
		cancel()
		err := <-done
		if !errors.Is(err, context.Canceled) || status.Code(err) != codes.Canceled || attempts != 1 || time.Since(start) != 0 {
			t.Fatalf("attempts = %d, elapsed = %v, error = %v", attempts, time.Since(start), err)
		}
	})
}

func TestReadDoesNotRetryOnClosedGRPCConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		unavailable := status.Error(codes.Unavailable, "read not ready")
		attempts := 0
		conn, err := grpc.NewClient("passthrough:///memory", grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithUnaryInterceptor(func(context.Context, string, any, any, *grpc.ClientConn, grpc.UnaryInvoker, ...grpc.CallOption) error {
				attempts++
				return unavailable
			}))
		if err != nil {
			t.Fatal(err)
		}
		reader := retryReaderOnConnection(t, conn)
		done := make(chan error, 1)
		go func() {
			_, err := reader.Get(t.Context(), "person")
			done <- err
		}()
		synctest.Wait()
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, unavailable) || status.Code(err) != codes.Unavailable || attempts != 1 {
			t.Fatalf("attempts = %d, error = %v", attempts, err)
		}
	})
}

func TestReadModelSessionDoesNotRetryUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts, cleanups int
		reader := retryReader(t, func(_ context.Context, method string, request, _ any, _ ...grpc.CallOption) error {
			switch method {
			case contracts.ReadModels_GetInstanceByKey_FullMethodName:
				if request.(*contracts.GetInstanceByKeyRequest).SessionId == "" {
					t.Fatal("missing session ID")
				}
				attempts++
				return status.Error(codes.Unavailable, "session read failed")
			case contracts.ReadModels_DehydrateSession_FullMethodName:
				cleanups++
				return nil
			default:
				t.Fatalf("unexpected RPC: %s", method)
				return nil
			}
		})
		session, err := reader.NewSession("person")
		if err != nil {
			t.Fatal(err)
		}
		_, readErr := session.Get(t.Context())
		if err := session.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if status.Code(readErr) != codes.Unavailable || attempts != 1 || cleanups != 1 {
			t.Fatalf("reads = %d, cleanups = %d, error = %v", attempts, cleanups, readErr)
		}
	})
}
