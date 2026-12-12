// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle_test

import (
	"context"
	"testing"

	oc "github.com/cratis/chronicle.go/contracts/observation"
	"github.com/cratis/chronicle.go/observation"
	"google.golang.org/protobuf/proto"
)

// Since Chronicle 19.240.0 the kernel accepts every operator command on an
// observer as a job and answers with an additive Accepted outcome, which must
// reach the caller as acceptance instead of failing as a protocol error.
func TestObserverCommandsAcceptedAsJobsReportAcceptance(t *testing.T) {
	ctx := testContext(t)
	for _, tc := range []struct {
		name     string
		response proto.Message
		run      func(*observation.Service) (bool, error)
	}{
		{"FastForward", &oc.FastForwardResponse{Outcome: oc.FastForwardOutcome_FAST_FORWARD_OUTCOME_Accepted}, func(o *observation.Service) (bool, error) {
			v, err := o.FastForward(ctx, "orders", "source-sequence")
			return v.Outcome == observation.FastForwardAccepted, err
		}},
		{"RetryPartition", &oc.RetryPartitionResponse{Outcome: oc.PartitionRecoveryOutcome_PARTITION_RECOVERY_OUTCOME_Accepted}, func(o *observation.Service) (bool, error) {
			v, err := o.RetryPartition(ctx, "orders", "source-sequence", "customer/1")
			return v == observation.RecoveryAccepted, err
		}},
		{"ClearPartitionQuarantine", &oc.ClearPartitionQuarantineResponse{Outcome: oc.ClearPartitionQuarantineOutcome_CLEAR_PARTITION_QUARANTINE_OUTCOME_Accepted}, func(o *observation.Service) (bool, error) {
			v, err := o.ClearPartitionQuarantine(ctx, "orders", "source-sequence", "customer/1", true)
			return v.Outcome == observation.QuarantineAccepted, err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := operationsConnection(t, func(_ context.Context, method string, _ proto.Message) (proto.Message, error) {
				if methodName(method) != tc.name {
					t.Errorf("method %s", method)
				}
				return tc.response, nil
			})
			o, _ := operationServices(t, conn)
			accepted, err := tc.run(o)
			if err != nil || !accepted {
				t.Fatalf("accepted=%v err=%v", accepted, err)
			}
		})
	}
}
