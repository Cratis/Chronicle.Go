// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package kernelcapability

import (
	"context"
	"sync"
)

// GenerationRelease is positive evidence that the kernel supports protected
// generation release. Its zero value carries no evidence.
type GenerationRelease struct{ verified bool }

// GenerationRelease derives the proof from the responding generation's capabilities.
func (c Capabilities) GenerationRelease() GenerationRelease {
	return GenerationRelease{verified: c.ProtectedGenerations}
}

// Verified reports whether the responding generation supports protected release.
func (p GenerationRelease) Verified() bool { return p.verified }

type receiptKey struct{}

// Receipt accepts proof from the transport for one unary RPC method only.
type Receipt struct {
	method string
	mu     sync.Mutex
	proof  GenerationRelease
}

// WithReceipt attaches a fresh receipt to one RPC, preserving caller cancellation.
func WithReceipt(ctx context.Context, method string) (context.Context, *Receipt) {
	r := &Receipt{method: method}
	return context.WithValue(ctx, receiptKey{}, r), r
}

// Record sets the receipt for a successful, eligible dispatch of its method.
// Nested registration RPCs have different methods and cannot fill the receipt.
func Record(ctx context.Context, method string, capabilities Capabilities) {
	r, _ := ctx.Value(receiptKey{}).(*Receipt)
	if r == nil || r.method != method {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.proof = capabilities.GenerationRelease()
}

// GenerationRelease returns the recorded proof, or zero if no evidence arrived.
func (r *Receipt) GenerationRelease() GenerationRelease {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.proof
}
