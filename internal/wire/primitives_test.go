// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package wire_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/cratis/chronicle.go/contracts/bcl"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/metadata"
)

func TestDotNETGuidVector(t *testing.T) {
	id, err := metadata.ParseCorrelationID("00112233-4455-6677-8899-aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	value := wire.Guid(id)
	// Guid.ToByteArray(): 33 22 11 00 55 44 77 66 88 99 aa bb cc dd ee ff.
	if value.Lo != 0x6677445500112233 || value.Hi != 0xffeeddccbbaa9988 {
		t.Fatalf("lo=%x hi=%x", value.Lo, value.Hi)
	}
	if wire.Correlation(value) != id {
		t.Fatal("Guid did not round trip")
	}
}

func TestDateTimeOffsetPreservesOffsetAndTruncates(t *testing.T) {
	value := time.Date(2026, 10, 2, 15, 1, 2, 123456789, time.FixedZone("+02", 2*60*60))
	if got := wire.DateTimeOffset(value); got != "2026-10-02T15:01:02.1234567+02:00" {
		t.Fatal(got)
	}
}

func TestTimeSpanIsSentInTicks(t *testing.T) {
	value := wire.TimeSpan(36*time.Hour + 150*time.Nanosecond)
	if value.Scale != bcl.TimeSpanScale_TICKS || value.Value != 36*36_000_000_000+1 {
		t.Fatalf("%+v", value)
	}
}

func TestDurationReadsEveryTimeSpanScale(t *testing.T) {
	for _, tc := range []struct {
		value *bcl.TimeSpan
		want  time.Duration
	}{
		{nil, 0},
		{&bcl.TimeSpan{Value: 2, Scale: bcl.TimeSpanScale_DAYS}, 48 * time.Hour},
		{&bcl.TimeSpan{Value: 3, Scale: bcl.TimeSpanScale_HOURS}, 3 * time.Hour},
		{&bcl.TimeSpan{Value: -4, Scale: bcl.TimeSpanScale_MINUTES}, -4 * time.Minute},
		{&bcl.TimeSpan{Value: 5, Scale: bcl.TimeSpanScale_SECONDS}, 5 * time.Second},
		{&bcl.TimeSpan{Value: 6, Scale: bcl.TimeSpanScale_MILLISECONDS}, 6 * time.Millisecond},
		{&bcl.TimeSpan{Value: 7, Scale: bcl.TimeSpanScale_TICKS}, 700 * time.Nanosecond},
		{&bcl.TimeSpan{Value: 1, Scale: bcl.TimeSpanScale_MINMAX}, math.MaxInt64},
		{&bcl.TimeSpan{Value: -1, Scale: bcl.TimeSpanScale_MINMAX}, math.MinInt64},
		{&bcl.TimeSpan{Value: 1 << 40, Scale: bcl.TimeSpanScale_DAYS}, math.MaxInt64},
		{&bcl.TimeSpan{Value: -1 << 40, Scale: bcl.TimeSpanScale_DAYS}, math.MinInt64},
	} {
		got, err := wire.Duration(tc.value)
		if err != nil || got != tc.want {
			t.Fatalf("%+v = %v, %v; want %v", tc.value, got, err, tc.want)
		}
	}
	if _, err := wire.Duration(&bcl.TimeSpan{Value: 1, Scale: bcl.TimeSpanScale(9)}); !errors.Is(err, faults.ErrProtocol) {
		t.Fatal(err)
	}
}
