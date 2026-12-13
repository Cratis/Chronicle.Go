// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package wire

import (
	"encoding/binary"
	"math"
	"time"

	"github.com/cratis/chronicle.go/contracts/bcl"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/metadata"
)

// Guid uses .NET's mixed-endian Guid byte layout, then fixed64 little-endian halves.
func Guid(id metadata.CorrelationID) *bcl.Guid {
	data := [16]byte(id)
	data[0], data[1], data[2], data[3] = data[3], data[2], data[1], data[0]
	data[4], data[5] = data[5], data[4]
	data[6], data[7] = data[7], data[6]
	return &bcl.Guid{Lo: binary.LittleEndian.Uint64(data[:8]), Hi: binary.LittleEndian.Uint64(data[8:])}
}

func Correlation(value *bcl.Guid) metadata.CorrelationID {
	var data [16]byte
	if value == nil {
		return metadata.CorrelationID(data)
	}
	binary.LittleEndian.PutUint64(data[:8], value.Lo)
	binary.LittleEndian.PutUint64(data[8:], value.Hi)
	data[0], data[1], data[2], data[3] = data[3], data[2], data[1], data[0]
	data[4], data[5] = data[5], data[4]
	data[6], data[7] = data[7], data[6]
	return metadata.CorrelationID(data)
}

// tick is the .NET TimeSpan resolution.
const tick = 100 * time.Nanosecond

var timeSpanUnits = map[bcl.TimeSpanScale]time.Duration{
	bcl.TimeSpanScale_DAYS: 24 * time.Hour, bcl.TimeSpanScale_HOURS: time.Hour, bcl.TimeSpanScale_MINUTES: time.Minute,
	bcl.TimeSpanScale_SECONDS: time.Second, bcl.TimeSpanScale_MILLISECONDS: time.Millisecond, bcl.TimeSpanScale_TICKS: tick,
}

// TimeSpan encodes a duration as protobuf-net's bcl.TimeSpan in ticks. Sub-tick
// precision is truncated, as .NET cannot represent it.
func TimeSpan(value time.Duration) *bcl.TimeSpan {
	return &bcl.TimeSpan{Value: int64(value / tick), Scale: bcl.TimeSpanScale_TICKS}
}

// Duration decodes protobuf-net's bcl.TimeSpan in any scale. A nil value is zero.
// TimeSpan.MinValue/MaxValue and values beyond time.Duration's range saturate.
func Duration(value *bcl.TimeSpan) (time.Duration, error) {
	if value == nil {
		return 0, nil
	}
	unit, ok := timeSpanUnits[value.Scale]
	switch {
	case value.Scale == bcl.TimeSpanScale_MINMAX && value.Value == 1:
		return math.MaxInt64, nil
	case value.Scale == bcl.TimeSpanScale_MINMAX && value.Value == -1:
		return math.MinInt64, nil
	case !ok:
		return 0, faults.ErrProtocol
	case value.Value > int64(math.MaxInt64/unit):
		return math.MaxInt64, nil
	case value.Value < int64(math.MinInt64/unit):
		return math.MinInt64, nil
	}
	return time.Duration(value.Value) * unit, nil
}

// DateTimeOffset truncates sub-100ns precision and preserves the numeric offset.
func DateTimeOffset(value time.Time) string {
	return value.Truncate(100 * time.Nanosecond).Format("2006-01-02T15:04:05.0000000-07:00")
}
