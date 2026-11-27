// SPDX-FileCopyrightText: 2026 Tomi P. Hakala
// SPDX-License-Identifier: LGPL-2.1-or-later

package resampler

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
)

// Acceptance tests for the real-time callback reuse chain described in the
// streaming contract: callers pre-allocate from EstimateOutput, write with
// ProcessInto, drain with Flush, and Reset before starting an unrelated stream
// on the same instance. The signals are generated locally (sines and pulse
// trains), so no external fixtures are needed.
//
// Four properties are pinned, each on both precision paths and, where
// relevant, on both the New(...) multi-stage pipeline and the direct engine
// (NewEngine/NewEngineFloat32):
//
//  1. ErrBufferTooSmall is atomic: no filter state advances on failure and a
//     retry on a larger buffer is bit-identical to a single successful call.
//  2. Multi-channel streams recover every channel's tail through FlushMulti,
//     including on the parallel path, and parallel output matches serial.
//  3. Flush is terminal: a second Flush/FlushMulti is an empty no-op, a later
//     Process matches a fresh instance, and Reset makes the instance behave
//     exactly like a newly constructed one.
//  4. Normal-path invariants (length, time alignment, startup latency) are
//     unchanged relative to a fresh-instance reference.

const (
	// acceptanceChunkIn is the per-callback input chunk used by the streaming
	// tests: 10 ms at 48 kHz, a typical real-time audio callback size.
	acceptanceChunkIn = 480

	// acceptanceChunks is how many chunks make up a test stream (~0.5 s).
	acceptanceChunks = 50

	// acceptancePulsePeriod spaces the impulse train far enough apart that the
	// filter ring-down of one impulse never reaches the next one.
	acceptancePulsePeriod = 240
)

// into64 is the caller-owned float64 output surface shared by
// constantRateResampler (New path) and SimpleResampler (engine path).
type into64 interface {
	EstimateOutput(inputLen int) int
	ProcessInto(input, output []float64) (int, error)
	Reset()
}

// makeSine builds a deterministic sine burst at the given rate.
func makeSine(n int, rate, freq, amplitude float64, phase float64) []float64 {
	out := make([]float64, n)
	for i := range out {
		out[i] = amplitude * math.Sin(2*math.Pi*freq*float64(i)/rate+phase)
	}
	return out
}

// makePulseTrain builds a unit-impulse train: a 1.0 sample every
// acceptancePulsePeriod positions, zero elsewhere. Impulses make both sample
// counts and time-alignment (peak position) easy to observe.
func makePulseTrain(n int) []float64 {
	out := make([]float64, n)
	for i := 0; i < n; i += acceptancePulsePeriod {
		out[i] = 1.0
	}
	return out
}

// assertFloat64Equal fails if two float64 streams differ in length or in any
// sample.
func assertFloat64Equal(t *testing.T, label string, got, want []float64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: length %d != want %d", label, len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s: sample %d differs: got %v want %v", label, i, got[i], want[i])
		}
	}
}

// assertFloat32Equal is the float32 counterpart of assertFloat64Equal.
func assertFloat32Equal(t *testing.T, label string, got, want []float32) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: length %d != want %d", label, len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s: sample %d differs: got %v want %v", label, i, got[i], want[i])
		}
	}
}

// referenceStream64 runs a complete float64 stream on a fresh resampler
// (ProcessInto per chunk plus a terminal Flush) and returns every emitted
// sample. It is the oracle the failure/retry tests compare against.
func referenceStream64(t *testing.T, r into64, chunks [][]float64) []float64 {
	t.Helper()
	var out []float64
	for _, chunk := range chunks {
		buf := make([]float64, r.EstimateOutput(len(chunk)))
		n, err := r.ProcessInto(chunk, buf)
		if err != nil {
			t.Fatalf("reference ProcessInto: %v", err)
		}
		out = append(out, buf[:n]...)
	}
	type flusher interface{ Flush() ([]float64, error) }
	f, ok := r.(flusher)
	if !ok {
		t.Fatalf("reference resampler %T has no Flush", r)
	}
	tail, err := f.Flush()
	if err != nil {
		t.Fatalf("reference Flush: %v", err)
	}
	return append(out, tail...)
}

// TestAcceptance_BufferTooSmall_AtomicAndRetryable drives the exact
// real-time failure/recovery sequence: an undersized output buffer must be
// rejected with ErrBufferTooSmall before any filter state moves, the same
// input must then succeed on a correctly sized buffer, and the recovered
// stream must be bit-identical to a stream that never saw the failure. The
// failure is injected repeatedly (every other chunk) so state corruption
// cannot hide after a single retry.
func TestAcceptance_BufferTooSmall_AtomicAndRetryable(t *testing.T) {
	cases := []struct {
		name            string
		inRate, outRate float64
		quality         QualityPreset
	}{
		{"48to16_medium", 48000, 16000, QualityMedium}, // multi-stage downsample
		{"44.1to48_high", 44100, 48000, QualityHigh},   // non-integer upsample
		{"48to96_low", 48000, 96000, QualityLow},       // integer upsample
		{"48to44.1_quick", 48000, 44100, QualityQuick}, // cubic stage
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			chunks := make([][]float64, acceptanceChunks)
			for i := range chunks {
				chunks[i] = makeSine(acceptanceChunkIn, tc.inRate, 440, 0.6, 0)
			}

			cfg := &Config{
				InputRate:  tc.inRate,
				OutputRate: tc.outRate,
				Channels:   1,
				Quality:    QualitySpec{Preset: tc.quality},
			}

			// Oracle: fresh instance, every call succeeds.
			refRaw, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			ref, ok := refRaw.(into64)
			if !ok {
				t.Fatalf("New(...) result %T lacks the ProcessInto surface", refRaw)
			}
			want := referenceStream64(t, ref, chunks)

			// Recovery instance: every other chunk first fails against a
			// one-sample buffer, then retries with the estimated size.
			recRaw, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			rec := recRaw.(into64)
			var got []float64
			for i, chunk := range chunks {
				if i%2 == 0 {
					if _, err := rec.ProcessInto(chunk, make([]float64, 1)); !errors.Is(err, ErrBufferTooSmall) {
						t.Fatalf("chunk %d: expected ErrBufferTooSmall, got %v", i, err)
					}
				}
				buf := make([]float64, rec.EstimateOutput(len(chunk)))
				n, err := rec.ProcessInto(chunk, buf)
				if err != nil {
					t.Fatalf("chunk %d retry: %v", i, err)
				}
				got = append(got, buf[:n]...)
			}
			tail, err := recRaw.Flush()
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, tail...)

			assertFloat64Equal(t, "retry-vs-reference after ErrBufferTooSmall", got, want)
		})
	}
}

// TestAcceptance_BufferTooSmall_EngineAndFloat32 extends the atomic-failure
// contract to the direct float64 engine, the native float32 engine, and the
// New-path float32 conversion wrapper. All three must reject before touching
// state and recover bit-identically.
func TestAcceptance_BufferTooSmall_EngineAndFloat32(t *testing.T) {
	const inRate, outRate = 48000.0, 32000.0
	chunks64 := make([][]float64, acceptanceChunks)
	for i := range chunks64 {
		chunks64[i] = makeSine(acceptanceChunkIn, inRate, 440, 0.6, 0)
	}

	t.Run("engine_float64", func(t *testing.T) {
		ref, err := NewEngine(inRate, outRate, QualityMedium)
		if err != nil {
			t.Fatal(err)
		}
		want := referenceStream64(t, ref, chunks64)

		rec, err := NewEngine(inRate, outRate, QualityMedium)
		if err != nil {
			t.Fatal(err)
		}
		var got []float64
		for _, chunk := range chunks64 {
			if _, err := rec.ProcessInto(chunk, make([]float64, 1)); !errors.Is(err, ErrBufferTooSmall) {
				t.Fatalf("expected ErrBufferTooSmall, got %v", err)
			}
			buf := make([]float64, rec.EstimateOutput(len(chunk)))
			n, err := rec.ProcessInto(chunk, buf)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, buf[:n]...)
		}
		tail, err := rec.Flush()
		if err != nil {
			t.Fatal(err)
		}
		assertFloat64Equal(t, "engine float64 retry", append(got, tail...), want)
	})

	t.Run("engine_float32", func(t *testing.T) {
		chunks32 := make([][]float32, len(chunks64))
		for i, c := range chunks64 {
			chunks32[i] = toFloat32(c)
		}

		ref, err := NewEngineFloat32(inRate, outRate, QualityMedium)
		if err != nil {
			t.Fatal(err)
		}
		var want []float32
		for _, chunk := range chunks32 {
			buf := make([]float32, ref.EstimateOutput(len(chunk)))
			n, err := ref.ProcessInto(chunk, buf)
			if err != nil {
				t.Fatal(err)
			}
			want = append(want, buf[:n]...)
		}
		wantTail, err := ref.Flush()
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, wantTail...)

		rec, err := NewEngineFloat32(inRate, outRate, QualityMedium)
		if err != nil {
			t.Fatal(err)
		}
		var got []float32
		for _, chunk := range chunks32 {
			if _, err := rec.ProcessInto(chunk, make([]float32, 1)); !errors.Is(err, ErrBufferTooSmall) {
				t.Fatalf("expected ErrBufferTooSmall, got %v", err)
			}
			buf := make([]float32, rec.EstimateOutput(len(chunk)))
			n, err := rec.ProcessInto(chunk, buf)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, buf[:n]...)
		}
		gotTail, err := rec.Flush()
		if err != nil {
			t.Fatal(err)
		}
		assertFloat32Equal(t, "engine float32 retry", append(got, gotTail...), want)
	})

	t.Run("newpath_float32", func(t *testing.T) {
		chunks32 := make([][]float32, len(chunks64))
		for i, c := range chunks64 {
			chunks32[i] = toFloat32(c)
		}

		cfg := &Config{
			InputRate:  inRate,
			OutputRate: outRate,
			Channels:   1,
			Quality:    QualitySpec{Preset: QualityMedium},
		}
		refRaw, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		ref := refRaw.(processFloat32IntoResampler)
		var want []float32
		for _, chunk := range chunks32 {
			buf := make([]float32, ref.EstimateOutput(len(chunk)))
			n, err := ref.ProcessFloat32Into(chunk, buf)
			if err != nil {
				t.Fatal(err)
			}
			want = append(want, buf[:n]...)
		}
		wantTail, err := refRaw.Flush()
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, toFloat32(wantTail)...)

		recRaw, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		rec := recRaw.(processFloat32IntoResampler)
		var got []float32
		for _, chunk := range chunks32 {
			if _, err := rec.ProcessFloat32Into(chunk, make([]float32, 1)); !errors.Is(err, ErrBufferTooSmall) {
				t.Fatalf("expected ErrBufferTooSmall, got %v", err)
			}
			buf := make([]float32, rec.EstimateOutput(len(chunk)))
			n, err := rec.ProcessFloat32Into(chunk, buf)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, buf[:n]...)
		}
		gotTail, err := recRaw.Flush()
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, toFloat32(gotTail)...)
		assertFloat32Equal(t, "New-path float32 retry", got, want)
	})
}

// TestAcceptance_MultiChannel_TailPerChannel verifies that after ProcessMulti
// every channel recovers its own filter tail through FlushMulti: no channel is
// silently drained, each channel's Process+Flush content equals an independent
// mono reference, and the parallel path matches the serial path sample for
// sample. Distinct per-channel signals make cross-channel leakage visible.
func TestAcceptance_MultiChannel_TailPerChannel(t *testing.T) {
	const (
		inRate   = 48000.0
		outRate  = 16000.0
		channels = 3
	)
	n := acceptanceChunks * acceptanceChunkIn

	channelInputs := make([][]float64, channels)
	monoRefs := make([][]float64, channels)
	for ch := range channels {
		// Different frequency and phase per channel so a swapped or shared
		// channel state produces immediate, obvious mismatches.
		channelInputs[ch] = makeSine(n, inRate, 300+float64(ch)*220, 0.5, float64(ch)*math.Pi/3)
		cfg := &Config{
			InputRate:  inRate,
			OutputRate: outRate,
			Channels:   1,
			Quality:    QualitySpec{Preset: QualityHigh},
		}
		mono, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		proc, err := mono.Process(channelInputs[ch])
		if err != nil {
			t.Fatal(err)
		}
		tail, err := mono.Flush()
		if err != nil {
			t.Fatal(err)
		}
		monoRefs[ch] = append(slices.Clone(proc), tail...)
	}

	for _, parallel := range []bool{false, true} {
		t.Run(fmt.Sprintf("parallel=%v", parallel), func(t *testing.T) {
			cfg := &Config{
				InputRate:      inRate,
				OutputRate:     outRate,
				Channels:       channels,
				Quality:        QualitySpec{Preset: QualityHigh},
				EnableParallel: parallel,
			}
			r, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}

			proc, err := r.ProcessMulti(channelInputs)
			if err != nil {
				t.Fatal(err)
			}

			mf, ok := r.(MultiFlusher)
			if !ok {
				t.Fatal("resampler does not implement MultiFlusher")
			}
			tails, err := mf.FlushMulti()
			if err != nil {
				t.Fatal(err)
			}
			if len(tails) != channels {
				t.Fatalf("FlushMulti returned %d channels, want %d", len(tails), channels)
			}

			// Every channel must carry a real, non-empty tail (the FIR delay
			// line always holds samples after n inputs).
			for ch := range channels {
				if len(tails[ch]) == 0 {
					t.Errorf("channel %d: empty flush tail; only channel 0 was drained", ch)
				}
				full := append(slices.Clone(proc[ch]), tails[ch]...)
				assertFloat64Equal(t, fmt.Sprintf("channel %d vs mono reference", ch), full, monoRefs[ch])
			}

			// A second FlushMulti must be terminal: all channels empty.
			again, err := mf.FlushMulti()
			if err != nil {
				t.Fatal(err)
			}
			if len(again) != channels {
				t.Fatalf("second FlushMulti returned %d channels, want %d", len(again), channels)
			}
			for ch, samples := range again {
				if len(samples) != 0 {
					t.Errorf("channel %d: second FlushMulti returned %d samples, want 0", ch, len(samples))
				}
			}
		})
	}

	// Cross-check parallel vs serial directly on identical instances.
	build := func(parallel bool) Resampler {
		r, err := New(&Config{
			InputRate:      inRate,
			OutputRate:     outRate,
			Channels:       channels,
			Quality:        QualitySpec{Preset: QualityHigh},
			EnableParallel: parallel,
		})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	seqR, parR := build(false), build(true)
	seqProc, err := seqR.ProcessMulti(channelInputs)
	if err != nil {
		t.Fatal(err)
	}
	parProc, err := parR.ProcessMulti(channelInputs)
	if err != nil {
		t.Fatal(err)
	}
	seqTail, err := seqR.(MultiFlusher).FlushMulti()
	if err != nil {
		t.Fatal(err)
	}
	parTail, err := parR.(MultiFlusher).FlushMulti()
	if err != nil {
		t.Fatal(err)
	}
	for ch := range channels {
		assertFloat64Equal(t, fmt.Sprintf("parallel-vs-serial proc ch%d", ch), parProc[ch], seqProc[ch])
		assertFloat64Equal(t, fmt.Sprintf("parallel-vs-serial tail ch%d", ch), parTail[ch], seqTail[ch])
	}
}

// TestAcceptance_FlushAndReset_Lifecycle pins the terminal-flush and
// fresh-reset state machine on the New pipeline, including a multi-stage
// configuration: second Flush is empty, post-flush Process matches a fresh
// instance, and Reset makes subsequent output (including the flush tail and
// the reported latency) identical to a brand-new instance.
func TestAcceptance_FlushAndReset_Lifecycle(t *testing.T) {
	cases := []struct {
		name            string
		inRate, outRate float64
		quality         QualityPreset
	}{
		{"48to16_high_multistage", 48000, 16000, QualityHigh},
		{"44.1to48_medium", 44100, 48000, QualityMedium},
		{"48to44.1_quick_cubic", 48000, 44100, QualityQuick},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{
				InputRate:  tc.inRate,
				OutputRate: tc.outRate,
				Channels:   1,
				Quality:    QualitySpec{Preset: tc.quality},
			}
			newR := func() Resampler {
				r, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				return r
			}

			first := makeSine(acceptanceChunks*acceptanceChunkIn, tc.inRate, 440, 0.6, 0)
			second := makePulseTrain(acceptanceChunks * acceptanceChunkIn)

			// Stream A: process then flush twice.
			r := newR()
			latencyBefore := r.GetLatency()
			if _, err := r.Process(first); err != nil {
				t.Fatal(err)
			}
			tail1, err := r.Flush()
			if err != nil {
				t.Fatal(err)
			}
			if len(tail1) == 0 {
				t.Fatal("first Flush after real input returned no tail")
			}
			tail2, err := r.Flush()
			if err != nil {
				t.Fatal(err)
			}
			if len(tail2) != 0 {
				t.Fatalf("second Flush returned %d samples, want 0", len(tail2))
			}

			// After a terminal flush, processing a new stream must match a
			// fresh instance sample for sample.
			fresh := newR()
			gotProc, err := r.Process(slices.Clone(second))
			if err != nil {
				t.Fatal(err)
			}
			wantProc, err := fresh.Process(slices.Clone(second))
			if err != nil {
				t.Fatal(err)
			}
			assertFloat64Equal(t, "post-flush Process vs fresh", gotProc, wantProc)
			gotTail, err := r.Flush()
			if err != nil {
				t.Fatal(err)
			}
			wantTail, err := fresh.Flush()
			if err != nil {
				t.Fatal(err)
			}
			assertFloat64Equal(t, "post-flush Flush vs fresh", gotTail, wantTail)

			// Reset must make the instance indistinguishable from new.
			r.Reset()
			fresh2 := newR()
			if r.GetLatency() != fresh2.GetLatency() || r.GetLatency() != latencyBefore {
				t.Fatalf("latency after Reset %d != fresh %d (original %d)",
					r.GetLatency(), fresh2.GetLatency(), latencyBefore)
			}
			gotProc2, err := r.Process(slices.Clone(second))
			if err != nil {
				t.Fatal(err)
			}
			wantProc2, err := fresh2.Process(slices.Clone(second))
			if err != nil {
				t.Fatal(err)
			}
			assertFloat64Equal(t, "post-Reset Process vs fresh", gotProc2, wantProc2)
			gotTail2, err := r.Flush()
			if err != nil {
				t.Fatal(err)
			}
			wantTail2, err := fresh2.Flush()
			if err != nil {
				t.Fatal(err)
			}
			assertFloat64Equal(t, "post-Reset Flush vs fresh", gotTail2, wantTail2)
		})
	}
}

// TestAcceptance_FlushReset_EngineFloat32 mirrors the lifecycle test on the
// native float32 engine so both precision paths honor the same state-machine
// contract.
func TestAcceptance_FlushReset_EngineFloat32(t *testing.T) {
	const inRate, outRate = 48000.0, 44100.0
	sig := toFloat32(makePulseTrain(acceptanceChunks * acceptanceChunkIn))

	r, err := NewEngineFloat32(inRate, outRate, QualityHigh)
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := NewEngineFloat32(inRate, outRate, QualityHigh)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := r.Process(toFloat32(makeSine(len(sig), inRate, 440, 0.6, 0))); err != nil {
		t.Fatal(err)
	}
	if tail, err := r.Flush(); err != nil {
		t.Fatal(err)
	} else if len(tail) == 0 {
		t.Fatal("first Flush returned no tail")
	}
	if tail, err := r.Flush(); err != nil {
		t.Fatal(err)
	} else if len(tail) != 0 {
		t.Fatalf("second Flush returned %d samples, want 0", len(tail))
	}

	got, err := r.Process(slices.Clone(sig))
	if err != nil {
		t.Fatal(err)
	}
	want, err := fresh.Process(slices.Clone(sig))
	if err != nil {
		t.Fatal(err)
	}
	assertFloat32Equal(t, "float32 post-flush Process vs fresh", got, want)

	r.Reset()
	fresh2, err := NewEngineFloat32(inRate, outRate, QualityHigh)
	if err != nil {
		t.Fatal(err)
	}
	if r.Latency() != fresh2.Latency() {
		t.Fatalf("float32 latency after Reset %d != fresh %d", r.Latency(), fresh2.Latency())
	}
	got2, err := r.Process(slices.Clone(sig))
	if err != nil {
		t.Fatal(err)
	}
	want2, err := fresh2.Process(slices.Clone(sig))
	if err != nil {
		t.Fatal(err)
	}
	assertFloat32Equal(t, "float32 post-Reset Process vs fresh", got2, want2)
	gotTail, err := r.Flush()
	if err != nil {
		t.Fatal(err)
	}
	wantTail, err := fresh2.Flush()
	if err != nil {
		t.Fatal(err)
	}
	assertFloat32Equal(t, "float32 post-Reset Flush vs fresh", gotTail, wantTail)
}

// TestAcceptance_NormalPath_Invariants confirms the lifecycle work does not
// disturb the healthy path: chunked ProcessInto streaming plus Flush equals a
// one-shot Process+Flush in total length and content, the impulse peak stays
// time-aligned to p*ratio, and the reported startup deficit is the measured
// gap between inputs consumed and outputs emitted at stream start.
func TestAcceptance_NormalPath_Invariants(t *testing.T) {
	cases := []struct {
		name            string
		inRate, outRate float64
		quality         QualityPreset
	}{
		{"48to16", 48000, 16000, QualityHigh},
		{"44.1to48", 44100, 48000, QualityHigh},
		{"48to96", 48000, 96000, QualityMedium},
		{"48to44.1", 48000, 44100, QualityQuick},
	}

	for _, tc := range cases {
		t.Run(tc.name+"_float64", func(t *testing.T) {
			cfg := &Config{
				InputRate:  tc.inRate,
				OutputRate: tc.outRate,
				Channels:   1,
				Quality:    QualitySpec{Preset: tc.quality},
			}
			// One-shot reference.
			oneShot, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			full := makePulseTrain(acceptanceChunks * acceptanceChunkIn)
			refProc, err := oneShot.Process(slices.Clone(full))
			if err != nil {
				t.Fatal(err)
			}
			refTail, err := oneShot.Flush()
			if err != nil {
				t.Fatal(err)
			}
			reference := append(slices.Clone(refProc), refTail...)

			// Chunked ProcessInto path.
			streamRaw, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			stream := streamRaw.(into64)
			latency := streamRaw.GetLatency()
			if latency < 0 {
				t.Fatalf("negative latency %d", latency)
			}
			var streamed []float64
			var firstOut int
			for i := range acceptanceChunks {
				chunk := full[i*acceptanceChunkIn : (i+1)*acceptanceChunkIn]
				buf := make([]float64, stream.EstimateOutput(len(chunk)))
				n, err := stream.ProcessInto(chunk, buf)
				if err != nil {
					t.Fatal(err)
				}
				if i == 0 {
					firstOut = n
				}
				streamed = append(streamed, buf[:n]...)
			}
			tail, err := streamRaw.Flush()
			if err != nil {
				t.Fatal(err)
			}
			streamed = append(streamed, tail...)
			assertFloat64Equal(t, "chunked vs one-shot", streamed, reference)

			// Time alignment: the first input impulse (input position 0) peaks
			// at output position 0 within one output sample of rounding. The
			// search window stops before the second impulse so the scan cannot
			// lock onto a later pulse of the train.
			window := int(float64(acceptancePulsePeriod) * tc.outRate / tc.inRate)
			window = min(window, len(streamed))
			peak := 0
			for i := range window {
				if math.Abs(streamed[i]) > math.Abs(streamed[peak]) {
					peak = i
				}
			}
			if peak > 1 {
				t.Errorf("first impulse peak at output %d, want 0 (time alignment broken)", peak)
			}

			// Startup deficit: the first chunk emits fewer samples than the
			// steady ratio by approximately the reported latency.
			steady := float64(acceptanceChunkIn) * tc.outRate / tc.inRate
			gap := int(math.Round(steady)) - firstOut
			if gap < 0 || gap > latency+latencyTolerance {
				t.Errorf("startup gap %d not within reported latency %d (+%d tolerance)",
					gap, latency, latencyTolerance)
			}
		})
	}
}

// latencyTolerance bounds how far the measured first-chunk deficit may sit
// below the ceiling-style GetLatency() report (it rounds each stage's
// fractional deficit up, so the measured gap is at most a few samples smaller).
const latencyTolerance = 4
