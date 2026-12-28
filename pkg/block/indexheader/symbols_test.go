// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package indexheader

import (
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"testing"

	"github.com/efficientgo/core/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/fileutil"
	"github.com/prometheus/prometheus/tsdb/index"
)

// symbolsTestCount is deliberately not a multiple of symbolsFactor, so the last group is partial.
const symbolsTestCount = 40*symbolsFactor + 7

// writeSymbolsTestIndex writes a V2 index with symbolsTestCount symbols and returns the
// mmapped index, its symbols table offset and its sorted symbols.
func writeSymbolsTestIndex(t *testing.T) (index.ByteSlice, int, []string) {
	t.Helper()
	ctx := context.Background()
	fn := filepath.Join(t.TempDir(), "index")

	syms := make([]string, 0, symbolsTestCount)
	for i := range symbolsTestCount - 1 {
		syms = append(syms, fmt.Sprintf("sym_%05d", i))
	}
	syms = append(syms, "a")
	slices.Sort(syms)

	w, err := index.NewWriter(ctx, fn)
	testutil.Ok(t, err)
	for _, s := range syms {
		testutil.Ok(t, w.AddSymbol(s))
	}
	// The symbols table does not depend on the series; one series is enough for a valid index.
	testutil.Ok(t, w.AddSeries(storage.SeriesRef(1), labels.FromStrings(syms[0], syms[1])))
	testutil.Ok(t, w.Close())

	f, err := fileutil.OpenMmapFile(fn)
	testutil.Ok(t, err)
	t.Cleanup(func() { _ = f.Close() })
	bs := realByteSlice(f.Bytes())
	toc, err := index.NewTOCFromByteSlice(bs)
	testutil.Ok(t, err)
	return bs, int(toc.Symbols), syms
}

// assertSymbolsMatchPrometheus checks that got returns the same results as Prometheus
// index.Symbols for every symbol, and the same errors for unknown symbols.
func assertSymbolsMatchPrometheus(t *testing.T, bs index.ByteSlice, version, off int, syms []string, got *symbols) {
	t.Helper()
	want, err := index.NewSymbols(bs, version, off)
	testutil.Ok(t, err)
	testutil.Equals(t, want.Size(), got.Size())

	for i, s := range syms {
		wantRef, werr := want.ReverseLookup(s)
		gotRef, gerr := got.ReverseLookup(s)
		testutil.Ok(t, werr)
		testutil.Ok(t, gerr)
		testutil.Equals(t, wantRef, gotRef, "ReverseLookup(%q)", s)
		if version == index.FormatV2 {
			testutil.Equals(t, uint32(i), gotRef)
		}

		wantSym, werr := want.Lookup(wantRef)
		gotSym, gerr := got.Lookup(gotRef)
		testutil.Ok(t, werr)
		testutil.Ok(t, gerr)
		testutil.Equals(t, wantSym, gotSym, "Lookup(%d)", gotRef)
		testutil.Equals(t, s, gotSym)
	}

	for _, s := range []string{"", "0", syms[0] + "\x00", syms[len(syms)/2] + "\x00", syms[len(syms)-1] + "\x00", "zzzz"} {
		if slices.Contains(syms, s) {
			continue
		}
		_, werr := want.ReverseLookup(s)
		_, gerr := got.ReverseLookup(s)
		testutil.NotOk(t, werr)
		testutil.NotOk(t, gerr, "ReverseLookup(%q)", s)
		testutil.Equals(t, werr.Error(), gerr.Error())
	}

	if version == index.FormatV2 {
		for _, o := range []uint32{uint32(len(syms)), uint32(len(syms)) + symbolsFactor, 1 << 31} {
			_, werr := want.Lookup(o)
			_, gerr := got.Lookup(o)
			testutil.NotOk(t, werr)
			testutil.NotOk(t, gerr, "Lookup(%d)", o)
			testutil.Equals(t, werr.Error(), gerr.Error())
		}
	}
}

func TestSymbols_MatchPrometheus(t *testing.T) {
	t.Run("v2", func(t *testing.T) {
		bs, off, syms := writeSymbolsTestIndex(t)
		got, err := newSymbols(bs, index.FormatV2, off)
		testutil.Ok(t, err)
		testutil.Equals(t, len(syms), got.seen)
		assertSymbolsMatchPrometheus(t, bs, index.FormatV2, off, syms, got)

		restored, err := newSymbolsFromOffsets(bs, index.FormatV2, got.off, got.seen, got.offsets)
		testutil.Ok(t, err)
		testutil.Equals(t, got, restored)
		assertSymbolsMatchPrometheus(t, bs, index.FormatV2, off, syms, restored)
	})
	t.Run("v1", func(t *testing.T) {
		f, err := fileutil.OpenMmapFile(filepath.Join("testdata", "index_format_v1", "index"))
		testutil.Ok(t, err)
		t.Cleanup(func() { _ = f.Close() })
		bs := realByteSlice(f.Bytes())
		toc, err := index.NewTOCFromByteSlice(bs)
		testutil.Ok(t, err)
		_, byRef, err := readSymbols(bs, index.FormatV1, int(toc.Symbols))
		testutil.Ok(t, err)
		testutil.Assert(t, len(byRef) > 0)
		syms := slices.Sorted(maps.Values(byRef))

		got, err := newSymbols(bs, index.FormatV1, int(toc.Symbols))
		testutil.Ok(t, err)
		assertSymbolsMatchPrometheus(t, bs, index.FormatV1, int(toc.Symbols), syms, got)

		_, err = newSymbolsFromOffsets(bs, index.FormatV1, got.off, got.seen, got.offsets)
		testutil.NotOk(t, err)
	})
}

func TestNewSymbolsFromOffsets_Validation(t *testing.T) {
	bs, off, _ := writeSymbolsTestIndex(t)
	good, err := newSymbols(bs, index.FormatV2, off)
	testutil.Ok(t, err)
	tableLen := int(binary.BigEndian.Uint32(bs.Range(off, off+symbolsTableLenSize)))
	payloadEnd := off + symbolsTableLenSize + tableLen

	// samples is the input of newSymbolsFromOffsets.
	type samples struct {
		off, seen int
		offsets   []int
	}
	mutate := func(f func(s *samples)) samples {
		s := samples{off: good.off, seen: good.seen, offsets: slices.Clone(good.offsets)}
		f(&s)
		return s
	}
	for name, s := range map[string]samples{
		"negative count":          mutate(func(s *samples) { s.seen = -1 }),
		"count off by one":        mutate(func(s *samples) { s.seen++ }),
		"count of another group":  mutate(func(s *samples) { s.seen += symbolsFactor }),
		"missing offset":          mutate(func(s *samples) { s.offsets = s.offsets[:len(s.offsets)-1] }),
		"extra offset":            mutate(func(s *samples) { s.offsets = append(s.offsets, payloadEnd-1) }),
		"negative table offset":   mutate(func(s *samples) { s.off = -1 }),
		"table offset past end":   mutate(func(s *samples) { s.off = bs.Len() }),
		"table offset shifted":    mutate(func(s *samples) { s.off++ }),
		"first offset wrong":      mutate(func(s *samples) { s.offsets[0]++ }),
		"offsets not increasing":  mutate(func(s *samples) { s.offsets[2] = s.offsets[1] }),
		"offset outside table":    mutate(func(s *samples) { s.offsets[len(s.offsets)-1] = payloadEnd }),
		"offset past byte slice":  mutate(func(s *samples) { s.offsets[len(s.offsets)-1] = bs.Len() + 1 }),
		"no offsets with symbols": mutate(func(s *samples) { s.offsets = nil }),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := newSymbolsFromOffsets(bs, index.FormatV2, s.off, s.seen, s.offsets)
			testutil.NotOk(t, err)
		})
	}

	_, err = newSymbolsFromOffsets(bs, index.FormatV2, good.off, good.seen, slices.Clone(good.offsets))
	testutil.Ok(t, err)
}
