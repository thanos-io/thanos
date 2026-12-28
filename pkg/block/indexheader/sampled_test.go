// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package indexheader

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/thanos-io/objstore/providers/filesystem"

	"github.com/thanos-io/thanos/pkg/block"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/testutil/e2eutil"
)

const (
	sampledTestULID   = "01KZZZZZZZZZZZZZZZZZZZZZZZ"
	sampledTestSeries = 20000
	sampledTestJobs   = 7
	sampledTestProbe  = 97

	// Offset of the symbols factor in the sampled index-header: magic, format, header length,
	// TOC CRC, postings sampling and index version come first.
	sampledFactorOffset = 4 + 1 + 8 + 4 + 4 + 1
	// Offset of the last posting end, followed by the symbols and postings offset table CRCs.
	sampledBindingOffset = sampledFactorOffset + 4
	sampledSymbolsOffset = sampledBindingOffset + 8 + 4 + 4
)

// writeSampledTestBlock builds a synthetic V2 index and its index-header and returns the sync dir.
func writeSampledTestBlock(t *testing.T) string {
	return writeSampledTestBlockWithSeries(t, sampledTestSeries)
}

func writeSampledTestBlockWithSeries(t *testing.T, numSeries int) string {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	id := ulid.MustParse(sampledTestULID)
	bdir := filepath.Join(root, "bkt", id.String())
	testutil.Ok(t, os.MkdirAll(bdir, 0o750))

	series := make([]labels.Labels, numSeries)
	syms := map[string]struct{}{}
	for i := range series {
		series[i] = labels.FromStrings(
			"__name__", fmt.Sprintf("metric_%03d", i%113),
			"id", fmt.Sprintf("%08x", i*2654435761%(1<<32)),
			"job", fmt.Sprintf("job_%d", i%sampledTestJobs),
		)
		series[i].Range(func(l labels.Label) { syms[l.Name], syms[l.Value] = struct{}{}, struct{}{} })
	}
	sort.Slice(series, func(i, j int) bool { return labels.Compare(series[i], series[j]) < 0 })
	sorted := make([]string, 0, len(syms))
	for s := range syms {
		sorted = append(sorted, s)
	}
	sort.Strings(sorted)

	w, err := index.NewWriter(ctx, filepath.Join(bdir, block.IndexFilename))
	testutil.Ok(t, err)
	for _, s := range sorted {
		testutil.Ok(t, w.AddSymbol(s))
	}
	for i, ls := range series {
		testutil.Ok(t, w.AddSeries(storage.SeriesRef(i), ls))
	}
	testutil.Ok(t, w.Close())

	bkt, err := filesystem.NewBucket(filepath.Join(root, "bkt"))
	testutil.Ok(t, err)
	dir := filepath.Join(root, "sync")
	hdr := filepath.Join(dir, id.String(), block.IndexHeaderFilename)
	testutil.Ok(t, os.MkdirAll(filepath.Dir(hdr), 0o750))
	_, err = WriteBinary(ctx, bkt, id, hdr, dummyHistogram)
	testutil.Ok(t, err)
	return dir
}

func openSampledTestReader(t *testing.T, dir string, sampled bool, sampling int, metrics *BinaryReaderMetrics) *BinaryReader {
	t.Helper()
	if metrics == nil {
		metrics = NewBinaryReaderMetrics(nil)
	}
	br, err := NewBinaryReader(context.Background(), log.NewNopLogger(), nil, dir, ulid.MustParse(sampledTestULID), sampling, metrics, WithSampledIndexHeader(sampled))
	testutil.Ok(t, err)
	t.Cleanup(func() { _ = br.Close() })
	return br
}

// assertSameReader checks that got has the same in-memory state as want and answers every
// Reader call the same way.
func assertSameReader(t *testing.T, want, got *BinaryReader) {
	t.Helper()
	testutil.Equals(t, want.toc, got.toc)
	testutil.Equals(t, want.indexVersion, got.indexVersion)
	testutil.Equals(t, want.indexLastPostingEnd, got.indexLastPostingEnd)
	testutil.Equals(t, want.symbols.off, got.symbols.off)
	testutil.Equals(t, want.symbols.seen, got.symbols.seen)
	testutil.Equals(t, want.symbols.offsets, got.symbols.offsets)
	testutil.Equals(t, want.postings, got.postings)
	testutil.Equals(t, want.nameSymbols, got.nameSymbols)

	names, err := want.LabelNames()
	testutil.Ok(t, err)
	gotNames, err := got.LabelNames()
	testutil.Ok(t, err)
	testutil.Equals(t, names, gotNames)
	for _, n := range names {
		vals, err := want.LabelValues(n)
		testutil.Ok(t, err)
		gotVals, err := got.LabelValues(n)
		testutil.Ok(t, err)
		testutil.Equals(t, vals, gotVals)

		probe := []string{vals[0], vals[len(vals)-1], "zzzz-absent"}
		for i := 0; i < len(vals); i += sampledTestProbe {
			probe = append(probe, vals[i])
		}
		for _, v := range probe {
			wr, werr := want.PostingsOffset(n, v)
			gr, gerr := got.PostingsOffset(n, v)
			testutil.Equals(t, wr, gr, "PostingsOffset(%s, %s)", n, v)
			testutil.Equals(t, werr == nil, gerr == nil)
		}
	}
	for _, o := range []uint32{0, 1, 31, 32, 33, 1000, uint32(want.symbols.seen - 1), uint32(want.symbols.seen)} {
		wsym, werr := want.LookupSymbol(context.Background(), o)
		gsym, gerr := got.LookupSymbol(context.Background(), o)
		testutil.Equals(t, wsym, gsym, "LookupSymbol(%d)", o)
		testutil.Equals(t, werr == nil, gerr == nil)
	}
}

func crcOf(b []byte) uint32 {
	return crc32.Checksum(b, castagnoliTable)
}

func sampledLoads(m *BinaryReaderMetrics, result string) float64 {
	return promtestutil.ToFloat64(m.sampledLoads.WithLabelValues(result))
}

func sampledWrites(m *BinaryReaderMetrics, result string) float64 {
	return promtestutil.ToFloat64(m.sampledWrites.WithLabelValues(result))
}

func TestSampled_RoundTrip(t *testing.T) {
	dir := writeSampledTestBlock(t)
	sampledFile := filepath.Join(dir, sampledTestULID, SampledFilename)

	for _, sampling := range []int{1, 32, 64} {
		t.Run(fmt.Sprintf("sampling=%d", sampling), func(t *testing.T) {
			testutil.Ok(t, os.RemoveAll(sampledFile))
			full := openSampledTestReader(t, dir, false, sampling, nil)
			_, err := os.Stat(sampledFile)
			testutil.Assert(t, os.IsNotExist(err), "sampled index-header written while disabled")

			m := NewBinaryReaderMetrics(nil)
			first := openSampledTestReader(t, dir, true, sampling, m)
			_, err = os.Stat(sampledFile)
			testutil.Ok(t, err)
			testutil.Equals(t, 1.0, sampledLoads(m, sampledLoadNotFound))
			testutil.Equals(t, 1.0, sampledWrites(m, sampledWriteSuccess))
			assertSameReader(t, full, first)

			second := openSampledTestReader(t, dir, true, sampling, m)
			testutil.Equals(t, 1.0, sampledLoads(m, sampledLoadHit))
			testutil.Equals(t, 1.0, sampledWrites(m, sampledWriteSuccess))
			assertSameReader(t, full, second)
		})
	}
}

func TestSampled_Invalidation(t *testing.T) {
	dir := writeSampledTestBlock(t)
	sampledFile := filepath.Join(dir, sampledTestULID, SampledFilename)
	full := openSampledTestReader(t, dir, false, 32, nil)
	_ = openSampledTestReader(t, dir, true, 32, nil)
	good, err := os.ReadFile(sampledFile)
	testutil.Ok(t, err)

	// rewriteCRC recomputes the trailing checksum so that only the binding or content checks can reject the file.
	rewriteCRC := func(b []byte) []byte {
		binary.BigEndian.PutUint32(b[len(b)-4:], crcOf(b[:len(b)-4]))
		return b
	}
	for name, mutate := range map[string]func([]byte) []byte{
		"flipped payload byte":     func(b []byte) []byte { b[len(b)/2] ^= 0xFF; return b },
		"flipped checksum byte":    func(b []byte) []byte { b[len(b)-1] ^= 0xFF; return b },
		"truncated":                func(b []byte) []byte { return b[:len(b)/3] },
		"empty":                    func([]byte) []byte { return nil },
		"trailing garbage":         func(b []byte) []byte { return rewriteCRC(append(b[:len(b)-4], 0, 0, 0, 0, 0)) },
		"wrong magic":              func(b []byte) []byte { b[0] ^= 1; return rewriteCRC(b) },
		"unknown format":           func(b []byte) []byte { b[4] = sampledFormatV1 + 1; return rewriteCRC(b) },
		"other index-header size":  func(b []byte) []byte { b[12] ^= 1; return rewriteCRC(b) },
		"other index-header TOC":   func(b []byte) []byte { b[13] ^= 1; return rewriteCRC(b) },
		"other postings sampling":  func(b []byte) []byte { b[20] ^= 1; return rewriteCRC(b) },
		"other index version":      func(b []byte) []byte { b[21] = index.FormatV1; return rewriteCRC(b) },
		"other symbols factor":     func(b []byte) []byte { b[sampledFactorOffset+3] ^= 1; return rewriteCRC(b) },
		"zero symbols factor":      func(b []byte) []byte { clear(b[sampledFactorOffset : sampledFactorOffset+4]); return rewriteCRC(b) },
		"other last posting end":   func(b []byte) []byte { b[sampledBindingOffset+7] ^= 1; return rewriteCRC(b) },
		"other symbols table":      func(b []byte) []byte { b[sampledBindingOffset+8] ^= 1; return rewriteCRC(b) },
		"other postings table":     func(b []byte) []byte { b[sampledBindingOffset+12] ^= 1; return rewriteCRC(b) },
		"symbols offset corrupted": func(b []byte) []byte { b[sampledSymbolsOffset] ^= 1; return rewriteCRC(b) },
	} {
		t.Run(name, func(t *testing.T) {
			testutil.Ok(t, os.WriteFile(sampledFile, mutate(append([]byte(nil), good...)), 0o600))

			m := NewBinaryReaderMetrics(nil)
			assertSameReader(t, full, openSampledTestReader(t, dir, true, 32, m))
			testutil.Equals(t, 1.0, sampledLoads(m, sampledLoadInvalid))
			testutil.Equals(t, 0.0, sampledLoads(m, sampledLoadHit))
			testutil.Equals(t, 1.0, sampledWrites(m, sampledWriteSuccess))

			rewritten, err := os.ReadFile(sampledFile)
			testutil.Ok(t, err)
			testutil.Equals(t, good, rewritten, "sampled index-header was not rewritten")
		})
	}
}

func TestSampled_PostingsSamplingChange(t *testing.T) {
	dir := writeSampledTestBlock(t)
	_ = openSampledTestReader(t, dir, true, 32, nil)

	m := NewBinaryReaderMetrics(nil)
	assertSameReader(t, openSampledTestReader(t, dir, false, 64, nil), openSampledTestReader(t, dir, true, 64, m))
	testutil.Equals(t, 1.0, sampledLoads(m, sampledLoadInvalid))

	// The file now matches the new sampling value.
	assertSameReader(t, openSampledTestReader(t, dir, false, 64, nil), openSampledTestReader(t, dir, true, 64, m))
	testutil.Equals(t, 1.0, sampledLoads(m, sampledLoadHit))
}

func TestSampled_IndexHeaderRebuilt(t *testing.T) {
	dir := writeSampledTestBlock(t)
	_ = openSampledTestReader(t, dir, true, 32, nil)

	// A different index-header in place of the one the file was written for, as after the
	// index-header is rebuilt from a changed or corrupted file.
	other := writeSampledTestBlockWithSeries(t, sampledTestSeries/2)
	testutil.Ok(t, os.Rename(
		filepath.Join(other, sampledTestULID, block.IndexHeaderFilename),
		filepath.Join(dir, sampledTestULID, block.IndexHeaderFilename),
	))

	metrics := NewBinaryReaderMetrics(nil)
	assertSameReader(t, openSampledTestReader(t, dir, false, 32, nil), openSampledTestReader(t, dir, true, 32, metrics))
	testutil.Equals(t, 1.0, sampledLoads(metrics, sampledLoadInvalid))
}

func TestSampled_ReadAndWriteErrors(t *testing.T) {
	dir := writeSampledTestBlock(t)
	sampledFile := filepath.Join(dir, sampledTestULID, SampledFilename)
	full := openSampledTestReader(t, dir, false, 32, nil)

	// A directory in place of the file: reading fails with an error other than not found,
	// and the file cannot be renamed over it.
	testutil.Ok(t, os.MkdirAll(filepath.Join(sampledFile, "x"), 0o750))
	m := NewBinaryReaderMetrics(nil)
	assertSameReader(t, full, openSampledTestReader(t, dir, true, 32, m))
	testutil.Equals(t, 1.0, sampledLoads(m, sampledLoadReadError))
	testutil.Equals(t, 1.0, sampledWrites(m, sampledWriteFailure))

	_, err := os.Stat(sampledFile + sampledTmpSuffix)
	testutil.Assert(t, os.IsNotExist(err), "temporary file left behind: %v", err)
}

func TestSampled_IndexV1Skipped(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)

	meta, err := metadata.ReadFromDir("./testdata/index_format_v1")
	testutil.Ok(t, err)
	e2eutil.Copy(t, "./testdata/index_format_v1", filepath.Join(tmpDir, meta.ULID.String()))
	_, err = metadata.InjectThanos(log.NewNopLogger(), filepath.Join(tmpDir, meta.ULID.String()), metadata.Thanos{
		Labels:     map[string]string{"ext1": "1"},
		Downsample: metadata.ThanosDownsample{Resolution: 0},
		Source:     metadata.TestSource,
	}, &meta.BlockMeta)
	testutil.Ok(t, err)
	testutil.Ok(t, block.Upload(ctx, log.NewNopLogger(), bkt, filepath.Join(tmpDir, meta.ULID.String()), metadata.NoneFunc))

	m := NewBinaryReaderMetrics(nil)
	br, err := NewBinaryReader(ctx, log.NewNopLogger(), bkt, tmpDir, meta.ULID, 32, m, WithSampledIndexHeader(true))
	testutil.Ok(t, err)
	t.Cleanup(func() { _ = br.Close() })

	_, err = os.Stat(filepath.Join(tmpDir, meta.ULID.String(), SampledFilename))
	testutil.Assert(t, os.IsNotExist(err), "sampled index-header written for a V1 index")
	for _, result := range []string{sampledLoadHit, sampledLoadNotFound, sampledLoadInvalid, sampledLoadReadError} {
		testutil.Equals(t, 0.0, sampledLoads(m, result))
	}
}

func TestSampled_LazyReaderPool(t *testing.T) {
	ctx := context.Background()
	dir := writeSampledTestBlock(t)
	id := ulid.MustParse(sampledTestULID)
	full := openSampledTestReader(t, dir, false, 32, nil)

	metrics := NewReaderPoolMetrics(nil)
	pool := NewReaderPool(log.NewNopLogger(), true, 0, metrics, AlwaysEagerDownloadIndexHeader, WithSampledIndexHeader(true))
	t.Cleanup(pool.Close)

	r, err := pool.NewBinaryReader(ctx, log.NewNopLogger(), nil, dir, id, 32, &metadata.Meta{BlockMeta: tsdb.BlockMeta{ULID: id}})
	testutil.Ok(t, err)
	lazy := r.(*LazyBinaryReader)
	t.Cleanup(func() { _ = lazy.Close() })

	// The first load walks the tables and writes the file; the reload after an unload reads it.
	for i, want := range []string{sampledLoadNotFound, sampledLoadHit} {
		_, err := lazy.LabelNames()
		testutil.Ok(t, err)
		testutil.Equals(t, 1.0, sampledLoads(metrics.binaryReader, want), "load %d", i)
		lazy.readerMx.RLock()
		assertSameReader(t, full, lazy.reader)
		lazy.readerMx.RUnlock()
		testutil.Ok(t, lazy.unloadIfIdleSince(0))
	}
	testutil.Equals(t, 2.0, promtestutil.ToFloat64(metrics.lazyReader.loadCount))
	testutil.Equals(t, 1.0, sampledWrites(metrics.binaryReader, sampledWriteSuccess))
}
