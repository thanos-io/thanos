// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package indexheader

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/thanos-io/objstore/providers/filesystem"

	"github.com/thanos-io/thanos/pkg/block"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/testutil/e2eutil"
)

func labelValuesMatchingTestValues() []string {
	vs := separatorTestValues()
	vs = append(vs, "a\nb", "a\n", "ab\n", "\xff", "\xffa", "\xef\xbf\xbd", "\xef\xbf\xbdx", "~", "~~", "\x00", "\x00a")
	for i := range 2000 {
		vs = append(vs, fmt.Sprintf("app-%d-%x", i%13, i*7919))
	}
	slices.Sort(vs)
	return slices.Compact(vs)
}

func filterValues(vals []string, match func(string) bool) []string {
	var out []string
	for _, v := range vals {
		if match(v) {
			out = append(out, v)
		}
	}
	return out
}

func hasAnyPrefix(prefixes []string) func(string) bool {
	return func(v string) bool {
		for _, p := range prefixes {
			if strings.HasPrefix(v, p) {
				return true
			}
		}
		return false
	}
}

func TestBinaryReader_LabelValuesMatching(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	values := labelValuesMatchingTestValues()
	var series []labels.Labels
	for i, v := range values {
		series = append(series, labels.FromStrings("__name__", "metric", "target", v, "shard", fmt.Sprintf("%d", i%7), "single", "x"))
	}

	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, bkt.Close()) }()

	id, err := e2eutil.CreateBlock(ctx, tmpDir, series, 1, 0, 1000, labels.FromStrings("ext1", "1"), 124, metadata.NoneFunc, nil)
	testutil.Ok(t, err)
	testutil.Ok(t, block.Upload(ctx, log.NewNopLogger(), bkt, filepath.Join(tmpDir, id.String()), metadata.NoneFunc))
	_, err = WriteBinary(ctx, bkt, id, filepath.Join(tmpDir, id.String(), block.IndexHeaderFilename), dummyHistogram)
	testutil.Ok(t, err)

	var candidates []string
	for _, v := range values {
		for n := 0; n <= len(v); n++ {
			candidates = append(candidates, v[:n])
		}
		candidates = append(candidates, v+"\x00", v+"~", "!"+v)
	}
	candidates = append(candidates, "\U0010FFFF", "zzzz", "\x01")

	for _, sampling := range []int{1, 2, 3, 7, 32, 100} {
		t.Run(fmt.Sprintf("sampling=%d", sampling), func(t *testing.T) {
			br, err := NewBinaryReader(ctx, log.NewNopLogger(), nil, tmpDir, id, sampling, NewBinaryReaderMetrics(nil))
			testutil.Ok(t, err)
			defer func() { testutil.Ok(t, br.Close()) }()

			names, err := br.LabelNames()
			testutil.Ok(t, err)
			for _, name := range append(names, "not-existing") {
				all, err := br.LabelValues(name)
				testutil.Ok(t, err)
				for _, match := range []func(string) bool{
					func(string) bool { return true },
					func(string) bool { return false },
					func(v string) bool { return len(v)%2 == 0 },
					func(v string) bool { return strings.HasPrefix(v, "app-1") || v == "\xff" },
				} {
					got, err := br.LabelValuesMatching(ctx, name, nil, match)
					testutil.Ok(t, err)
					testutil.Equals(t, filterValues(all, match), got, "name %q", name)
				}
			}

			all, err := br.LabelValues("target")
			testutil.Ok(t, err)
			rng := rand.New(rand.NewSource(int64(sampling)))
			for n := range 3000 {
				prefixes := make([]string, 1+rng.Intn(5))
				for i := range prefixes {
					prefixes[i] = candidates[rng.Intn(len(candidates))]
				}
				slices.Sort(prefixes)
				prefixes = slices.Compact(prefixes)
				match := hasAnyPrefix(prefixes)
				if n%3 == 0 {
					inner := match
					match = func(v string) bool { return inner(v) && len(v)%3 != 0 }
				}
				got, err := br.LabelValuesMatching(ctx, "target", prefixes, match)
				testutil.Ok(t, err)
				testutil.Equals(t, filterValues(all, match), got, "prefixes %q", prefixes)
			}
		})
	}
}

func TestBinaryReader_LabelValuesMatchingV1(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, bkt.Close()) }()

	m, err := metadata.ReadFromDir("./testdata/index_format_v1")
	testutil.Ok(t, err)
	e2eutil.Copy(t, "./testdata/index_format_v1", filepath.Join(tmpDir, m.ULID.String()))
	_, err = metadata.InjectThanos(log.NewNopLogger(), filepath.Join(tmpDir, m.ULID.String()), metadata.Thanos{
		Labels: labels.FromStrings("ext1", "1").Map(),
		Source: metadata.TestSource,
	}, &m.BlockMeta)
	testutil.Ok(t, err)
	testutil.Ok(t, block.Upload(ctx, log.NewNopLogger(), bkt, filepath.Join(tmpDir, m.ULID.String()), metadata.NoneFunc))

	br, err := NewBinaryReader(ctx, log.NewNopLogger(), bkt, tmpDir, m.ULID, 32, NewBinaryReaderMetrics(nil))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, br.Close()) }()
	ver, err := br.IndexVersion()
	testutil.Ok(t, err)
	testutil.Equals(t, 1, ver)

	names, err := br.LabelNames()
	testutil.Ok(t, err)
	testutil.Assert(t, len(names) > 0)
	for _, name := range names {
		all, err := br.LabelValues(name)
		testutil.Ok(t, err)
		match := func(v string) bool { return len(v)%2 == 1 }
		got, err := br.LabelValuesMatching(ctx, name, nil, match)
		testutil.Ok(t, err)
		testutil.Equals(t, filterValues(all, match), got, "name %q", name)
		if len(all) > 0 {
			p := []string{all[0][:min(1, len(all[0]))]}
			got, err := br.LabelValuesMatching(ctx, name, p, hasAnyPrefix(p))
			testutil.Ok(t, err)
			testutil.Equals(t, filterValues(all, hasAnyPrefix(p)), got, "name %q", name)
		}
	}
}

func TestBinaryReader_LabelValuesMatchingContextCanceled(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	var series []labels.Labels
	for i := range 3 * checkContextEveryNValues {
		series = append(series, labels.FromStrings("__name__", "metric", "pod", fmt.Sprintf("pod-%06d", i)))
	}
	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, bkt.Close()) }()
	id, err := e2eutil.CreateBlock(ctx, tmpDir, series, 1, 0, 1000, labels.FromStrings("ext1", "1"), 124, metadata.NoneFunc, nil)
	testutil.Ok(t, err)
	testutil.Ok(t, block.Upload(ctx, log.NewNopLogger(), bkt, filepath.Join(tmpDir, id.String()), metadata.NoneFunc))

	br, err := NewBinaryReader(ctx, log.NewNopLogger(), bkt, tmpDir, id, 32, NewBinaryReaderMetrics(nil))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, br.Close()) }()

	cctx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = br.LabelValuesMatching(cctx, "pod", nil, func(string) bool { return true })
	testutil.Equals(t, context.Canceled, err)
}
