// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package store

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/thanos-io/objstore/providers/filesystem"

	"github.com/thanos-io/thanos/pkg/block"
	"github.com/thanos-io/thanos/pkg/block/indexheader"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/testutil/e2eutil"
)

const benchPodSeries = 1_000_000

var benchTeams = []string{"payments", "checkout", "search", "ads", "identity", "catalog", "orders", "billing", "ingest", "ml"}

func benchPodNames() (pods []string, workloads []string) {
	rng := rand.New(rand.NewSource(1))
	const alnum = "bcdfghjklmnpqrstvwxz2456789"
	rnd := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = alnum[rng.Intn(len(alnum))]
		}
		return string(b)
	}
	for len(pods) < benchPodSeries {
		w := fmt.Sprintf("%s-%s-%d", benchTeams[rng.Intn(len(benchTeams))], rnd(6), len(workloads))
		workloads = append(workloads, w)
		replicas := 1 + int(rng.ExpFloat64()*250)
		hash := rnd(10)
		for i := 0; i < replicas && len(pods) < benchPodSeries; i++ {
			if i%50 == 0 {
				hash = rnd(10)
			}
			pods = append(pods, fmt.Sprintf("%s-%s-%s", w, hash, rnd(5)))
		}
	}
	return pods, workloads
}

func benchPodBlock(b *testing.B) (string, *filesystem.Bucket, ulid.ULID, []string) {
	ctx := context.Background()
	pods, workloads := benchPodNames()
	dir := filepath.Join(os.TempDir(), fmt.Sprintf("thanos-regex-prefix-bench-%d", benchPodSeries))
	bkt, err := filesystem.NewBucket(filepath.Join(dir, "bkt"))
	testutil.Ok(b, err)

	if ids, err := os.ReadDir(filepath.Join(dir, "bkt")); err == nil && len(ids) == 1 {
		if id, err := ulid.Parse(ids[0].Name()); err == nil {
			return dir, bkt, id, workloads
		}
	}
	series := make([]labels.Labels, 0, len(pods))
	for i, p := range pods {
		series = append(series, labels.FromStrings("__name__", "kube_pod_info", "namespace", fmt.Sprintf("ns-%d", i%40), "pod", p))
	}
	id, err := e2eutil.CreateBlock(ctx, dir, series, 1, 0, 1000, labels.FromStrings("ext1", "1"), 124, metadata.NoneFunc, nil)
	testutil.Ok(b, err)
	testutil.Ok(b, block.Upload(ctx, log.NewNopLogger(), bkt, filepath.Join(dir, id.String()), metadata.NoneFunc))
	return dir, bkt, id, workloads
}

func BenchmarkMatchersToPostingGroups_HighCardinalityRegex(b *testing.B) {
	if testing.Short() {
		b.Skip("builds a 1M series block")
	}
	ctx := context.Background()
	dir, bkt, id, workloads := benchPodBlock(b)
	br, err := indexheader.NewBinaryReader(ctx, log.NewNopLogger(), bkt, dir, id, 32, indexheader.NewBinaryReaderMetrics(nil))
	testutil.Ok(b, err)
	defer func() { testutil.Ok(b, br.Close()) }()

	re := func(m labels.MatchType, name, v string) *labels.Matcher { return labels.MustNewMatcher(m, name, v) }
	queries := []struct {
		name string
		ms   []*labels.Matcher
	}{
		{"pod=~(w1\\-|w2\\-).*", []*labels.Matcher{re(labels.MatchRegexp, "pod", fmt.Sprintf(`(%s\-|%s\-).*`, workloads[10], workloads[500]))}},
		{"pod=~(w1-|...|w10-).*", []*labels.Matcher{re(labels.MatchRegexp, "pod", fmt.Sprintf(`(%s-|%s-|%s-|%s-|%s-|%s-|%s-|%s-|%s-|%s-).*`,
			workloads[1], workloads[100], workloads[200], workloads[300], workloads[400], workloads[500], workloads[600], workloads[700], workloads[800], workloads[900]))}},
		{"pod=~payments-.*", []*labels.Matcher{re(labels.MatchRegexp, "pod", "payments-.*")}},
		{"pod=~payments-[a-z]+-1.*", []*labels.Matcher{re(labels.MatchRegexp, "pod", "payments-[a-z]+-1.*")}},
		{"pod=~.*-bcd.*", []*labels.Matcher{re(labels.MatchRegexp, "pod", ".*-bcd.*")}},
		{"pod=~.*-bcd", []*labels.Matcher{re(labels.MatchRegexp, "pod", ".*-bcd")}},
		{"pod=~(?i)PAYMENTS-.*", []*labels.Matcher{re(labels.MatchRegexp, "pod", "(?i)PAYMENTS-.*")}},
		{"pod!~(payments|checkout)-.*", []*labels.Matcher{re(labels.MatchNotRegexp, "pod", "(payments|checkout)-.*")}},
		{"pod!~.*-bcd.*", []*labels.Matcher{re(labels.MatchNotRegexp, "pod", ".*-bcd.*")}},
		{"pod=~(w1\\-|w2\\-).*,namespace=ns-3", []*labels.Matcher{
			re(labels.MatchRegexp, "pod", fmt.Sprintf(`(%s\-|%s\-).*`, workloads[10], workloads[500])),
			re(labels.MatchEqual, "namespace", "ns-3"),
		}},
		{"namespace=~(ns-1|ns-3).+", []*labels.Matcher{re(labels.MatchRegexp, "namespace", "(ns-1|ns-3).+")}},
		{"namespace=~.*-1.*", []*labels.Matcher{re(labels.MatchRegexp, "namespace", ".*-1.*")}},
	}
	modes := []struct {
		name               string
		filter, prefixSeek bool
	}{
		{"baseline", false, false},
		{"filter", true, false},
		{"filter+prefix", true, true},
	}
	for _, q := range queries {
		exp, err := matchersToPostingGroups(ctx, br.LabelValues, q.ms)
		testutil.Ok(b, err)
		for _, mode := range modes {
			var lvalsMatchingFn labelValuesMatchingFunc
			if mode.filter {
				lvalsMatchingFn = br.LabelValuesMatching
			}
			got, err := matchersToPostingGroupsWithMatching(ctx, br.LabelValues, lvalsMatchingFn, mode.prefixSeek, q.ms)
			testutil.Ok(b, err)
			testutil.Equals(b, len(exp), len(got))
			for i := range exp {
				testutil.Equals(b, exp[i].addKeys, got[i].addKeys)
				testutil.Equals(b, exp[i].removeKeys, got[i].removeKeys)
			}
			b.Run(fmt.Sprintf("matchers=%s/mode=%s", q.name, mode.name), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := matchersToPostingGroupsWithMatching(ctx, br.LabelValues, lvalsMatchingFn, mode.prefixSeek, q.ms); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
