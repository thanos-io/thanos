// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package indexheader

import (
	"context"
	"testing"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/model/labels"
)

var benchLabelValuesSink []string

func BenchmarkBinaryReader_LabelValuesMatching(b *testing.B) {
	ctx := context.Background()
	dir, id, _, _ := prepareBenchHeader(b)
	br, err := NewBinaryReader(ctx, log.NewNopLogger(), nil, dir, id, 32, NewBinaryReaderMetrics(nil))
	testutil.Ok(b, err)
	defer func() { testutil.Ok(b, br.Close()) }()

	for _, tc := range []struct {
		name string
		m    *labels.Matcher
	}{
		{"pod=~receiver-1.*", labels.MustNewMatcher(labels.MatchRegexp, "pod", "receiver-1.*")},
		{"pod=~.*-99.*", labels.MustNewMatcher(labels.MatchRegexp, "pod", ".*-99.*")},
		{"pod!~receiver-[0-4].*", labels.MustNewMatcher(labels.MatchNotRegexp, "pod", "receiver-[0-4].*")},
		{"instance=~.*-1-.*:9100", labels.MustNewMatcher(labels.MatchRegexp, "instance", ".*-1-.*:9100")},
		{"container_id=~(?i)CONTAINERD://AB.*", labels.MustNewMatcher(labels.MatchRegexp, "container_id", "(?i)CONTAINERD://AB.*")},
		{"namespace=~namespace-team-0.*", labels.MustNewMatcher(labels.MatchRegexp, "namespace", "namespace-team-0.*")},
	} {
		want := 0
		all, err := br.LabelValues(tc.m.Name)
		testutil.Ok(b, err)
		for _, v := range all {
			if tc.m.Matches(v) {
				want++
			}
		}
		got, err := br.LabelValuesMatching(ctx, tc.m.Name, nil, tc.m.Matches)
		testutil.Ok(b, err)
		testutil.Equals(b, want, len(got))

		b.Run("matcher="+tc.name+"/impl=LabelValues", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				vals, err := br.LabelValues(tc.m.Name)
				if err != nil {
					b.Fatal(err)
				}
				var out []string
				for _, v := range vals {
					if tc.m.Matches(v) {
						out = append(out, v)
					}
				}
				benchLabelValuesSink = out
			}
		})
		b.Run("matcher="+tc.name+"/impl=LabelValuesMatching", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := br.LabelValuesMatching(ctx, tc.m.Name, nil, tc.m.Matches); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
