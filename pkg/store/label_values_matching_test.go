// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package store

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/thanos-io/objstore/providers/filesystem"

	"github.com/thanos-io/thanos/pkg/block"
	"github.com/thanos-io/thanos/pkg/block/indexheader"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/testutil/e2eutil"
)

func labelValuesMatchingTestValues() []string {
	vs := []string{"", "a", "ab", "abc", "abd", "ac", "b", "foo", "foo-", "foo-1", "foobar", "foobaz", "fooBar", "FOO-1", "foa-2",
		"bar1-x", "bar10-y", "foo9-", "a\nb", "a\nbc", "日本", "日本語", "\xff", "\xffa", "\xffx", "\uFFFD", "\uFFFDx", "abcdef", "abcDEF", "pod-ab", "pod-ba", "pod-c"}
	for i := range 300 {
		vs = append(vs, fmt.Sprintf("api-%d-%x", i%7, i*7919), fmt.Sprintf("web-%d", i), fmt.Sprintf("worker-%04d", i))
	}
	return vs
}

func labelValuesMatchingTestRegexes() []string {
	return []string{
		"foo.*", "foo-.+", `(api\-|web\-).*`, "(foo-|foa-).*", "(a|ab).*", "(ab|a)c.*", "(foo|bar)[0-9]+-.*", "(foo|bar)(-x|-y)?.*",
		"^foo.*$", "foo(bar.*|baz)", "pod-(a|b)+.*", "日本.*", "a\nb.*", "foo.*bar", "abc(?i)def.*", "(foo|)bar.*", "a.*", "ab.*",
		"(api-|web-|worker-00)1.*", "worker-0{2}.*", "(a|b|c|d)(b|c).*", `\xff.*`, "\uFFFD.*", ".*", ".+", "(?i)foo.*", "foo|bar",
		"(api-1|api-2|web-1).*-.*", "api-[0-3].*", "(?s)a.b.*", "a(?m)$.*", "a^b.*", "[\uFFFDa]x.*", "(\uFFFD|b)a.*",
	}
}

func TestMatchersToPostingGroupsWithMatching(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	values := labelValuesMatchingTestValues()
	var series []labels.Labels
	for i, v := range values {
		if v == "" {
			series = append(series, labels.FromStrings("__name__", "kube_pod_info", "ns", fmt.Sprintf("ns-%d", i%5)))
			continue
		}
		series = append(series, labels.FromStrings("__name__", "kube_pod_info", "pod", v, "ns", fmt.Sprintf("ns-%d", i%5)))
	}
	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, bkt.Close()) }()
	id, err := e2eutil.CreateBlock(ctx, tmpDir, series, 1, 0, 1000, labels.FromStrings("ext1", "1"), 124, metadata.NoneFunc, nil)
	testutil.Ok(t, err)
	testutil.Ok(t, block.Upload(ctx, log.NewNopLogger(), bkt, filepath.Join(tmpDir, id.String()), metadata.NoneFunc))

	var matcherSets [][]*labels.Matcher
	for _, re := range labelValuesMatchingTestRegexes() {
		for _, typ := range []labels.MatchType{labels.MatchRegexp, labels.MatchNotRegexp} {
			matcherSets = append(matcherSets, []*labels.Matcher{labels.MustNewMatcher(typ, "pod", re)})
		}
	}
	for _, ms := range [][]*labels.Matcher{
		{labels.MustNewMatcher(labels.MatchRegexp, "pod", "")},
		{labels.MustNewMatcher(labels.MatchNotRegexp, "pod", "")},
		{labels.MustNewMatcher(labels.MatchNotEqual, "pod", "foo")},
		{labels.MustNewMatcher(labels.MatchNotEqual, "pod", "")},
		{labels.MustNewMatcher(labels.MatchEqual, "pod", "")},
		{labels.MustNewMatcher(labels.MatchRegexp, "pod", "(foo|bar)?")},
		{labels.MustNewMatcher(labels.MatchNotRegexp, "pod", "(foo.*)?")},
		{labels.MustNewMatcher(labels.MatchRegexp, "not_existing", "foo.*")},
		{labels.MustNewMatcher(labels.MatchRegexp, "pod", "zzz.*")},
		{labels.MustNewMatcher(labels.MatchRegexp, "pod", "foo.*"), labels.MustNewMatcher(labels.MatchRegexp, "ns", "ns-(1|2)")},
		{labels.MustNewMatcher(labels.MatchRegexp, "pod", "foo.*"), labels.MustNewMatcher(labels.MatchNotRegexp, "pod", "foo-.*")},
		{labels.MustNewMatcher(labels.MatchRegexp, "pod", `(api\-|web\-).*`), labels.MustNewMatcher(labels.MatchRegexp, "ns", "ns-.*1")},
	} {
		matcherSets = append(matcherSets, ms)
	}

	for _, sampling := range []int{1, 3, 32} {
		br, err := indexheader.NewBinaryReader(ctx, log.NewNopLogger(), bkt, tmpDir, id, sampling, indexheader.NewBinaryReaderMetrics(nil))
		testutil.Ok(t, err)
		for _, ms := range matcherSets {
			exp, err := matchersToPostingGroups(ctx, br.LabelValues, ms)
			testutil.Ok(t, err)
			for _, prefixSeek := range []bool{false, true} {
				got, err := matchersToPostingGroupsWithMatching(ctx, br.LabelValues, br.LabelValuesMatching, prefixSeek, ms)
				testutil.Ok(t, err)
				testutil.Equals(t, len(exp), len(got), "sampling %d matchers %v prefixSeek %v", sampling, ms, prefixSeek)
				for i := range exp {
					testutil.Equals(t, exp[i].name, got[i].name)
					testutil.Equals(t, exp[i].addAll, got[i].addAll, "matchers %v", ms)
					testutil.Equals(t, exp[i].addKeys, got[i].addKeys, "sampling %d matchers %v prefixSeek %v", sampling, ms, prefixSeek)
					testutil.Equals(t, exp[i].removeKeys, got[i].removeKeys, "sampling %d matchers %v prefixSeek %v", sampling, ms, prefixSeek)
				}
			}
		}
		testutil.Ok(t, br.Close())
	}
}
