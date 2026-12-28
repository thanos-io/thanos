// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package store

import (
	"strings"
	"testing"

	"github.com/efficientgo/core/testutil"
)

func TestRegexPrefixes(t *testing.T) {
	for _, tc := range []struct {
		re  string
		exp []string
	}{
		{re: "foo.*", exp: []string{"foo"}},
		{re: "foo-bar.+", exp: []string{"foo-bar"}},
		{re: `(api\-|web\-).*`, exp: []string{"api-", "web-"}},
		{re: "(foo-|foa-).*", exp: []string{"foa-", "foo-"}},
		{re: "(a|ab).*", exp: []string{"a"}},
		{re: "(ab|a)c.*", exp: []string{"abc", "ac"}},
		{re: "(foo|bar)[0-9]+-.*", exp: []string{"bar0", "bar1", "bar2", "bar3", "bar4", "bar5", "bar6", "bar7", "bar8", "bar9", "foo0", "foo1", "foo2", "foo3", "foo4", "foo5", "foo6", "foo7", "foo8", "foo9"}},
		{re: "(foo|bar)(-x|-y)?.*", exp: []string{"bar", "foo"}},
		{re: "^foo.*$", exp: []string{"foo"}},
		{re: "foo(bar.*|baz)", exp: []string{"foobar", "foobaz"}},
		{re: "pod-(a|b)+.*", exp: []string{"pod-a", "pod-b"}},
		{re: "日本.*", exp: []string{"日本"}},
		{re: "a\nb.*", exp: []string{"a\nb"}},
		{re: "foo", exp: []string{"foo"}},
		{re: "foo|bar", exp: []string{"bar", "foo"}},
		{re: "foo.*bar", exp: []string{"foo"}},
		{re: "abc(?i)def.*", exp: []string{"abc"}},
		{re: ".*"},
		{re: ".+"},
		{re: ".*foo"},
		{re: "(foo|.*bar)"},
		{re: "(foo|)bar.*", exp: []string{"bar", "foobar"}},
		{re: "(foo)?.*"},
		{re: "(?i)foo.*"},
		{re: "(?i:foo)bar.*"},
		{re: "[a-z]+-.*"},
		{re: ""},
		{re: "\uFFFD.*"},
		{re: "a[\uFFFD]b.*"},
		{re: "("},
	} {
		t.Run(tc.re, func(t *testing.T) {
			testutil.Equals(t, tc.exp, regexPrefixes(tc.re))
		})
	}
}

func TestCachedRegexPrefixes(t *testing.T) {
	for _, re := range append(labelValuesMatchingTestRegexes(), "(foo-|bar-)"+strings.Repeat("x", maxCachedRegexLength)+".*") {
		testutil.Equals(t, regexPrefixes(re), cachedRegexPrefixes(re), "regexp %q", re)
		testutil.Equals(t, regexPrefixes(re), cachedRegexPrefixes(re), "regexp %q", re)
	}
}
