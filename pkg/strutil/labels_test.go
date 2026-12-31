// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package strutil

import (
	"testing"

	"github.com/efficientgo/core/testutil"
)

func TestParseFlagLabels(t *testing.T) {
	testCases := map[string]struct {
		flags    []string
		expected []string
	}{
		"single flag with commas": {
			flags: []string{
				"a,b,c",
			},
			expected: []string{"a", "b", "c"},
		},
		"multiple flags with commas": {
			flags: []string{
				"a", "b", "c,d",
			},
			expected: []string{"a", "b", "c", "d"},
		},
		"multiple flags empty strings": {
			flags: []string{
				"a", "b", "",
			},
			expected: []string{"a", "b"},
		},
	}

	for tcName, tc := range testCases {
		t.Run(tcName, func(t *testing.T) {
			res := ParseFlagLabels(tc.flags)
			testutil.Equals(t, tc.expected, res)
		})
	}
}

func TestParseFlagLabelsEmptySegments(t *testing.T) {
	got := ParseFlagLabels([]string{",a,,b,", ","})
	if len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("got %v, want [a b]", got)
	}
	if gotEmpty := ParseFlagLabels([]string{",,,"}); len(gotEmpty) != 0 {
		t.Fatalf("got %v, want empty slice", gotEmpty)
	}
}
