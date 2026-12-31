// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package strutil

import (
	"slices"
	"strings"
)

// ParseFlagLabels helps handle lists of labels passed from kingpin flags.
// * Split flag parts that are comma separated.
// * Remove any empty strings.
// * Sort and deduplicate the slice.
func ParseFlagLabels(f []string) []string {
	var result []string
	for _, l := range f {
		for _, part := range strings.Split(l, ",") {
			if part == "" {
				continue
			}
			result = append(result, part)
		}
	}
	slices.Sort(result)
	return slices.Compact(result)
}
