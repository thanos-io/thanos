// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package store

import (
	"regexp/syntax"
	"slices"
	"strings"
	"unicode/utf8"

	lru "github.com/hashicorp/golang-lru/v2"
)

const (
	maxRegexPrefixes     = 256
	maxCharClassRunes    = 16
	regexPrefixCacheSize = 1024
	maxCachedRegexLength = 4096
)

var regexPrefixCache, _ = lru.New[string, []string](regexPrefixCacheSize)

// cachedRegexPrefixes is regexPrefixes, cached because every block of a request parses the same regex. The returned
// slice is shared and must not be modified.
func cachedRegexPrefixes(re string) []string {
	if len(re) > maxCachedRegexLength {
		return regexPrefixes(re)
	}
	if p, ok := regexPrefixCache.Get(re); ok {
		return p
	}
	p := regexPrefixes(re)
	regexPrefixCache.Add(re, p)
	return p
}

// regexPrefixes returns a sorted set of literal prefixes such that every string fully matched by the
// regular expression starts with one of them, and no prefix starts with another. It returns nil when
// no such set is known or it would contain the empty string.
func regexPrefixes(re string) []string {
	parsed, err := syntax.Parse(re, syntax.Perl|syntax.DotNL)
	if err != nil {
		return nil
	}
	prefixes := prefixSet(parsed)
	slices.Sort(prefixes)
	out := prefixes[:0]
	for _, p := range prefixes {
		// A literal U+FFFD in a regexp also matches an invalid UTF-8 byte, which no byte prefix can express.
		if p == "" || strings.ContainsRune(p, utf8.RuneError) {
			return nil
		}
		if len(out) > 0 && strings.HasPrefix(p, out[len(out)-1]) {
			continue
		}
		out = append(out, p)
	}
	return out
}

// exactSet returns a finite set that contains every string matched by re.
func exactSet(re *syntax.Regexp) ([]string, bool) {
	switch re.Op {
	case syntax.OpLiteral:
		if re.Flags&syntax.FoldCase != 0 {
			return nil, false
		}
		return []string{string(re.Rune)}, true
	case syntax.OpCharClass:
		n := 0
		for i := 0; i < len(re.Rune); i += 2 {
			n += int(re.Rune[i+1]-re.Rune[i]) + 1
			if n > maxCharClassRunes {
				return nil, false
			}
		}
		out := make([]string, 0, n)
		for i := 0; i < len(re.Rune); i += 2 {
			for r := re.Rune[i]; r <= re.Rune[i+1]; r++ {
				out = append(out, string(r))
			}
		}
		return out, true
	case syntax.OpEmptyMatch, syntax.OpBeginLine, syntax.OpEndLine, syntax.OpBeginText, syntax.OpEndText:
		return []string{""}, true
	case syntax.OpCapture:
		return exactSet(re.Sub[0])
	case syntax.OpQuest:
		s, ok := exactSet(re.Sub[0])
		if !ok || len(s) >= maxRegexPrefixes {
			return nil, false
		}
		return append(s, ""), true
	case syntax.OpConcat:
		acc := []string{""}
		for _, sub := range re.Sub {
			s, ok := exactSet(sub)
			if !ok {
				return nil, false
			}
			if acc, ok = crossProduct(acc, s); !ok {
				return nil, false
			}
		}
		return acc, true
	case syntax.OpAlternate:
		var acc []string
		for _, sub := range re.Sub {
			s, ok := exactSet(sub)
			if !ok || len(acc)+len(s) > maxRegexPrefixes {
				return nil, false
			}
			acc = append(acc, s...)
		}
		return acc, true
	}
	return nil, false
}

// prefixSet returns a set such that every string matched by re starts with one of its elements.
func prefixSet(re *syntax.Regexp) []string {
	if s, ok := exactSet(re); ok {
		return s
	}
	switch re.Op {
	case syntax.OpCapture, syntax.OpPlus:
		return prefixSet(re.Sub[0])
	case syntax.OpRepeat:
		if re.Min > 0 {
			return prefixSet(re.Sub[0])
		}
	case syntax.OpConcat:
		acc := []string{""}
		for _, sub := range re.Sub {
			if s, ok := exactSet(sub); ok {
				next, ok := crossProduct(acc, s)
				if !ok {
					return acc
				}
				acc = next
				continue
			}
			if next, ok := crossProduct(acc, prefixSet(sub)); ok {
				acc = next
			}
			return acc
		}
		return acc
	case syntax.OpAlternate:
		var acc []string
		for _, sub := range re.Sub {
			s := prefixSet(sub)
			if len(acc)+len(s) > maxRegexPrefixes {
				return []string{""}
			}
			acc = append(acc, s...)
		}
		return acc
	}
	return []string{""}
}

func crossProduct(a, b []string) ([]string, bool) {
	if len(a)*len(b) > maxRegexPrefixes {
		return nil, false
	}
	out := make([]string, 0, len(a)*len(b))
	for _, x := range a {
		for _, y := range b {
			out = append(out, x+y)
		}
	}
	return out, true
}
