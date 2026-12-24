// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

// Copyright 2013 The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package querysharding

import (
	"fmt"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/promql/parser"

	"github.com/thanos-io/thanos/pkg/extpromql"
)

var (
	errNotShardable = fmt.Errorf("expressions are not shardable")
)

type Analyzer interface {
	Analyze(string) (QueryAnalysis, error)
}

// QueryAnalyzer is an analyzer which determines
// whether a PromQL Query is shardable and using which labels.
type QueryAnalyzer struct {
	parser parser.Parser
}

type CachedQueryAnalyzer struct {
	analyzer *QueryAnalyzer
	cache    *lru.Cache[string, cachedValue]
}

// NewQueryAnalyzer creates a new QueryAnalyzer.
func NewQueryAnalyzer(p parser.Parser) *CachedQueryAnalyzer {
	// Ignore the error check since it throws error
	// only if size is <= 0.
	cache, _ := lru.New[string, cachedValue](256)
	return &CachedQueryAnalyzer{
		analyzer: &QueryAnalyzer{parser: p},
		cache:    cache,
	}
}

type cachedValue struct {
	QueryAnalysis QueryAnalysis
	err           error
}

func (a *CachedQueryAnalyzer) Analyze(query string) (QueryAnalysis, error) {
	if a.cache.Contains(query) {
		value, ok := a.cache.Get(query)
		if ok {
			return value.QueryAnalysis, value.err
		}
	}

	// Analyze if needed.
	analysis, err := a.analyzer.Analyze(query)

	// Adding to cache.
	_ = a.cache.Add(query, cachedValue{QueryAnalysis: analysis, err: err})

	return analysis, err
}

// Analyze analyzes a query and returns a QueryAnalysis.

// Analyze uses the following algorithm:
//   - if a query has functions which cannot be sharded such as
//     absent or absent_over_time, then treat the query as non shardable.
//   - if a query has functions `label_join` or `label_replace`,
//     calculate the shard labels based on grouping labels.
//   - Walk the query and find the least common labelset
//     used in grouping expressions. If non-empty, treat the query
//     as shardable by those labels.
//   - otherwise, treat the query as non-shardable.
//
// The le label is excluded from sharding.
func (a *QueryAnalyzer) Analyze(query string) (QueryAnalysis, error) {
	expr, err := extpromql.ParseExprWithParser(a.parser, query)
	if err != nil {
		return nonShardableQuery(), err
	}

	var (
		analysis      QueryAnalysis
		dynamicLabels []string
	)
	isShardable := true
	parser.Inspect(expr, func(node parser.Node, nodes []parser.Node) error {
		switch n := node.(type) {
		case *parser.Call:
			if n.Func != nil {
				switch n.Func.Name {
				case "label_join", "label_replace":
					dstLabel := stringFromArg(n.Args[1])
					dynamicLabels = append(dynamicLabels, dstLabel)
				case "absent_over_time", "absent", "scalar":
					isShardable = false
					return errNotShardable
				case "histogram_quantile":
					analysis = analysis.scopeToLabels([]string{"le"}, false)
				}
			}
		case *parser.BinaryExpr:
			if n.VectorMatching != nil {
				shardingLabels := n.VectorMatching.MatchingLabels
				if !n.VectorMatching.On {
					shardingLabels = append(shardingLabels, model.MetricNameLabel)
				}
				analysis = analysis.scopeToLabels(shardingLabels, n.VectorMatching.On)
			}
		case *parser.AggregateExpr:
			shardingLabels := make([]string, 0)
			if len(n.Grouping) > 0 {
				shardingLabels = n.Grouping
			}
			if !n.Without {
				// An identity label_replace rename (dst = src value)
				// inside this aggregation means grouping by dst is
				// equivalent to grouping by src, and src exists on
				// the raw series, so it can be used for sharding.
				shardingLabels = translateRenamedLabels(shardingLabels, identityRenames(n.Expr))
			}
			analysis = analysis.scopeToLabels(shardingLabels, !n.Without)
		}

		return nil
	})

	if !isShardable {
		return nonShardableQuery(), nil
	}

	// If currently it is shard by, it is still shardable if there is
	// any label left after removing the dynamic labels.
	// If currently it is shard without, it is still shardable if we
	// shard without the union of the labels.
	// TODO(yeya24): we can still make dynamic labels shardable if we push
	// down the label_replace and label_join computation to the store level.
	if len(dynamicLabels) > 0 {
		analysis = analysis.scopeToLabels(dynamicLabels, false)
	}

	return analysis, nil
}

// identityRenames returns dst -> src for label_replace calls in the
// subtree rooted at expr that copy the source label value unchanged,
// e.g. label_replace(v, "container_name", "$1", "container", "(.+)").
// A destination renamed from different sources in different branches is
// ambiguous and left out.
func identityRenames(expr parser.Expr) map[string]string {
	renames := make(map[string]string)
	ambiguous := make(map[string]struct{})
	parser.Inspect(expr, func(node parser.Node, _ []parser.Node) error {
		call, ok := node.(*parser.Call)
		if !ok || call.Func == nil || call.Func.Name != "label_replace" || len(call.Args) != 5 {
			return nil
		}
		dst := stringFromArg(call.Args[1])
		replacement := stringFromArg(call.Args[2])
		src := stringFromArg(call.Args[3])
		regex := stringFromArg(call.Args[4])
		if replacement != "$1" && replacement != "${1}" {
			return nil
		}
		switch regex {
		case "(.+)", "(.*)", "(.+?)", "(.*?)", "^(.+)$", "^(.*)$", "^(.+?)$", "^(.*?)$":
		default:
			return nil
		}
		if existing, ok := renames[dst]; ok && existing != src {
			ambiguous[dst] = struct{}{}
			delete(renames, dst)
			return nil
		}
		if _, ok := ambiguous[dst]; !ok {
			renames[dst] = src
		}
		return nil
	})
	return renames
}

// translateRenamedLabels maps grouping labels through identity renames,
// following chains (c renamed from b, b renamed from a, groups by a).
func translateRenamedLabels(labels []string, renames map[string]string) []string {
	if len(renames) == 0 {
		return labels
	}
	translated := make([]string, len(labels))
	for i, label := range labels {
		seen := make(map[string]struct{})
		for {
			src, ok := renames[label]
			if !ok || src == label {
				break
			}
			if _, ok := seen[label]; ok {
				break
			}
			seen[label] = struct{}{}
			label = src
		}
		translated[i] = label
	}
	return translated
}

// Copied from https://github.com/prometheus/prometheus/blob/v2.40.1/promql/functions.go#L1416.
func stringFromArg(e parser.Expr) string {
	tmp := unwrapStepInvariantExpr(e) // Unwrap StepInvariant
	unwrapParenExpr(&tmp)             // Optionally unwrap ParenExpr
	return tmp.(*parser.StringLiteral).Val
}

// Copied from https://github.com/prometheus/prometheus/blob/v2.40.1/promql/engine.go#L2642.
// unwrapParenExpr does the AST equivalent of removing parentheses around a expression.
func unwrapParenExpr(e *parser.Expr) {
	for {
		if p, ok := (*e).(*parser.ParenExpr); ok {
			*e = p.Expr
		} else {
			break
		}
	}
}

// Copied from https://github.com/prometheus/prometheus/blob/v2.40.1/promql/engine.go#L2652.
func unwrapStepInvariantExpr(e parser.Expr) parser.Expr {
	if p, ok := e.(*parser.StepInvariantExpr); ok {
		return p.Expr
	}
	return e
}
