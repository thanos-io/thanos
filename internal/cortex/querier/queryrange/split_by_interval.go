// Copyright (c) The Cortex Authors.
// Licensed under the Apache License 2.0.

package queryrange

import (
	"context"
	"net/http"
	"time"

	"github.com/thanos-io/thanos/pkg/extpromql"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/weaveworks/common/httpgrpc"
)

type IntervalFn func(r Request) time.Duration

// SplitByIntervalMiddleware creates a new Middleware that splits requests by a given interval.
func SplitByIntervalMiddleware(interval IntervalFn, limits Limits, merger Merger, registerer prometheus.Registerer) Middleware {
	return MiddlewareFunc(func(next Handler) Handler {
		return splitByInterval{
			next:     next,
			limits:   limits,
			merger:   merger,
			interval: interval,
			splitByCounter: promauto.With(registerer).NewCounter(prometheus.CounterOpts{
				Namespace: "cortex",
				Name:      "frontend_split_queries_total",
				Help:      "Total number of underlying query requests after the split by interval is applied",
			}),
		}
	})
}

type splitByInterval struct {
	next     Handler
	limits   Limits
	merger   Merger
	interval IntervalFn

	// Metrics.
	splitByCounter prometheus.Counter
}

func (s splitByInterval) Do(ctx context.Context, r Request) (Response, error) {
	// First we're going to build new requests, one for each day, taking care
	// to line up the boundaries with step.
	reqs, err := splitQuery(r, s.interval(r))
	if err != nil {
		return nil, err
	}
	s.splitByCounter.Add(float64(len(reqs)))

	reqResps, err := DoRequests(ctx, s.next, reqs, s.limits)
	if err != nil {
		return nil, err
	}

	resps := make([]Response, 0, len(reqResps))
	for _, reqResp := range reqResps {
		resps = append(resps, reqResp.Response)
	}

	response, err := s.merger.MergeResponse(r, resps...)
	if err != nil {
		return nil, err
	}
	return response, nil
}

func splitQuery(r Request, interval time.Duration) ([]Request, error) {
	// If Start == end we should just run the original request.
	if r.GetStart() == r.GetEnd() {
		return []Request{r}, nil
	}

	// Replace @ modifier function to their respective constant values in the query.
	// This way subqueries will be evaluated at the same time as the parent query.
	query, err := EvaluateAtModifierFunction(r.GetQuery(), r.GetStart(), r.GetEnd())
	if err != nil {
		return nil, err
	}
	var reqs []Request
	for start := r.GetStart(); start < r.GetEnd(); start = nextIntervalBoundary(start, r.GetStep(), interval) + r.GetStep() {
		end := nextIntervalBoundary(start, r.GetStep(), interval)
		if end+r.GetStep() >= r.GetEnd() {
			end = r.GetEnd()
		}

		reqs = append(reqs, r.WithQuery(query).WithStartEnd(start, end))
	}
	return reqs, nil
}

// EvaluateAtModifierFunction parse the query and evaluates the `start()` and `end()` at modifier functions into actual constant timestamps.
// For example given the start of the query is 10.00, `http_requests_total[1h] @ start()` query will be replaced with `http_requests_total[1h] @ 10.00`
// If the modifier is already a constant, it will be returned as is.
// The `range()` function used in duration expressions is replaced with the constant duration between start and end,
// so that a request split from this query still uses the range of the original query.
func EvaluateAtModifierFunction(query string, start, end int64) (string, error) {
	return EvaluateAtModifierFunctionWithParser(nil, query, start, end)
}

// EvaluateAtModifierFunctionWithParser evaluates `start()` and `end()` at modifier functions and `range()` duration functions using p.
func EvaluateAtModifierFunctionWithParser(p parser.Parser, query string, start, end int64) (string, error) {
	expr, err := extpromql.ParseExprWithParser(p, query)
	if err != nil {
		return "", httpgrpc.Errorf(http.StatusBadRequest, `{"status": "error", "error": "%s"}`, err)
	}
	querySeconds := float64(end-start) / 1000
	parser.Inspect(expr, func(n parser.Node, _ []parser.Node) error {
		switch selector := n.(type) {
		case *parser.VectorSelector:
			switch selector.StartOrEnd {
			case parser.START:
				selector.Timestamp = &start
			case parser.END:
				selector.Timestamp = &end
			}
			selector.StartOrEnd = 0
			evaluateRangeFunction(selector.OriginalOffsetExpr, querySeconds)
		case *parser.SubqueryExpr:
			switch selector.StartOrEnd {
			case parser.START:
				selector.Timestamp = &start
			case parser.END:
				selector.Timestamp = &end
			}
			selector.StartOrEnd = 0
			evaluateRangeFunction(selector.OriginalOffsetExpr, querySeconds)
			evaluateRangeFunction(selector.RangeExpr, querySeconds)
			evaluateRangeFunction(selector.StepExpr, querySeconds)
		case *parser.MatrixSelector:
			evaluateRangeFunction(selector.RangeExpr, querySeconds)
		}
		return nil
	})
	return expr.String(), err
}

// evaluateRangeFunction replaces every `range()` in the duration expression d with the given number of seconds.
// parser.Inspect does not walk into duration expressions, so they are handled here.
func evaluateRangeFunction(d *parser.DurationExpr, seconds float64) {
	if d == nil {
		return
	}
	if d.Op == parser.RANGE {
		// A unary plus prints as its operand only.
		d.Op = parser.ADD
		d.LHS = nil
		d.RHS = &parser.NumberLiteral{Val: seconds, PosRange: d.PositionRange()}
		return
	}
	if l, ok := d.LHS.(*parser.DurationExpr); ok {
		evaluateRangeFunction(l, seconds)
	}
	if r, ok := d.RHS.(*parser.DurationExpr); ok {
		evaluateRangeFunction(r, seconds)
	}
}

// Round up to the step before the next interval boundary.
func nextIntervalBoundary(t, step int64, interval time.Duration) int64 {
	msPerInterval := int64(interval / time.Millisecond)
	startOfNextInterval := ((t / msPerInterval) + 1) * msPerInterval
	// ensure that target is a multiple of steps away from the start time
	target := startOfNextInterval - ((startOfNextInterval - t) % step)
	if target == startOfNextInterval {
		target -= step
	}
	return target
}
