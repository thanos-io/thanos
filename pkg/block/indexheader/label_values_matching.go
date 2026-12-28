// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package indexheader

import (
	"context"
	"encoding/binary"
	"sort"

	"github.com/pkg/errors"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/index"
)

const checkContextEveryNValues = 4096

var errCorruptPostingsOffsetTable = errors.New("corrupt postings offset table entry")

// LabelValuesMatching implements Reader.
func (r *BinaryReader) LabelValuesMatching(ctx context.Context, name string, match func(string) bool) ([]string, error) {
	if r.indexVersion == index.FormatV1 {
		e, ok := r.postingsV1[name]
		if !ok {
			return nil, nil
		}
		var values []string
		for k := range e {
			if match(k) {
				values = append(values, k)
			}
		}
		sort.Strings(values)
		return values, nil
	}

	e, ok := r.postings[name]
	if !ok || len(e.offsets) == 0 {
		return nil, nil
	}
	tbl := encoding.NewDecbufAt(r.b, int(r.toc.PostingsOffsetTable), nil)
	if tbl.Err() != nil {
		return nil, errors.Wrap(tbl.Err(), "get postings offset table")
	}

	var values []string
	err := r.scanValues(ctx, tbl.B, e, func(v string) {
		if match(v) {
			values = append(values, v)
		}
	})
	return values, err
}

// scanValues calls fn on each value of e in order.
func (r *BinaryReader) scanValues(ctx context.Context, b []byte, e *postingValueOffsets, fn func(string)) error {
	lastVal := e.offsets[len(e.offsets)-1].value
	pos := e.offsets[0].tableOff
	skip := 0
	for n := 1; ; n++ {
		if n%checkContextEveryNValues == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		if pos > len(b) {
			return errCorruptPostingsOffsetTable
		}
		if skip == 0 {
			// Key count and label name have the same encoding in every entry of a label name.
			_, k1 := binary.Uvarint(b[pos:])
			if k1 <= 0 {
				return errCorruptPostingsOffsetTable
			}
			l, k2 := binary.Uvarint(b[pos+k1:])
			if k2 <= 0 || uint64(len(b)-pos-k1-k2) < l {
				return errCorruptPostingsOffsetTable
			}
			skip = k1 + k2 + int(l)
		}
		pos += skip
		if pos > len(b) {
			return errCorruptPostingsOffsetTable
		}
		l, k := binary.Uvarint(b[pos:])
		if k <= 0 || uint64(len(b)-pos-k) < l {
			return errCorruptPostingsOffsetTable
		}
		pos += k
		v := yoloString(b[pos : pos+int(l)])
		pos += int(l)
		fn(v)
		if v == lastVal {
			return nil
		}
		for pos < len(b) && b[pos] >= 0x80 {
			pos++
		}
		pos++
		if pos > len(b) {
			return errCorruptPostingsOffsetTable
		}
	}
}
