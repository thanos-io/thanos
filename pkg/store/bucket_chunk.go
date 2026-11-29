// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package store

import (
	"hash"
	"math"

	"github.com/pkg/errors"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/thanos-io/thanos/pkg/store/storepb"
)

// boundAggrChunk clips both the chunk metadata and its encoded samples. Merely
// clipping metadata is insufficient: Store API consumers iterate the payload,
// and would otherwise see coarse samples in windows assigned to finer blocks.
func boundAggrChunk(chk *storepb.AggrChunk, mint, maxt int64, calculateChecksum bool) (bool, error) {
	if mint > maxt || chk.MaxTime < mint || chk.MinTime > maxt {
		return false, nil
	}
	if chk.MinTime >= mint && chk.MaxTime <= maxt {
		return true, nil
	}

	first, last := int64(math.MaxInt64), int64(math.MinInt64)
	hasher := hashPool.Get().(hash.Hash64)
	defer hashPool.Put(hasher)
	found := false
	for _, field := range []**storepb.Chunk{&chk.Raw, &chk.Count, &chk.Sum, &chk.Min, &chk.Max, &chk.Counter} {
		if *field == nil {
			continue
		}
		in, err := chunkenc.FromData(chunkenc.Encoding((*field).Type+1), (*field).Data)
		if err != nil {
			return false, err
		}
		out, err := chunkenc.NewEmptyChunk(in.Encoding())
		if err != nil {
			return false, err
		}
		app, err := out.Appender()
		if err != nil {
			return false, err
		}
		it := in.Iterator(nil)
		// Use Next rather than Seek to retain counter aggregate markers with
		// duplicate timestamps (including the last raw counter value).
		for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
			t := it.AtT()
			if t < mint {
				continue
			}
			if t > maxt {
				break
			}
			var (
				recoded   chunkenc.Chunk
				isRecoded bool
			)
			switch typ {
			case chunkenc.ValFloat:
				_, v := it.At()
				app.Append(it.AtST(), t, v)
			case chunkenc.ValHistogram:
				_, h := it.AtHistogram(nil)
				recoded, isRecoded, app, err = app.AppendHistogram(nil, it.AtST(), t, h, false)
			case chunkenc.ValFloatHistogram:
				_, h := it.AtFloatHistogram(nil)
				recoded, isRecoded, app, err = app.AppendFloatHistogram(nil, it.AtST(), t, h, false)
			default:
				return false, errors.Errorf("unsupported sample type %s", typ)
			}
			if err != nil {
				return false, err
			}
			// A contiguous slice of a single histogram chunk can be recoded,
			// but cannot require a new, separate chunk.
			if recoded != nil {
				if !isRecoded && out.NumSamples() > 0 {
					return false, errors.New("bounded histogram unexpectedly requires multiple chunks")
				}
				out = recoded
			}
			first, last = min(first, t), max(last, t)
		}
		if err := it.Err(); err != nil {
			return false, err
		}
		if out.NumSamples() == 0 {
			*field = nil
			continue
		}
		found = true
		out.Compact()
		data := out.Bytes()
		*field = &storepb.Chunk{Type: chunkToStoreEncoding(out.Encoding()), Data: data, Hash: hashChunk(hasher, data, calculateChecksum)}
	}
	if found {
		chk.MinTime, chk.MaxTime = first, last
	}
	return found, nil
}
