// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package query

import (
	"github.com/pkg/errors"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/thanos-io/thanos/pkg/compact/downsample"
	"github.com/thanos-io/thanos/pkg/dedup"
	"github.com/thanos-io/thanos/pkg/store/storepb"
)

// promSeriesSet implements the SeriesSet interface of the Prometheus storage
// package on top of our storepb SeriesSet. Overlapping chunks will be naively deduplicated (random selection).
type promSeriesSet struct {
	set storepb.SeriesSet

	mint, maxt int64
	aggrs      []storepb.Aggr

	warns annotations.Annotations
}

// NewPromSeriesSet constructs a promSeriesSet.
func NewPromSeriesSet(seriesSet storepb.SeriesSet, mint, maxt int64, aggrs []storepb.Aggr, warns annotations.Annotations) storage.SeriesSet {
	return &promSeriesSet{
		set:   seriesSet,
		mint:  mint,
		maxt:  maxt,
		aggrs: aggrs,
		warns: warns,
	}
}

func (s *promSeriesSet) Next() bool {
	return s.set.Next()
}

func (s *promSeriesSet) At() storage.Series {
	if s.set.Err() != nil {
		return nil
	}

	currLset, currChunks := s.set.At()
	return newChunkSeries(currLset, currChunks, s.mint, s.maxt, s.aggrs)
}

func (s *promSeriesSet) Err() error {
	return s.set.Err()
}

func (s *promSeriesSet) Warnings() annotations.Annotations {
	return s.warns
}

// storeSeriesSet implements a storepb SeriesSet against a list of storepb.Series.
type storeSeriesSet struct {
	// TODO(bwplotka): Don't buffer all, we have to buffer single series (to sort and dedup chunks), but nothing more.
	series []storepb.Series
	i      int
}

func newStoreSeriesSet(s []storepb.Series) *storeSeriesSet {
	return &storeSeriesSet{series: s, i: -1}
}

func (s *storeSeriesSet) Next() bool {
	if s.i >= len(s.series)-1 {
		return false
	}
	s.i++
	return true
}

func (*storeSeriesSet) Err() error {
	return nil
}

func (s *storeSeriesSet) At() (labels.Labels, []storepb.AggrChunk) {
	return s.series[s.i].PromLabels(), s.series[s.i].Chunks
}

// chunkSeries implements storage.Series for a series on storepb types.
type chunkSeries struct {
	lset       labels.Labels
	chunks     []storepb.AggrChunk
	mint, maxt int64
	aggrs      []storepb.Aggr
}

// newChunkSeries allows to iterate over samples for each sorted and non-overlapped chunks.
func newChunkSeries(lset labels.Labels, chunks []storepb.AggrChunk, mint, maxt int64, aggrs []storepb.Aggr) *chunkSeries {
	return &chunkSeries{
		lset:   lset,
		chunks: chunks,
		mint:   mint,
		maxt:   maxt,
		aggrs:  aggrs,
	}
}

func (s *chunkSeries) Labels() labels.Labels {
	return s.lset
}

// AggregatedCounter reports whether the series reads downsampled counter
// aggregates rather than raw chunks; see dedup.AggregatedCounterSeries.
func (s *chunkSeries) AggregatedCounter() bool {
	if len(s.aggrs) != 1 || s.aggrs[0] != storepb.Aggr_COUNTER {
		return false
	}
	for _, c := range s.chunks {
		if c.Counter != nil {
			return true
		}
	}
	return false
}

func (s *chunkSeries) Iterator(_ chunkenc.Iterator) chunkenc.Iterator {
	var sit chunkenc.Iterator

	if len(s.aggrs) == 1 {
		switch s.aggrs[0] {
		case storepb.Aggr_COUNT:
			sit = newLazyChunkSeriesIterator(extractChunks(s.chunks, func(c storepb.AggrChunk) *storepb.Chunk {
				return getFirstChunk(c.Count, c.Raw)
			}))
		case storepb.Aggr_SUM:
			sit = newLazyChunkSeriesIterator(extractChunks(s.chunks, func(c storepb.AggrChunk) *storepb.Chunk {
				return getFirstChunk(c.Sum, c.Raw)
			}))
		case storepb.Aggr_MIN:
			sit = newLazyChunkSeriesIterator(extractChunks(s.chunks, func(c storepb.AggrChunk) *storepb.Chunk {
				return getFirstChunk(c.Min, c.Raw)
			}))
		case storepb.Aggr_MAX:
			sit = newLazyChunkSeriesIterator(extractChunks(s.chunks, func(c storepb.AggrChunk) *storepb.Chunk {
				return getFirstChunk(c.Max, c.Raw)
			}))
		case storepb.Aggr_COUNTER:
			its := make([]chunkenc.Iterator, 0, len(s.chunks))
			for _, c := range s.chunks {
				its = append(its, getFirstIterator(c.Counter, c.Raw))
			}
			// TODO(bwplotka): This breaks resets function. See https://github.com/thanos-io/thanos/issues/3644
			sit = downsample.NewApplyCounterResetsIterator(its...)
		default:
			return errSeriesIterator{err: errors.Errorf("unexpected result aggregate type %v", s.aggrs)}
		}
		return dedup.NewBoundedSeriesIterator(sit, s.mint, s.maxt)
	}

	if len(s.aggrs) != 2 {
		return errSeriesIterator{err: errors.Errorf("unexpected result aggregate type %v", s.aggrs)}
	}

	switch {
	case s.aggrs[0] == storepb.Aggr_SUM && s.aggrs[1] == storepb.Aggr_COUNT,
		s.aggrs[0] == storepb.Aggr_COUNT && s.aggrs[1] == storepb.Aggr_SUM:

		allRaw := true
		for _, c := range s.chunks {
			if c.Raw == nil {
				allRaw = false
				break
			}
		}
		if allRaw {
			sit = newLazyChunkSeriesIterator(extractChunks(s.chunks, func(c storepb.AggrChunk) *storepb.Chunk {
				return c.Raw
			}))
		} else {
			its := make([]chunkenc.Iterator, 0, len(s.chunks))
			for _, c := range s.chunks {
				if c.Raw != nil {
					its = append(its, getFirstIterator(c.Raw))
				} else {
					sum, cnt := getFirstIterator(c.Sum), getFirstIterator(c.Count)
					its = append(its, downsample.NewAverageChunkIterator(cnt, sum))
				}
			}
			sit = newChunkSeriesIterator(its)
		}
	default:
		return errSeriesIterator{err: errors.Errorf("unexpected result aggregate type %v", s.aggrs)}
	}
	return dedup.NewBoundedSeriesIterator(sit, s.mint, s.maxt)
}

func extractChunks(aggrChunks []storepb.AggrChunk, pick func(storepb.AggrChunk) *storepb.Chunk) []*storepb.Chunk {
	chunks := make([]*storepb.Chunk, len(aggrChunks))
	for i, c := range aggrChunks {
		chunks[i] = pick(c)
	}
	return chunks
}

func getFirstChunk(cs ...*storepb.Chunk) *storepb.Chunk {
	for _, c := range cs {
		if c != nil {
			return c
		}
	}
	return nil
}

func getFirstIterator(cs ...*storepb.Chunk) chunkenc.Iterator {
	for _, c := range cs {
		if c == nil {
			continue
		}
		chk, err := decodeChunk(c)
		if err != nil {
			return errSeriesIterator{err}
		}
		return newHistogramResetDetector(chk.Iterator(nil))
	}
	return errSeriesIterator{errors.New("no valid chunk found")}
}

// decodeChunk validates the minimum header bytes before constructing a chunk so
// malformed remote payloads return an iterator error instead of panicking in Reset().
func decodeChunk(c *storepb.Chunk) (chunkenc.Chunk, error) {
	enc := chunkEncoding(c.Type)
	minLen := 0
	switch enc {
	case chunkenc.EncXOR:
		minLen = 2
	case chunkenc.EncXOR2, chunkenc.EncHistogram, chunkenc.EncFloatHistogram, chunkenc.EncHistogramST, chunkenc.EncFloatHistogramST:
		minLen = 3
	}
	if len(c.Data) < minLen {
		return nil, errors.Errorf("chunk data too short for encoding %s: got %d bytes, need at least %d", enc, len(c.Data), minLen)
	}
	return chunkenc.FromData(enc, c.Data)
}

func chunkEncoding(e storepb.Chunk_Encoding) chunkenc.Encoding {
	switch e {
	case storepb.Chunk_XOR:
		return chunkenc.EncXOR
	case storepb.Chunk_XOR2:
		return chunkenc.EncXOR2
	case storepb.Chunk_HISTOGRAM:
		return chunkenc.EncHistogram
	case storepb.Chunk_FLOAT_HISTOGRAM:
		return chunkenc.EncFloatHistogram
	case storepb.Chunk_HISTOGRAM_ST:
		return chunkenc.EncHistogramST
	case storepb.Chunk_FLOAT_HISTOGRAM_ST:
		return chunkenc.EncFloatHistogramST
	}
	return 255 // Invalid.
}

type errSeriesIterator struct {
	err error
}

func (errSeriesIterator) Seek(int64) chunkenc.ValueType { return chunkenc.ValNone }
func (errSeriesIterator) Next() chunkenc.ValueType      { return chunkenc.ValNone }
func (errSeriesIterator) At() (int64, float64)          { return 0, 0 }
func (errSeriesIterator) AtHistogram(*histogram.Histogram) (int64, *histogram.Histogram) {
	return 0, nil
}
func (errSeriesIterator) AtFloatHistogram(*histogram.FloatHistogram) (int64, *histogram.FloatHistogram) {
	return 0, nil
}
func (errSeriesIterator) AtT() int64    { return 0 }
func (errSeriesIterator) AtST() int64   { return 0 }
func (it errSeriesIterator) Err() error { return it.err }

// chunkSeriesIterator implements a series iterator on top
// of a list of time-sorted, non-overlapping chunks.
type chunkSeriesIterator struct {
	chunks  []chunkenc.Iterator
	i       int
	lastVal chunkenc.ValueType

	cur chunkenc.Iterator
}

func newChunkSeriesIterator(cs []chunkenc.Iterator) chunkenc.Iterator {
	if len(cs) == 0 {
		return errSeriesIterator{err: errors.New("got empty chunks")}
	}
	return &chunkSeriesIterator{chunks: cs, cur: cs[0]}
}

func (it *chunkSeriesIterator) Seek(t int64) chunkenc.ValueType {
	// We generally expect the chunks already to be cut down
	// to the range we are interested in. There's not much to be gained from
	// hopping across chunks so we just call next until we reach t.
	for {
		// Guard with lastVal because chunk iterators initialize t=0 before the first Next().
		if it.lastVal != chunkenc.ValNone && it.AtT() >= t {
			return it.lastVal
		}
		it.lastVal = it.Next()
		if it.lastVal == chunkenc.ValNone {
			return chunkenc.ValNone
		}
	}
}

func (it *chunkSeriesIterator) At() (t int64, v float64) {
	return it.cur.At()
}

func (it *chunkSeriesIterator) AtHistogram(h *histogram.Histogram) (int64, *histogram.Histogram) {
	return it.cur.AtHistogram(h)
}

func (it *chunkSeriesIterator) AtFloatHistogram(fh *histogram.FloatHistogram) (int64, *histogram.FloatHistogram) {
	return it.cur.AtFloatHistogram(fh)
}

func (it *chunkSeriesIterator) AtT() int64 {
	return it.cur.AtT()
}

func (it *chunkSeriesIterator) AtST() int64 {
	return it.cur.AtST()
}

func (it *chunkSeriesIterator) Next() chunkenc.ValueType {
	hasLast := it.lastVal != chunkenc.ValNone
	lastT := it.AtT()

	if valueType := it.chunks[it.i].Next(); valueType != chunkenc.ValNone {
		it.lastVal = valueType
		return valueType
	}
	if it.Err() != nil {
		it.lastVal = chunkenc.ValNone
		return chunkenc.ValNone
	}
	if it.i >= len(it.chunks)-1 {
		it.lastVal = chunkenc.ValNone
		return chunkenc.ValNone
	}
	// Chunks are guaranteed to be ordered but not generally guaranteed to not overlap.
	// We must ensure to skip any overlapping range between adjacent chunks.
	it.i++
	it.cur = it.chunks[it.i]
	it.lastVal = chunkenc.ValNone
	if !hasLast {
		return it.Next()
	}
	return it.Seek(lastT + 1)
}

func (it *chunkSeriesIterator) Err() error {
	return it.cur.Err()
}

// lazyChunkSeriesIterator creates chunk iterators lazily with reuse across chunks.
type lazyChunkSeriesIterator struct {
	chunks []*storepb.Chunk
	i      int
	cur    chunkenc.Iterator

	lastVal chunkenc.ValueType
}

func newLazyChunkSeriesIterator(chunks []*storepb.Chunk) chunkenc.Iterator {
	if len(chunks) == 0 {
		return errSeriesIterator{err: errors.New("got empty chunks")}
	}
	it := &lazyChunkSeriesIterator{chunks: chunks}
	it.reset(chunks[0])
	return it
}

func (it *lazyChunkSeriesIterator) reset(c *storepb.Chunk) {
	it.lastVal = chunkenc.ValNone
	if c == nil {
		it.cur = errSeriesIterator{errors.New("nil chunk")}
		return
	}
	chk, err := decodeChunk(c)
	if err != nil {
		it.cur = errSeriesIterator{err}
		return
	}
	it.cur = chk.Iterator(it.cur)
}

func (it *lazyChunkSeriesIterator) Seek(t int64) chunkenc.ValueType {
	for {
		// Guard with lastVal because chunk iterators initialize t=0 before the first Next().
		if it.lastVal != chunkenc.ValNone && it.AtT() >= t {
			return it.lastVal
		}
		it.lastVal = it.Next()
		if it.lastVal == chunkenc.ValNone {
			return chunkenc.ValNone
		}
	}
}

func (it *lazyChunkSeriesIterator) At() (int64, float64) { return it.cur.At() }
func (it *lazyChunkSeriesIterator) AtHistogram(h *histogram.Histogram) (int64, *histogram.Histogram) {
	return it.cur.AtHistogram(h)
}

func (it *lazyChunkSeriesIterator) AtFloatHistogram(fh *histogram.FloatHistogram) (int64, *histogram.FloatHistogram) {
	return it.cur.AtFloatHistogram(fh)
}
func (it *lazyChunkSeriesIterator) AtT() int64  { return it.cur.AtT() }
func (it *lazyChunkSeriesIterator) AtST() int64 { return it.cur.AtST() }
func (it *lazyChunkSeriesIterator) Err() error  { return it.cur.Err() }

func (it *lazyChunkSeriesIterator) Next() chunkenc.ValueType {
	hasLast := it.lastVal != chunkenc.ValNone
	lastT := it.AtT()

	if valueType := it.cur.Next(); valueType != chunkenc.ValNone {
		it.lastVal = valueType
		return valueType
	}
	if it.Err() != nil {
		it.lastVal = chunkenc.ValNone
		return chunkenc.ValNone
	}
	if it.i >= len(it.chunks)-1 {
		it.lastVal = chunkenc.ValNone
		return chunkenc.ValNone
	}
	it.i++
	it.reset(it.chunks[it.i])
	if !hasLast {
		return it.Next()
	}
	return it.Seek(lastT + 1)
}

type lazySeriesSet struct {
	create func() (s storage.SeriesSet, ok bool)

	set storage.SeriesSet
}

func (c *lazySeriesSet) Next() bool {
	if c.set != nil {
		return c.set.Next()
	}

	var ok bool
	c.set, ok = c.create()
	return ok
}

func (c *lazySeriesSet) Err() error {
	if c.set != nil {
		return c.set.Err()
	}
	return nil
}

func (c *lazySeriesSet) At() storage.Series {
	if c.set != nil {
		return c.set.At()
	}
	return nil
}

func (c *lazySeriesSet) Warnings() annotations.Annotations {
	if c.set != nil {
		return c.set.Warnings()
	}
	return nil
}

// histogramResetDetector sets the CounterResetHint to UnknownCounterReset for the first histogram read from the Iterator.
//
// The reset hint is always present in the first sample of the chunk, and all
// consecutive samples will have a NotCounterReset hint. During deduplication the
// first sample could be skipped, which means the reset will not be properly
// detected. This iterator will make sure that in that case the hint for the
// first read sample is set to UnknownCounterReset so that the PromQL engine will
// do the reset detection manually.
type histogramResetDetector struct {
	chunkenc.Iterator

	lastT       int64
	lastValType chunkenc.ValueType

	i             int16
	histogramRead bool
}

func newHistogramResetDetector(iterator chunkenc.Iterator) *histogramResetDetector {
	return &histogramResetDetector{
		Iterator: iterator,
		i:        -1,
	}
}

func (it *histogramResetDetector) Seek(t int64) chunkenc.ValueType {
	for {
		if it.lastValType != chunkenc.ValNone && it.lastT >= t {
			return it.lastValType
		}
		if it.lastValType = it.Next(); it.lastValType == chunkenc.ValNone {
			return chunkenc.ValNone
		}
	}
}

func (it *histogramResetDetector) Next() chunkenc.ValueType {
	it.i++
	it.lastValType = it.Iterator.Next()
	if it.lastValType == chunkenc.ValNone {
		return chunkenc.ValNone
	}
	it.lastT = it.AtT()
	return it.lastValType
}

func (it *histogramResetDetector) AtHistogram(h *histogram.Histogram) (int64, *histogram.Histogram) {
	t, h := it.Iterator.AtHistogram(h)
	if !it.histogramRead && it.i != 0 {
		h.CounterResetHint = histogram.UnknownCounterReset
	}
	it.histogramRead = true
	return t, h
}

func (it *histogramResetDetector) AtFloatHistogram(fh *histogram.FloatHistogram) (int64, *histogram.FloatHistogram) {
	t, fh := it.Iterator.AtFloatHistogram(fh)
	if !it.histogramRead && it.i != 0 {
		fh.CounterResetHint = histogram.UnknownCounterReset
	}
	it.histogramRead = true
	return t, fh
}
