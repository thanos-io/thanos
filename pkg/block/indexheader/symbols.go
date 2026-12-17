// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

// The symbols lookup logic in this file is adapted from the V1 and V2 parts of
// github.com/prometheus/prometheus/tsdb/index (index.go, Symbols).
// Copyright The Prometheus Authors, licensed under the Apache License 2.0.

package indexheader

import (
	"encoding/binary"
	"fmt"
	"sort"

	"github.com/pkg/errors"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/index"
)

const (
	// symbolsFactor is how many symbols share one in-memory offset sample. It is part of
	// the persisted sampled index-header, so changing it invalidates existing sidecars.
	symbolsFactor = 32

	// A V1 or V2 symbols table starts with a 4 byte payload length and a 4 byte symbol
	// count, and ends with a 4 byte CRC32C after the payload.
	symbolsTableLenSize   = 4
	symbolsTableCountSize = 4
)

// symbols looks up the symbols of a V1 or V2 symbols table. It keeps the position of every
// symbolsFactor-th symbol in memory and reads the rest from the underlying byte slice.
//
// Thanos keeps its own copy instead of using index.Symbols so that it controls the sampling
// factor and can persist and restore the samples (see newSymbolsFromOffsets).
type symbols struct {
	bs      index.ByteSlice
	version int
	off     int

	offsets []int
	seen    int
}

// newSymbols decodes every symbol of the table at off to build the in-memory samples.
// It verifies the table checksum.
func newSymbols(bs index.ByteSlice, version, off int) (*symbols, error) {
	if version != index.FormatV1 && version != index.FormatV2 {
		return nil, errors.Errorf("unsupported index version %d", version)
	}
	s := &symbols{
		bs:      bs,
		version: version,
		off:     off,
	}
	d := encoding.NewDecbufAt(bs, off, castagnoliTable)
	origLen := d.Len()
	cnt := d.Be32()
	if d.Err() != nil {
		return nil, d.Err()
	}
	// Each symbol takes at least one byte (its uvarint length), so a count larger
	// than the remaining payload is corrupt and must not drive slice allocation.
	if uint64(cnt) > uint64(d.Len()) {
		return nil, encoding.ErrInvalidSize
	}
	cntInt := int(cnt)
	s.offsets = make([]int, 0, 1+cntInt/symbolsFactor)
	basePos := off + symbolsTableLenSize
	for d.Err() == nil && s.seen < cntInt {
		if s.seen%symbolsFactor == 0 {
			s.offsets = append(s.offsets, basePos+origLen-d.Len())
		}
		d.UvarintBytes()
		s.seen++
	}
	if d.Err() != nil {
		return nil, d.Err()
	}
	return s, nil
}

// newSymbolsFromOffsets returns the symbols of the V2 table at off in bs from samples that
// newSymbols computed earlier, without decoding the table: seen is the number of symbols and
// offsets holds the position of every symbolsFactor-th symbol, starting with the first.
//
// It checks the samples against the table header in bs. These checks cannot tell two tables
// with the same position, length and symbol count apart, so callers that persist the samples
// must also bind them to the exact bytes of bs. It does not verify the table checksum.
// newSymbolsFromOffsets takes ownership of offsets.
func newSymbolsFromOffsets(bs index.ByteSlice, version, off, seen int, offsets []int) (*symbols, error) {
	if version != index.FormatV2 {
		return nil, errors.Errorf("restoring symbols is not supported for index version %d", version)
	}
	if seen < 0 {
		return nil, errors.Errorf("negative symbol count %d", seen)
	}
	if want := (seen + symbolsFactor - 1) / symbolsFactor; len(offsets) != want {
		return nil, errors.Errorf("%d symbol offsets for %d symbols, want %d", len(offsets), seen, want)
	}
	headerEnd := off + symbolsTableLenSize + symbolsTableCountSize
	if off < 0 || headerEnd > bs.Len() {
		return nil, errors.Errorf("symbols table offset %d out of range", off)
	}
	header := bs.Range(off, headerEnd)
	// The payload length covers the count and the symbols, so the symbols end at payloadEnd.
	payloadEnd := off + symbolsTableLenSize + int(binary.BigEndian.Uint32(header[:symbolsTableLenSize]))
	if payloadEnd < headerEnd || payloadEnd > bs.Len() {
		return nil, errors.New("symbols table length out of range")
	}
	if count := int(binary.BigEndian.Uint32(header[symbolsTableLenSize:])); count != seen {
		return nil, errors.Errorf("%d symbols expected, %d in table", seen, count)
	}
	prev := headerEnd - 1
	for _, o := range offsets {
		if o <= prev || o >= payloadEnd {
			return nil, errors.Errorf("symbol offset %d out of order or outside the table", o)
		}
		prev = o
	}
	if len(offsets) > 0 && offsets[0] != headerEnd {
		return nil, errors.Errorf("first symbol offset %d, want %d", offsets[0], headerEnd)
	}
	return &symbols{bs: bs, version: version, off: off, offsets: offsets, seen: seen}, nil
}

// Lookup returns the symbol for the given reference. For V1 indexes the reference is the
// offset of the symbol in the byte slice; for V2 it is the position of the symbol in the table.
func (s *symbols) Lookup(o uint32) (string, error) {
	d := encoding.Decbuf{B: s.bs.Range(0, s.bs.Len())}

	if s.version == index.FormatV1 {
		d.Skip(int(o))
	} else {
		if uint64(o) >= uint64(s.seen) {
			return "", fmt.Errorf("unknown symbol offset %d", o)
		}
		d.Skip(s.offsets[int(o/symbolsFactor)])
		// Walk until we find the one we want.
		for i := o - (o / symbolsFactor * symbolsFactor); i > 0; i-- {
			d.UvarintBytes()
		}
	}
	sym := d.UvarintStr()
	if d.Err() != nil {
		return "", d.Err()
	}
	return sym, nil
}

// ReverseLookup returns the reference of the given symbol, in the same form Lookup takes.
func (s *symbols) ReverseLookup(sym string) (uint32, error) {
	if len(s.offsets) == 0 {
		return 0, fmt.Errorf("unknown symbol %q - no symbols", sym)
	}
	i := sort.Search(len(s.offsets), func(i int) bool {
		d := encoding.Decbuf{B: s.bs.Range(0, s.bs.Len())}
		d.Skip(s.offsets[i])
		return yoloString(d.UvarintBytes()) > sym
	})
	if i > 0 {
		i--
	}
	d := encoding.Decbuf{B: s.bs.Range(0, s.bs.Len())}
	d.Skip(s.offsets[i])
	res := i * symbolsFactor
	limit := res + min(symbolsFactor, s.seen-res)
	var lastLen int
	var lastSymbol string
	for d.Err() == nil && res < limit {
		lastLen = d.Len()
		lastSymbol = yoloString(d.UvarintBytes())
		if d.Err() != nil {
			break
		}
		if lastSymbol >= sym {
			break
		}
		res++
	}
	if d.Err() != nil {
		return 0, d.Err()
	}
	if lastSymbol != sym {
		return 0, fmt.Errorf("unknown symbol %q", sym)
	}
	if s.version == index.FormatV1 {
		return uint32(s.bs.Len() - lastLen), nil
	}
	return uint32(res), nil
}

// Size returns the number of bytes the in-memory samples take.
func (s *symbols) Size() int {
	return len(s.offsets) * 8
}
