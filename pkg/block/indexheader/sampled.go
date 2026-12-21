// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package indexheader

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"sort"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/pkg/errors"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/index"

	"github.com/thanos-io/thanos/pkg/block"
)

// SampledFilename is the name of the sampled index-header file, written next to
// block.IndexHeaderFilename when the sampled index-header is enabled.
//
// The file is a local cache of the in-memory samples that BinaryReader otherwise builds by
// walking the symbols and postings offset tables of the index-header. It is bound to one
// index-header file, one postings sampling value and one symbols sampling factor; on any
// mismatch it is ignored, the tables are walked and the file is rewritten.
const SampledFilename = block.IndexHeaderFilename + ".sampled"

const (
	// sampledMagic are the 4 bytes at the head of a sampled index-header file.
	sampledMagic = 0x5A4D504C
	// sampledFormatV1 must be bumped whenever the encoding or the samples initSamples picks change.
	sampledFormatV1 = 1

	sampledInitialBufLen = 1 << 20
	sampledTmpSuffix     = ".tmp"
)

// Results of a sampled index-header load or write, used as metric label values.
const (
	sampledLoadHit       = "hit"
	sampledLoadNotFound  = "not_found"
	sampledLoadInvalid   = "invalid"
	sampledLoadReadError = "read_error"

	sampledWriteSuccess = "success"
	sampledWriteFailure = "failure"
)

var errSampledMismatch = errors.New("sampled index-header does not match index-header")

// initWithSampled restores the samples from the sampled index-header at path when it matches
// the index-header, and otherwise walks the tables and rewrites the file.
// The header and TOC must already be read.
func (r *BinaryReader) initWithSampled(logger log.Logger, path string) error {
	bind, err := r.sampledBinding()
	if err != nil {
		return r.initSamples()
	}
	buf, err := os.ReadFile(path)
	switch {
	case err == nil:
		err := r.decodeSampled(buf, bind)
		if err == nil {
			r.metrics.sampledLoads.WithLabelValues(sampledLoadHit).Inc()
			return nil
		}
		level.Debug(logger).Log("msg", "ignoring sampled index-header", "path", path, "err", err)
		r.metrics.sampledLoads.WithLabelValues(sampledLoadInvalid).Inc()
		r.postings = map[string]*postingValueOffsets{}
		r.nameSymbols = nil
		r.symbols = nil
	case os.IsNotExist(err):
		r.metrics.sampledLoads.WithLabelValues(sampledLoadNotFound).Inc()
	default:
		level.Warn(logger).Log("msg", "failed to read sampled index-header", "path", path, "err", err)
		r.metrics.sampledLoads.WithLabelValues(sampledLoadReadError).Inc()
	}

	if err := r.initSamples(); err != nil {
		return err
	}
	if err := writeFileAtomic(path, r.encodeSampled(bind)); err != nil {
		// Readers stay correct without the file; the next load walks the tables again.
		level.Warn(logger).Log("msg", "failed to write sampled index-header", "path", path, "err", err)
		r.metrics.sampledWrites.WithLabelValues(sampledWriteFailure).Inc()
		return nil
	}
	r.metrics.sampledWrites.WithLabelValues(sampledWriteSuccess).Inc()
	return nil
}

// sampledBinding binds a sampled index-header to one index-header file without reading its tables.
type sampledBinding struct {
	length           uint64
	tocCRC           uint32
	lastPostingEnd   int64
	symbolsCRC       uint32
	postingsTableCRC uint32
}

func (r *BinaryReader) sampledBinding() (sampledBinding, error) {
	symbolsCRC, err := tableCRC(r.b, int(r.toc.Symbols))
	if err != nil {
		return sampledBinding{}, err
	}
	postingsTableCRC, err := tableCRC(r.b, int(r.toc.PostingsOffsetTable))
	if err != nil {
		return sampledBinding{}, err
	}
	return sampledBinding{
		length:           uint64(r.b.Len()),
		tocCRC:           binary.BigEndian.Uint32(r.b.Range(r.b.Len()-crc32.Size, r.b.Len())),
		lastPostingEnd:   r.indexLastPostingEnd,
		symbolsCRC:       symbolsCRC,
		postingsTableCRC: postingsTableCRC,
	}, nil
}

// tableCRC returns the checksum stored after the length-prefixed table at off without reading the table.
func tableCRC(bs index.ByteSlice, off int) (uint32, error) {
	if off < 0 || off+4 > bs.Len() {
		return 0, encoding.ErrInvalidSize
	}
	end := off + 4 + int(binary.BigEndian.Uint32(bs.Range(off, off+4)))
	if end+crc32.Size > bs.Len() {
		return 0, encoding.ErrInvalidSize
	}
	return binary.BigEndian.Uint32(bs.Range(end, end+crc32.Size)), nil
}

// encodeSampled serializes the in-memory samples of a V2 index-header:
//
//	magic <4b> | format <1b> | index-header length <8b> | index-header TOC CRC <4b> |
//	postings sampling <4b> | index version <1b> | symbols factor <4b> |
//	last posting end <8b> | symbols table CRC <4b> | postings offset table CRC <4b> |
//	symbols table offset <uvarint> | symbol count <uvarint> |
//	#symbol offsets <uvarint> | symbol offset delta <uvarint> ... |
//	#label names <uvarint> | per name: name <uvarint str> | last value offset <varint> |
//	  #samples <uvarint> | per sample: value <uvarint str> | table offset delta <uvarint> ... |
//	#name symbols <uvarint> | per name symbol: ref <uvarint> | name <uvarint str> ... |
//	CRC32C of everything before <4b>
func (r *BinaryReader) encodeSampled(bind sampledBinding) []byte {
	e := encoding.Encbuf{B: make([]byte, 0, sampledInitialBufLen)}
	e.PutBE32(sampledMagic)
	e.PutByte(sampledFormatV1)
	e.PutBE64(bind.length)
	e.PutBE32(bind.tocCRC)
	e.PutBE32int(r.postingOffsetsInMemSampling)
	e.PutByte(byte(r.indexVersion))
	e.PutBE32int(symbolsFactor)
	e.PutBE64int64(bind.lastPostingEnd)
	e.PutBE32(bind.symbolsCRC)
	e.PutBE32(bind.postingsTableCRC)

	e.PutUvarint(r.symbols.off)
	e.PutUvarint(r.symbols.seen)
	e.PutUvarint(len(r.symbols.offsets))
	prev := 0
	for _, o := range r.symbols.offsets {
		e.PutUvarint(o - prev)
		prev = o
	}

	names := make([]string, 0, len(r.postings))
	for n := range r.postings {
		names = append(names, n)
	}
	sort.Strings(names)
	e.PutUvarint(len(names))
	for _, n := range names {
		p := r.postings[n]
		e.PutUvarintStr(n)
		e.PutVarint64(p.lastValOffset)
		e.PutUvarint(len(p.offsets))
		prevOff := 0
		for _, o := range p.offsets {
			e.PutUvarintStr(o.value)
			e.PutUvarint(o.tableOff - prevOff)
			prevOff = o.tableOff
		}
	}

	refs := make([]uint32, 0, len(r.nameSymbols))
	for ref := range r.nameSymbols {
		refs = append(refs, ref)
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i] < refs[j] })
	e.PutUvarint(len(refs))
	for _, ref := range refs {
		e.PutUvarint32(ref)
		e.PutUvarintStr(r.nameSymbols[ref])
	}

	e.PutBE32(crc32.Checksum(e.Get(), castagnoliTable))
	return e.Get()
}

// decodeSampled restores the in-memory samples from buf. It leaves r unchanged on error.
func (r *BinaryReader) decodeSampled(buf []byte, bind sampledBinding) error {
	if len(buf) < crc32.Size {
		return errSampledMismatch
	}
	body := buf[:len(buf)-crc32.Size]
	if crc32.Checksum(body, castagnoliTable) != binary.BigEndian.Uint32(buf[len(body):]) {
		return errors.Wrap(encoding.ErrInvalidChecksum, "sampled index-header")
	}
	d := encoding.Decbuf{B: body}
	if d.Be32() != sampledMagic || d.Byte() != sampledFormatV1 ||
		d.Be64() != bind.length || d.Be32() != bind.tocCRC ||
		d.Be32int() != r.postingOffsetsInMemSampling || int(d.Byte()) != r.indexVersion ||
		d.Be32int() != symbolsFactor || d.Be64int64() != bind.lastPostingEnd ||
		d.Be32() != bind.symbolsCRC || d.Be32() != bind.postingsTableCRC {
		return errSampledMismatch
	}
	symbolsOff, symbolsSeen := d.Uvarint(), d.Uvarint()
	if d.Err() != nil {
		return errors.Wrap(d.Err(), "decode sampled index-header")
	}
	if symbolsOff != int(r.toc.Symbols) {
		return errSampledMismatch
	}

	n, err := sampledCount(&d)
	if err != nil {
		return err
	}
	symbolsOffsets := make([]int, n)
	prev := 0
	for i := range symbolsOffsets {
		prev += d.Uvarint()
		symbolsOffsets[i] = prev
	}

	numNames, err := sampledCount(&d)
	if err != nil {
		return err
	}
	postings := make(map[string]*postingValueOffsets, numNames)
	for i := 0; i < numNames && d.Err() == nil; i++ {
		name := d.UvarintStr()
		p := &postingValueOffsets{lastValOffset: d.Varint64()}
		numSamples, err := sampledCount(&d)
		if err != nil {
			return err
		}
		p.offsets = make([]postingOffset, numSamples)
		prevOff := 0
		for j := range p.offsets {
			p.offsets[j].value = d.UvarintStr()
			prevOff += d.Uvarint()
			p.offsets[j].tableOff = prevOff
		}
		postings[name] = p
	}

	numNameSymbols, err := sampledCount(&d)
	if err != nil {
		return err
	}
	nameSymbols := make(map[uint32]string, numNameSymbols)
	for i := 0; i < numNameSymbols && d.Err() == nil; i++ {
		ref := d.Uvarint32()
		nameSymbols[ref] = d.UvarintStr()
	}
	if d.Err() != nil {
		return errors.Wrap(d.Err(), "decode sampled index-header")
	}
	if d.Len() != 0 {
		return errSampledMismatch
	}

	syms, err := newSymbolsFromOffsets(r.b, r.indexVersion, symbolsOff, symbolsSeen, symbolsOffsets)
	if err != nil {
		return errors.Wrap(err, "sampled index-header symbols")
	}
	r.symbols = syms
	r.postings = postings
	r.nameSymbols = nameSymbols
	r.dec = &index.Decoder{LookupSymbol: r.LookupSymbol}
	return nil
}

// sampledCount reads an element count. Every element takes at least one byte, so a count
// larger than the remaining bytes is corrupt and must not drive an allocation.
func sampledCount(d *encoding.Decbuf) (int, error) {
	n := d.Uvarint()
	if d.Err() != nil {
		return 0, errors.Wrap(d.Err(), "decode sampled index-header")
	}
	if n < 0 || n > d.Len() {
		return 0, errors.Wrap(encoding.ErrInvalidSize, "decode sampled index-header")
	}
	return n, nil
}

// writeFileAtomic writes buf to path through a temporary file in the same directory, so a
// reader sees either the old content or the complete new content. A torn file fails the checksum.
func writeFileAtomic(path string, buf []byte) error {
	tmp := path + sampledTmpSuffix
	if err := os.WriteFile(tmp, buf, 0o600); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}
