// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package store

import (
	"testing"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"

	"github.com/thanos-io/thanos/pkg/block/indexheader"
)

type pinCountingReader struct {
	indexheader.Reader
	pinned int
}

func (r *pinCountingReader) Pin()   { r.pinned++ }
func (r *pinCountingReader) Unpin() { r.pinned-- }

func TestBucketBlock_IndexReaderPinsIndexHeader(t *testing.T) {
	ih := &pinCountingReader{}
	b := &bucketBlock{indexHeaderReader: ih}

	r1 := b.indexReader(log.NewNopLogger())
	r2 := b.indexReader(log.NewNopLogger())
	testutil.Equals(t, 2, ih.pinned)

	testutil.Ok(t, r1.Close())
	testutil.Equals(t, 1, ih.pinned)
	testutil.Ok(t, r2.Close())
	testutil.Equals(t, 0, ih.pinned)
}
