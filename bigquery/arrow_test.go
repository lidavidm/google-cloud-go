// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package bigquery

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"google.golang.org/api/iterator"
)

type stubArrowIterator struct {
	serializedSchema []byte
	batches          []*ArrowRecordBatch
	err              error
	idx              int
}

func (s *stubArrowIterator) Next() (*ArrowRecordBatch, error) {
	if s.idx < len(s.batches) {
		b := s.batches[s.idx]
		s.idx++
		return b, nil
	}
	if s.err != nil {
		return nil, s.err
	}
	return nil, iterator.Done
}

func (s *stubArrowIterator) Schema() Schema {
	return nil
}

func (s *stubArrowIterator) SerializedArrowSchema() []byte {
	return s.serializedSchema
}

func TestArrowIteratorReader(t *testing.T) {
	errStream := errors.New("stream failed")

	t.Run("error with empty schema", func(t *testing.T) {
		r := NewArrowIteratorReader(&stubArrowIterator{err: errStream})
		buf := make([]byte, 16)
		n, err := r.Read(buf)
		if n != 0 {
			t.Fatalf("got n=%d, want 0", n)
		}
		if !errors.Is(err, errStream) {
			t.Fatalf("got err=%v, want %v", err, errStream)
		}
	})

	t.Run("error after reading schema and batch", func(t *testing.T) {
		r := NewArrowIteratorReader(&stubArrowIterator{
			serializedSchema: []byte("schema-"),
			batches:          []*ArrowRecordBatch{{Data: []byte("batch1")}},
			err:              errStream,
		})
		data, err := io.ReadAll(r)
		if !errors.Is(err, errStream) {
			t.Fatalf("got err=%v, want %v", err, errStream)
		}
		if want := []byte("schema-batch1"); !bytes.Equal(data, want) {
			t.Fatalf("got data=%q, want %q", data, want)
		}
	})

	t.Run("normal EOF", func(t *testing.T) {
		r := NewArrowIteratorReader(&stubArrowIterator{
			serializedSchema: []byte("schema-"),
			batches:          []*ArrowRecordBatch{{Data: []byte("batch1")}, {Data: []byte("-batch2")}},
		})
		data, err := io.ReadAll(r)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if want := []byte("schema-batch1-batch2"); !bytes.Equal(data, want) {
			t.Fatalf("got data=%q, want %q", data, want)
		}
	})
}
