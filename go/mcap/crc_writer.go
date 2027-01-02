package mcap

import (
	"hash/crc32"
	"io"
)

// Small writes are hashed in batches of at least this size (except before a
// large write or when the CRC is read), so the hasher's hardware-accelerated
// fast path gets bulk input even when the writer receives many small writes.
// Record serialization emits a 9-byte record header plus the record body per
// record; hashing at that granularity keeps hash/crc32 well below its bulk
// throughput.
const crcHashBatchSize = 32 * 1024

// Writes of at least this size are hashed directly, because copying them costs more than batching
// saves.
const crcDirectHashSize = 4 * 1024

// batchedCRC computes a CRC from many small pieces. It only delays the hashing: its users pass each
// write on immediately.
type batchedCRC struct {
	crc uint32
	// Bytes not yet folded into `crc`.
	pending []byte
}

func (b *batchedCRC) drainPending() {
	b.crc = crc32.Update(b.crc, crc32.IEEETable, b.pending)
	b.pending = b.pending[:0]
}

func (b *batchedCRC) add(p []byte) {
	if len(p) >= crcDirectHashSize {
		// Hash any pending bytes first, to keep the hashed stream in write order.
		b.drainPending()
		b.crc = crc32.Update(b.crc, crc32.IEEETable, p)
		return
	}
	b.pending = append(b.pending, p...)
	if len(b.pending) >= crcHashBatchSize {
		b.drainPending()
	}
}

func (b *batchedCRC) sum() uint32 {
	b.drainPending()
	return b.crc
}

func (b *batchedCRC) reset() {
	b.crc = 0
	b.pending = b.pending[:0]
}

type crcWriter struct {
	w   io.Writer
	crc batchedCRC
}

func (w *crcWriter) Write(p []byte) (int, error) {
	w.crc.add(p)
	return w.w.Write(p)
}

func (w *crcWriter) Checksum() uint32 {
	return w.crc.sum()
}

func (w *crcWriter) Reset() {
	w.crc.reset()
}

func newCRCWriter(w io.Writer) *crcWriter {
	return &crcWriter{w: w}
}
