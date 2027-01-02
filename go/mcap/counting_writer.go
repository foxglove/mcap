package mcap

import "io"

type countingCRCWriter struct {
	w          ResettableWriteCloser
	size       int64
	crc        batchedCRC
	computeCRC bool
}

func (c *countingCRCWriter) Reset(w io.Writer) {
	c.w.Reset(w)
}

func (c *countingCRCWriter) ResetCRC() {
	c.crc.reset()
}

func (c *countingCRCWriter) ResetSize() {
	c.size = 0
}

func (c *countingCRCWriter) CRC() uint32 {
	return c.crc.sum()
}

func (c *countingCRCWriter) Size() int64 {
	return c.size
}

func (c *countingCRCWriter) Close() error {
	return c.w.Close()
}

func (c *countingCRCWriter) Write(p []byte) (int, error) {
	c.size += int64(len(p))
	if c.computeCRC {
		c.crc.add(p)
	}
	return c.w.Write(p)
}

func newCountingCRCWriter(w ResettableWriteCloser, computeCRC bool) *countingCRCWriter {
	return &countingCRCWriter{
		w:          w,
		computeCRC: computeCRC,
	}
}
