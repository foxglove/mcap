package mcap

import (
	"encoding/binary"
	"errors"
	"io"
)

func readUint64(buf []byte, r io.Reader) (uint64, error) {
	if _, err := io.ReadFull(r, buf[:8]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(buf[:8]), nil
}

func readPrefixedString(buf []byte, r io.Reader) (string, error) {
	if _, err := io.ReadFull(r, buf[:4]); err != nil {
		return "", err
	}
	strlen := binary.LittleEndian.Uint32(buf[:4])
	s := make([]byte, strlen)
	if _, err := io.ReadFull(r, s); err != nil {
		return "", err
	}
	return string(s), nil
}

func putByte(buf []byte, x byte) (int, error) {
	if len(buf) < 1 {
		return 0, io.ErrShortBuffer
	}
	buf[0] = x
	return 1, nil
}

func getUint16(buf []byte, offset int) (x uint16, newoffset int, err error) {
	if offset > len(buf)-2 {
		return 0, 0, io.ErrShortBuffer
	}
	return binary.LittleEndian.Uint16(buf[offset:]), offset + 2, nil
}

func getUint32(buf []byte, offset int) (x uint32, newoffset int, err error) {
	if offset > len(buf)-4 {
		return 0, 0, io.ErrShortBuffer
	}
	return binary.LittleEndian.Uint32(buf[offset:]), offset + 4, nil
}

func getUint64(buf []byte, offset int) (x uint64, newoffset int, err error) {
	if offset > len(buf)-8 {
		return 0, 0, io.ErrShortBuffer
	}
	return binary.LittleEndian.Uint64(buf[offset:]), offset + 8, nil
}

func putUint16(buf []byte, i uint16) int {
	binary.LittleEndian.PutUint16(buf, i)
	return 2
}

func putUint32(buf []byte, i uint32) int {
	binary.LittleEndian.PutUint32(buf, i)
	return 4
}

func putUint64(buf []byte, i uint64) int {
	binary.LittleEndian.PutUint64(buf, i)
	return 8
}

func putPrefixedString(buf []byte, s string) int {
	offset := putUint32(buf, uint32(len(s)))
	offset += copy(buf[offset:], s)
	return offset
}

func putPrefixedBytes(buf []byte, s []byte) int {
	offset := putUint32(buf, uint32(len(s)))
	offset += copy(buf[offset:], s)
	return offset
}

// skipReader skips n bytes and returns how many it skipped. If r cannot seek, and ends before that,
// the error is io.ErrUnexpectedEOF.
func skipReader(r io.Reader, n int64) (int64, error) {
	if rs, ok := r.(io.ReadSeeker); ok {
		// Having a Seek method does not mean it works: os.Stdin has one even when it is a pipe.
		if _, err := rs.Seek(0, io.SeekCurrent); err == nil {
			if _, err := rs.Seek(n, io.SeekCurrent); err != nil {
				return 0, err
			}
			return n, nil
		}
	}
	skipped, err := io.CopyN(io.Discard, r, n)
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return skipped, err
}
