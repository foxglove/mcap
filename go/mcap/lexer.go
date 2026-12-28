package mcap

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

type errInvalidChunkCrc struct {
	expected uint32
	actual   uint32
}

func (e *errInvalidChunkCrc) Error() string {
	return fmt.Sprintf("invalid chunk CRC: %x != %x", e.actual, e.expected)
}

type magicLocation int

const (
	magicLocationStart magicLocation = iota
	magicLocationEnd
)

func (m magicLocation) String() string {
	switch m {
	case magicLocationStart:
		return "start"
	case magicLocationEnd:
		return "end"
	default:
		return "unknown"
	}
}

const (
	// TokenHeader represents a header token.
	TokenHeader TokenType = iota
	// TokenFooter represents a footer token.
	TokenFooter
	// TokenSchema represents a schema token.
	TokenSchema
	// TokenChannel represents a channel token.
	TokenChannel
	// TokenMessage represents a message token.
	TokenMessage
	// TokenChunk represents a chunk token.
	TokenChunk
	// TokenMessageIndex represents a message index token.
	TokenMessageIndex
	// TokenChunkIndex represents a chunk index token.
	TokenChunkIndex
	// TokenAttachmentIndex represents an attachment index token.
	TokenAttachmentIndex
	// TokenStatistics represents a statistics token.
	TokenStatistics
	// TokenMetadata represents a metadata token.
	TokenMetadata
	// TokenSummaryOffset represents a summary offset token.
	TokenMetadataIndex
	// TokenDataEnd represents a data end token.
	TokenSummaryOffset
	// 	TokenError represents an error token.
	TokenDataEnd
	// TokenError represents an error token.
	TokenError
	// TokenInvalidChunk represents a chunk token that failed CRC validation.
	TokenInvalidChunk
)

// TokenType encodes a type of token from the lexer.
type TokenType int

// String converts a token type to its string representation.
func (t TokenType) String() string {
	switch t {
	case TokenHeader:
		return "header"
	case TokenFooter:
		return "footer"
	case TokenSchema:
		return "schema"
	case TokenChannel:
		return "channel"
	case TokenMessage:
		return "message"
	case TokenChunk:
		return "chunk"
	case TokenMessageIndex:
		return "message index"
	case TokenChunkIndex:
		return "chunk index"
	case TokenAttachmentIndex:
		return "attachment index"
	case TokenStatistics:
		return "statistics"
	case TokenMetadata:
		return "metadata"
	case TokenSummaryOffset:
		return "summary offset"
	case TokenDataEnd:
		return "data end"
	case TokenError:
		return "error"
	case TokenInvalidChunk:
		return "invalid chunk"
	default:
		return "unknown"
	}
}

// Lexer is a low-level reader for mcap files that emits tokenized byte strings
// without parsing or interpreting them, except in the case of chunks, which may
// be optionally de-chunked.
type Lexer struct {
	basereader io.Reader
	reader     io.Reader
	emitChunks bool

	decoders decoders
	inChunk  bool
	// chunkRecord limits reads to the chunk record being lexed, and chunkRecordLen is that
	// record's length. Whatever chunkRecord has left once the chunk's records end is skipped.
	chunkRecord              io.LimitedReader
	chunkRecordLen           uint64
	chunkSizeChecker         chunkSizeChecker
	buf                      []byte
	uncompressedChunk        []byte
	validateChunkCRCs        bool
	computeAttachmentCRCs    bool
	emitInvalidChunks        bool
	maxRecordSize            int
	maxDecompressedChunkSize int
	attachmentCallback       func(*AttachmentReader) error
	decompressors            map[CompressionFormat]ResettableReader

	// skipMagic also accepts input that ends without the trailing magic bytes.
	skipMagic bool
	// afterFooter is set once the footer has been returned. After it, Next only reads and checks
	// the trailing magic bytes.
	afterFooter bool
	// atEnd is set once the trailing magic has been read, so further calls keep returning io.EOF.
	atEnd bool
}

// Next returns the next token from the lexer as a byte array. The result will
// be sliced out of the provided buffer `p`, if p has adequate space. If p does
// not have adequate space, a new buffer with sufficient size is allocated for
// the result.
func (l *Lexer) Next(p []byte) (TokenType, []byte, error) {
	for {
		if l.afterFooter {
			return TokenError, nil, l.readTrailingMagic()
		}
		readLength, err := io.ReadFull(l.reader, l.buf[:9])
		if err != nil {
			unexpectedEOF := errors.Is(err, io.ErrUnexpectedEOF)
			eof := errors.Is(err, io.EOF)
			if l.inChunk && (eof || unexpectedEOF) {
				l.inChunk = false
				l.reader = l.basereader
				if unexpectedEOF {
					// The chunk's records ended partway through a record header.
					return TokenError, nil, &ErrTruncatedRecord{opcode: OpCode(l.buf[0]), actualLen: readLength}
				}
				if err := l.skipChunkRemainder(); err != nil {
					return TokenError, nil, err
				}
				continue
			}
			if eof || unexpectedEOF {
				return TokenError, nil, l.endOfInput(l.buf[:readLength])
			}
			return TokenError, nil, err
		}
		opcode := OpCode(l.buf[0])
		recordLen := binary.LittleEndian.Uint64(l.buf[1:9])
		if l.maxRecordSize > 0 && recordLen > uint64(l.maxRecordSize) {
			return TokenError, nil, ErrRecordTooLarge
		}

		// Chunks and attachments require special handling to avoid
		// materialization into RAM. If it's a chunk, open up a decompressor and
		// swap it in as the active reader, then continue on the next message
		// (which will be from the chunk data). If it's an attachment, parse the
		// record into an AttachmentReader and call any user-supplied callback.
		// Then discard any remaining data and continue to the next record.
		switch opcode {
		case OpChunk:
			if !l.emitChunks {
				err := loadChunk(l, recordLen)
				if err != nil {
					if l.emitInvalidChunks {
						var invalidCrc *errInvalidChunkCrc
						if errors.As(err, &invalidCrc) {
							return TokenInvalidChunk, nil, err
						}
					}
					return TokenError, nil, err
				}
				continue
			}
		case OpAttachment:
			limitReader := &io.LimitedReader{
				R: l.reader,
				N: int64(recordLen),
			}

			if l.attachmentCallback != nil {
				attachmentReader, err := parseAttachmentReader(
					limitReader,
					l.computeAttachmentCRCs,
				)
				if err != nil {
					return TokenError, nil, fmt.Errorf("failed to parse attachment: %w", err)
				}
				err = l.attachmentCallback(attachmentReader)
				if err != nil {
					return TokenError, nil, fmt.Errorf("failed to handle attachment: %w", err)
				}
			}

			// skip the base reader ahead to cover any unconsumed bytes of the attachment
			err := skipReader(limitReader.R, limitReader.N)
			if err != nil {
				return TokenError, nil, fmt.Errorf("failed to consume unhandled attachment data: %w", err)
			}
			continue
		}

		if recordLen > uint64(cap(p)) {
			p, err = makeSafe(recordLen)
			if err != nil {
				return TokenError, nil, fmt.Errorf("failed to allocate %d bytes for %s token: %w", recordLen, opcode, err)
			}
		}

		record := p[:recordLen]
		readLength, err = io.ReadFull(l.reader, record)
		// ReadFull reports io.EOF rather than io.ErrUnexpectedEOF when none of the record's bytes
		// were available, which is just as much a truncation.
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			return TokenError, nil, &ErrTruncatedRecord{
				opcode:      opcode,
				actualLen:   readLength,
				expectedLen: recordLen,
			}
		}
		if err != nil {
			return TokenError, nil, err
		}

		switch opcode {
		case OpMessage:
			return TokenMessage, record, nil
		case OpHeader:
			return TokenHeader, record, nil
		case OpSchema:
			return TokenSchema, record, nil
		case OpDataEnd:
			return TokenDataEnd, record, nil
		case OpChannel:
			return TokenChannel, record, nil
		case OpFooter:
			l.afterFooter = true
			return TokenFooter, record, nil
		case OpAttachmentIndex:
			return TokenAttachmentIndex, record, nil
		case OpChunkIndex:
			return TokenChunkIndex, record, nil
		case OpStatistics:
			return TokenStatistics, record, nil
		case OpMessageIndex:
			return TokenMessageIndex, record, nil
		case OpChunk:
			return TokenChunk, record, nil
		case OpMetadata:
			return TokenMetadata, record, nil
		case OpMetadataIndex:
			return TokenMetadataIndex, record, nil
		case OpSummaryOffset:
			return TokenSummaryOffset, record, nil
		case OpReserved:
			return TokenError, nil, ErrInvalidZeroOpcode
		default:
			continue // skip unrecognized opcodes
		}
	}
}

// readTrailingMagic reads the bytes after the footer. The footer is the last record, so these
// bytes must be the trailing magic, followed by the end of the input.
func (l *Lexer) readTrailingMagic() error {
	readLength, err := io.ReadFull(l.reader, l.buf[:len(Magic)])
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return l.endOfInput(l.buf[:readLength])
		}
		return err
	}
	if !bytes.Equal(Magic, l.buf[:len(Magic)]) {
		return &ErrBadMagic{location: magicLocationEnd, actual: append([]byte(nil), l.buf[:len(Magic)]...)}
	}
	// Nothing may follow the trailing magic.
	extra, err := io.ReadFull(l.reader, l.buf[:1])
	if extra > 0 {
		return ErrBytesAfterMagic
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	l.atEnd = true
	return io.EOF
}

// endOfInput classifies the end of the input, where tail holds the bytes left after the last
// record. The only clean end is the trailing magic right after the footer, which
// readTrailingMagic handles: input that stops anywhere else is reported as truncated, unless
// SkipMagic was set.
func (l *Lexer) endOfInput(tail []byte) error {
	if l.atEnd {
		return io.EOF
	}
	if len(tail) == len(Magic) && bytes.Equal(Magic, tail) {
		if l.skipMagic {
			return io.EOF
		}
		// The trailing magic bytes are present, but the Footer record is not.
		return ErrTruncatedFile
	}
	if l.skipMagic && len(tail) == 0 {
		return io.EOF
	}
	if l.afterFooter {
		return &ErrBadMagic{location: magicLocationEnd, actual: append([]byte(nil), tail...)}
	}
	if len(tail) == 0 {
		return ErrTruncatedFile
	}
	return &ErrTruncatedRecord{opcode: OpCode(tail[0]), actualLen: len(tail)}
}

// Close the lexer.
func (l *Lexer) Close() {
	if l.decoders.zstd != nil {
		l.decoders.zstd.Close()
	}
}

type decoders struct {
	zstd *zstd.Decoder
	lz4  *lz4.Reader
	none *bytes.Reader
}

func validateMagic(r io.Reader, location magicLocation) error {
	magic := make([]byte, len(Magic))
	if readLen, err := io.ReadFull(r, magic); err != nil {
		return &ErrBadMagic{actual: magic[:readLen], location: location}
	}
	if !bytes.Equal(magic, Magic) {
		return &ErrBadMagic{actual: magic, location: location}
	}
	return nil
}

func (l *Lexer) setNoneDecoder(buf []byte) {
	if l.decoders.none == nil {
		l.decoders.none = bytes.NewReader(buf)
	} else {
		l.decoders.none.Reset(buf)
	}
	l.reader = l.decoders.none
}

func (l *Lexer) setZSTDDecoder(r io.Reader) error {
	if l.decoders.zstd == nil {
		decoder, err := zstd.NewReader(r)
		if err != nil {
			return err
		}
		l.decoders.zstd = decoder
	} else {
		err := l.decoders.zstd.Reset(r)
		if err != nil {
			return err
		}
	}
	l.reader = l.decoders.zstd
	return nil
}

func (l *Lexer) setLZ4Decoder(r io.Reader) {
	if l.decoders.lz4 == nil {
		l.decoders.lz4 = lz4.NewReader(r)
	} else {
		l.decoders.lz4.Reset(r)
	}
	l.reader = l.decoders.lz4
}

// verifyChunkEOF confirms that a chunk decompressor has no bytes left beyond its declared
// uncompressed size and drains any trailing frame checksum (such as LZ4 content checksums).
func verifyChunkEOF(r io.Reader, expected uint64) error {
	var extra [1]byte
	n, err := io.ReadFull(r, extra[:])
	if n > 0 {
		return fmt.Errorf("chunk decompressed size exceeds declared uncompressed size %d", expected)
	}
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

// chunkSizeChecker wraps a chunk decompressor during streaming reads so that any mismatch between
// the actual decompressed byte count and the chunk's declared uncompressed size is rejected
// without buffering the full chunk in memory.
type chunkSizeChecker struct {
	r        io.Reader
	expected uint64
	read     uint64
	eof      bool
}

func (c *chunkSizeChecker) reset(r io.Reader, expected uint64) {
	c.r = r
	c.expected = expected
	c.read = 0
	c.eof = false
}

func (c *chunkSizeChecker) Read(p []byte) (int, error) {
	if c.eof {
		if c.read != c.expected {
			return 0, fmt.Errorf("chunk decompressed to %d bytes, expected %d", c.read, c.expected)
		}
		return 0, io.EOF
	}
	if c.read == c.expected {
		if err := verifyChunkEOF(c.r, c.expected); err != nil {
			return 0, err
		}
		c.eof = true
		return 0, io.EOF
	}
	remaining := c.expected - c.read
	if uint64(len(p)) > remaining {
		p = p[:remaining]
	}
	n, err := c.r.Read(p)
	c.read += uint64(n)
	if errors.Is(err, io.EOF) {
		c.eof = true
		if c.read != c.expected {
			return n, fmt.Errorf("chunk decompressed to %d bytes, expected %d", c.read, c.expected)
		}
	}
	return n, err
}

// chunkFixedFieldsLen is the length of the fixed-size fields that start a chunk record: message
// start time, message end time, uncompressed size, uncompressed CRC, and compression length.
const chunkFixedFieldsLen = 8 + 8 + 8 + 4 + 4

// skipChunkRemainder moves the base reader to the end of the chunk record whose records have just
// ended. A decompressor may stop before the end of the compressed data, and a chunk record may
// carry bytes after its records. Neither is part of the next record.
func (l *Lexer) skipChunkRemainder() error {
	remainder := l.chunkRecord.N
	if remainder <= 0 {
		return nil
	}
	l.chunkRecord.N = 0
	err := skipReader(l.basereader, remainder)
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return &ErrTruncatedRecord{
			opcode:      OpChunk,
			expectedLen: l.chunkRecordLen,
			actualLen:   int(l.chunkRecordLen - uint64(remainder)),
		}
	}
	return err
}

func loadChunk(l *Lexer, recordLen uint64) error {
	if l.inChunk {
		return ErrNestedChunk
	}
	// The record must hold at least the fixed fields and the records length.
	if recordLen < chunkFixedFieldsLen+8 {
		return fmt.Errorf("chunk record length %d is shorter than the minimum of %d",
			recordLen, chunkFixedFieldsLen+8)
	}
	readLength, err := io.ReadFull(l.reader, l.buf[:chunkFixedFieldsLen])
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return &ErrTruncatedRecord{
			opcode:      OpChunk,
			expectedLen: recordLen,
			actualLen:   readLength,
		}
	}
	if err != nil {
		return err
	}

	_, offset, err := getUint64(l.buf, 0) // start
	if err != nil {
		return fmt.Errorf("failed to read start: %w", err)
	}
	_, offset, err = getUint64(l.buf, offset) // end
	if err != nil {
		return fmt.Errorf("failed to read end: %w", err)
	}
	uncompressedSize, offset, err := getUint64(l.buf, offset)
	if err != nil {
		return fmt.Errorf("failed to read uncompressed size: %w", err)
	}
	uncompressedCRC, offset, err := getUint32(l.buf, offset)
	if err != nil {
		return fmt.Errorf("failed to read uncompressed CRC: %w", err)
	}
	compressionLen, _, err := getUint32(l.buf, offset)
	if err != nil {
		return fmt.Errorf("failed to read compression length: %w", err)
	}

	// The compression string and the records length must fit in the rest of the record. Compare
	// in uint64 space, where compressionLen+8 cannot overflow.
	compressionEnd := uint64(compressionLen) + 8
	if compressionEnd > recordLen-chunkFixedFieldsLen {
		return fmt.Errorf("chunk compression length %d exceeds remaining chunk bytes %d",
			compressionLen, recordLen-chunkFixedFieldsLen-8)
	}

	// l.buf has room for the longest compression name the lexer supports, so a name that does
	// not fit is unsupported whatever its bytes are, and is rejected without being read.
	if compressionEnd > uint64(len(l.buf)) {
		return fmt.Errorf("unsupported compression: name is %d bytes long", compressionLen)
	}

	// read compression and records length into buffer
	thisReadLength, err := io.ReadFull(l.reader, l.buf[:compressionEnd])
	readLength += thisReadLength
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return &ErrTruncatedRecord{
			opcode:      OpChunk,
			expectedLen: recordLen,
			actualLen:   readLength,
		}
	}
	if err != nil {
		return fmt.Errorf("failed to read compression from chunk: %w", err)
	}
	compression := CompressionFormat(l.buf[:compressionLen])
	recordsLength, _, err := getUint64(l.buf, int(compressionLen))
	if err != nil {
		return fmt.Errorf("failed to read records length: %w", err)
	}
	remaining := recordLen - chunkFixedFieldsLen - compressionEnd
	if recordsLength > remaining {
		return fmt.Errorf("chunk records length %d exceeds remaining chunk bytes %d",
			recordsLength, remaining)
	}
	if remaining > math.MaxInt64 {
		return fmt.Errorf("chunk record length %d is out of range", recordLen)
	}

	// The chunk data is the next recordsLength bytes. chunkRecord tracks how much of the record
	// is left, so that the lexer resumes at the next record once the chunk data ends.
	l.chunkRecord = io.LimitedReader{R: l.reader, N: int64(remaining)}
	l.chunkRecordLen = recordLen
	lr := io.LimitReader(&l.chunkRecord, int64(recordsLength))
	switch {
	case l.decompressors[compression] != nil: // must be top
		decoder := l.decompressors[compression]
		err = decoder.Reset(lr)
		if err != nil {
			return fmt.Errorf("failed to reset custom decompressor: %w", err)
		}
		l.reader = decoder
	case compression == CompressionNone:
		if uncompressedSize != recordsLength {
			return fmt.Errorf("uncompressed chunk declares uncompressed size %d but carries %d bytes",
				uncompressedSize, recordsLength)
		}
		l.reader = lr
	case compression == CompressionZSTD:
		err = l.setZSTDDecoder(lr)
		if err != nil {
			return err
		}
	case compression == CompressionLZ4:
		l.setLZ4Decoder(lr)
	default:
		return fmt.Errorf("unsupported compression: %s", string(compression))
	}
	l.inChunk = true

	// if we are validating the CRC, we need to fully decompress the chunk right
	// here, then rewrap the decompressed data in a compatible reader after
	// validation. If we are not validating CRCs, we can use incremental
	// decompression for the chunk's data, which may be beneficial to streaming
	// readers.
	if l.validateChunkCRCs {
		if l.maxDecompressedChunkSize > 0 && uncompressedSize > uint64(l.maxDecompressedChunkSize) {
			return ErrChunkTooLarge
		}
		if uint64(len(l.uncompressedChunk)) < uncompressedSize {
			l.uncompressedChunk, err = makeSafe(uncompressedSize * 2)
			if err != nil {
				return fmt.Errorf("failed to allocate chunk buffer: %w", err)
			}
		}

		n, err := io.ReadFull(l.reader, l.uncompressedChunk[:uncompressedSize])
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return fmt.Errorf("chunk decompressed to %d bytes, expected %d", n, uncompressedSize)
			}
			return fmt.Errorf("failed to decompress chunk: %w", err)
		}

		// Verify the decompressor has no bytes left past the declared uncompressed size
		// and drain any trailing frame checksum (e.g. LZ4 content checksum).
		if err := verifyChunkEOF(l.reader, uncompressedSize); err != nil {
			return fmt.Errorf("failed to decompress chunk: %w", err)
		}

		crc := crc32.ChecksumIEEE(l.uncompressedChunk[:uncompressedSize])
		if uncompressedCRC > 0 && crc != uncompressedCRC {
			return &errInvalidChunkCrc{expected: uncompressedCRC, actual: crc}
		}
		l.setNoneDecoder(l.uncompressedChunk[:uncompressedSize])
	} else if compression != CompressionNone || l.decompressors[compression] != nil {
		l.chunkSizeChecker.reset(l.reader, uncompressedSize)
		l.reader = &l.chunkSizeChecker
	}
	return nil
}

// LexerOptions holds options for the lexer.
type LexerOptions struct {
	// SkipMagic instructs the lexer not to validate the leading magic bytes, and to treat the end
	// of its input as a clean end (io.EOF) even without trailing magic bytes, e.g. when lexing a
	// slice of a file. Without it, input that ends before the trailing magic yields
	// ErrTruncatedFile, ErrTruncatedRecord, or ErrBadMagic.
	SkipMagic bool
	// ValidateChunkCRC instructs the lexer to validate CRC checksums for
	// chunks.
	ValidateChunkCRCs bool
	// ComputeAttachmentCRCs instructs the lexer to compute CRCs for any
	// attachments parsed from the file. Consumers should only set this to true
	// if they intend to validate those CRCs in their attachment callback.
	ComputeAttachmentCRCs bool
	// EmitChunks instructs the lexer to emit chunk records without de-chunking.
	// It is incompatible with ValidateCRC.
	EmitChunks bool
	// EmitChunks instructs the lexer to emit TokenInvalidChunk rather than TokenError when CRC
	// validation fails.
	EmitInvalidChunks bool
	// MaxDecompressedChunkSize defines the maximum size chunk the lexer will
	// decompress. Chunks larger than this will result in an error.
	MaxDecompressedChunkSize int
	// MaxRecordSize defines the maximum size record the lexer will read.
	// Records larger than this will result in an error.
	MaxRecordSize int
	// AttachmentCallback is a function to execute on attachments encountered in the file.
	AttachmentCallback func(*AttachmentReader) error
	// Decompressors are custom decompressors. Chunks matching the supplied
	// compression format will be decompressed with the provided
	// ResettableReader instead of the default implementation.
	Decompressors map[CompressionFormat]ResettableReader
}

// NewLexer returns a new lexer for the given reader.
func NewLexer(r io.Reader, opts ...*LexerOptions) (*Lexer, error) {
	var maxRecordSize, maxDecompressedChunkSize int
	var computeAttachmentCRCs, validateChunkCRCs, emitChunks, emitInvalidChunks, skipMagic bool
	var attachmentCallback func(*AttachmentReader) error
	var decompressors map[CompressionFormat]ResettableReader
	if len(opts) > 0 {
		validateChunkCRCs = opts[0].ValidateChunkCRCs
		computeAttachmentCRCs = opts[0].ComputeAttachmentCRCs
		emitChunks = opts[0].EmitChunks
		emitInvalidChunks = opts[0].EmitInvalidChunks
		skipMagic = opts[0].SkipMagic
		maxRecordSize = opts[0].MaxRecordSize
		maxDecompressedChunkSize = opts[0].MaxDecompressedChunkSize
		attachmentCallback = opts[0].AttachmentCallback
		decompressors = opts[0].Decompressors
	}
	if !skipMagic {
		err := validateMagic(r, magicLocationStart)
		if err != nil {
			return nil, err
		}
	}

	// buf must hold the fixed fields of a chunk record, and then the compression name of any
	// supported format followed by the 8-byte records length.
	bufLen := chunkFixedFieldsLen
	for compression := range decompressors {
		bufLen = max(bufLen, len(compression)+8)
	}

	return &Lexer{
		basereader:               r,
		reader:                   r,
		buf:                      make([]byte, bufLen),
		skipMagic:                skipMagic,
		validateChunkCRCs:        validateChunkCRCs,
		computeAttachmentCRCs:    computeAttachmentCRCs,
		emitChunks:               emitChunks,
		emitInvalidChunks:        emitInvalidChunks,
		maxRecordSize:            maxRecordSize,
		maxDecompressedChunkSize: maxDecompressedChunkSize,
		attachmentCallback:       attachmentCallback,
		decompressors:            decompressors,
	}, nil
}
