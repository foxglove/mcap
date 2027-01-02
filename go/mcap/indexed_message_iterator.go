package mcap

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/bits"
	"slices"
	"sort"

	"math"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

const (
	chunkBufferGrowthMultiple = 1.2
)

type chunkSlot struct {
	buf            []byte
	unreadMessages uint64
}

type messageIndexWithChunkSlot struct {
	timestamp      uint64
	offset         uint64
	chunkSlotIndex int
}

// indexedMessageIterator is an iterator over an indexed mcap io.ReadSeeker (as
// seeking is required). It reads index information from the MCAP summary section first, then
// seeks to chunk records in the data section.
//
// This iterator reads in order by maintaining two ordered queues, one for chunk indexes and one
// for message indexes. On every call to NextInto(), the front element of both queues is checked and
// the earlier is used. When a chunk index is first, the chunk is decompressed, indexed, the
// new message indexes are pushed onto the message index queue and sorted.
// When a message index is first, that message is copied out of the decompressed chunk and yielded
// to the caller.
type indexedMessageIterator struct {
	lexer  *Lexer
	rs     io.ReadSeeker
	topics map[string]bool
	bounds logTimeRange
	order  ReadOrder

	validateChunkCRCs bool

	// channels holds the channels on selected topics, and otherChannels the rest. A channel in neither
	// has not been found yet: it is missing from the summary section.
	channels      slicemap[Channel]
	otherChannels slicemap[Channel]
	schemas       slicemap[Schema]
	// definitionOffset is where scanForDefinitions continues from.
	definitionOffset uint64
	definitionLexer  *Lexer

	statistics        *Statistics
	chunkIndexes      []*ChunkIndex
	attachmentIndexes []*AttachmentIndex
	metadataIndexes   []*MetadataIndex
	footer            *Footer
	fileSize          int64

	curChunkIndex   int
	messageIndexes  []messageIndexWithChunkSlot
	curMessageIndex int
	chunkSlots      []chunkSlot

	zstdDecoder           *zstd.Decoder
	lz4Reader             *lz4.Reader
	hasReadSummarySection bool
	hasSelectedChunks     bool

	recordBuf        []byte
	metadataCallback func(*Metadata) error
}

func (it *indexedMessageIterator) seekTo(offset uint64) error {
	if offset > uint64(math.MaxInt64) {
		return fmt.Errorf("%w: %d > int64 max", ErrBadOffset, offset)
	}
	signedOffset := int64(offset)
	if signedOffset >= it.fileSize {
		return fmt.Errorf("%w: %d past file end %d", ErrBadOffset, offset, it.fileSize)
	}
	_, err := it.rs.Seek(signedOffset, io.SeekStart)
	return err
}

// parseIndexSection parses the index section of the file and populates the
// related fields of the structure. It must be called prior to any of the other
// access methods.
func (it *indexedMessageIterator) parseSummarySection() error {
	const footerStartOffsetFromEnd = 8 + 4 + 8 + 8 // magic, plus 20 bytes footer
	footerStartPos, err := it.rs.Seek(-footerStartOffsetFromEnd, io.SeekEnd)
	if err != nil {
		return err
	}
	it.fileSize = footerStartPos + footerStartOffsetFromEnd
	buf := make([]byte, 8+20)
	_, err = io.ReadFull(it.rs, buf)
	if err != nil {
		return fmt.Errorf("read error: %w", err)
	}
	magic := buf[20:]
	if !bytes.Equal(magic, Magic) {
		return &ErrBadMagic{location: magicLocationEnd, actual: magic}
	}
	footer, err := ParseFooter(buf[:20])
	if err != nil {
		return fmt.Errorf("failed to parse footer: %w", err)
	}
	it.footer = footer

	// scan the whole summary section
	if footer.SummaryStart == 0 {
		it.hasReadSummarySection = true
		return nil
	}
	err = it.seekTo(footer.SummaryStart)
	if err != nil {
		return fmt.Errorf("failed to seek to summary start: %w", err)
	}

	lexer, err := NewLexer(bufio.NewReader(it.rs), &LexerOptions{
		SkipMagic: true,
	})
	if err != nil {
		return fmt.Errorf("failed to create lexer: %w", err)
	}
	defer lexer.Close()

	for {
		tokenType, record, err := lexer.Next(nil)
		if err != nil {
			return fmt.Errorf("failed to get next token: %w", err)
		}
		switch tokenType {
		case TokenSchema:
			schema, err := ParseSchema(record)
			if err != nil {
				return fmt.Errorf("failed to parse schema: %w", err)
			}
			it.schemas.Set(schema.ID, schema)
		case TokenChannel:
			channelInfo, err := ParseChannel(record)
			if err != nil {
				return fmt.Errorf("failed to parse channel info: %w", err)
			}
			it.setChannel(channelInfo)
		case TokenAttachmentIndex:
			idx, err := ParseAttachmentIndex(record)
			if err != nil {
				return fmt.Errorf("failed to parse attachment index: %w", err)
			}
			it.attachmentIndexes = append(it.attachmentIndexes, idx)
		case TokenMetadataIndex:
			idx, err := ParseMetadataIndex(record)
			if err != nil {
				return fmt.Errorf("failed to parse metadata index: %w", err)
			}
			it.metadataIndexes = append(it.metadataIndexes, idx)
		case TokenChunkIndex:
			idx, err := ParseChunkIndex(record)
			if err != nil {
				return fmt.Errorf("failed to parse chunk index: %w", err)
			}
			it.chunkIndexes = append(it.chunkIndexes, idx)
		case TokenStatistics:
			stats, err := ParseStatistics(record)
			if err != nil {
				return fmt.Errorf("failed to parse statistics: %w", err)
			}
			it.statistics = stats
		case TokenFooter:
			// sort chunk indexes in the order that they will need to be loaded, depending on the specified
			// read order.
			switch it.order {
			case FileOrder:
				sort.Slice(it.chunkIndexes, func(i, j int) bool {
					return it.chunkIndexes[i].ChunkStartOffset < it.chunkIndexes[j].ChunkStartOffset
				})
			case LogTimeOrder:
				sort.Slice(it.chunkIndexes, func(i, j int) bool {
					if it.chunkIndexes[i].MessageStartTime == it.chunkIndexes[j].MessageStartTime {
						return it.chunkIndexes[i].ChunkStartOffset < it.chunkIndexes[j].ChunkStartOffset
					}
					return it.chunkIndexes[i].MessageStartTime < it.chunkIndexes[j].MessageStartTime
				})
			case ReverseLogTimeOrder:
				sort.Slice(it.chunkIndexes, func(i, j int) bool {
					if it.chunkIndexes[i].MessageEndTime == it.chunkIndexes[j].MessageEndTime {
						return it.chunkIndexes[i].ChunkStartOffset > it.chunkIndexes[j].ChunkStartOffset
					}
					return it.chunkIndexes[i].MessageEndTime > it.chunkIndexes[j].MessageEndTime
				})
			}
			it.hasReadSummarySection = true
			return nil
		}
	}
}

func (it *indexedMessageIterator) setChannel(channel *Channel) {
	if len(it.topics) == 0 || it.topics[channel.Topic] {
		it.channels.Set(channel.ID, channel)
	} else {
		it.otherChannels.Set(channel.ID, channel)
	}
}

// selectChunks drops the chunk indexes that have no messages in the requested time range and topics.
func (it *indexedMessageIterator) selectChunks() error {
	var selected []*ChunkIndex
	for _, idx := range it.chunkIndexes {
		if !it.bounds.overlapsLogTimes(idx.MessageStartTime, idx.MessageEndTime) {
			continue
		}
		hasTopic, err := it.chunkHasSelectedChannel(idx)
		if err != nil {
			return err
		}
		if hasTopic {
			selected = append(selected, idx)
		}
	}
	it.chunkIndexes = selected
	return nil
}

func (it *indexedMessageIterator) chunkHasSelectedChannel(idx *ChunkIndex) (bool, error) {
	// Can't infer absence of a topic if there are no message indexes.
	if len(it.topics) == 0 || len(idx.MessageIndexOffsets) == 0 {
		return true, nil
	}
	// Look for a known channel first, because finding an unknown one can read much of the file.
	// NB: It would be nice if we had a more compact/direct representation of what channels are in
	// a chunk.
	for chanID := range idx.MessageIndexOffsets {
		if it.channels.Get(chanID) != nil {
			return true, nil
		}
	}
	// Report a failed lookup only if it matters, so that the result does not depend on the map order.
	// After one fails, check the other channels without repeating it.
	var lookupErr error
	for chanID := range idx.MessageIndexOffsets {
		selected := it.channels.Get(chanID) != nil
		if !selected && lookupErr == nil {
			selected, lookupErr = it.isChannelSelected(chanID)
		}
		if selected {
			return true, nil
		}
	}
	return false, lookupErr
}

// isChannelSelected returns whether the channel is on a selected topic. If the channel is missing
// from the summary section, it is looked up in the data section.
func (it *indexedMessageIterator) isChannelSelected(id uint16) (bool, error) {
	for {
		if it.channels.Get(id) != nil {
			return true, nil
		}
		if it.otherChannels.Get(id) != nil {
			return false, nil
		}
		more, err := it.scanForDefinitions()
		if err != nil {
			return false, fmt.Errorf("failed to scan for channel %d: %w", id, err)
		}
		if !more {
			return false, fmt.Errorf("no channel record found with ID %d", id)
		}
	}
}

// findSchema returns the schema with the given ID. If it is missing from the summary section, it is
// looked up in the data section.
func (it *indexedMessageIterator) findSchema(id uint16) (*Schema, error) {
	for {
		if schema := it.schemas.Get(id); schema != nil {
			return schema, nil
		}
		more, err := it.scanForDefinitions()
		if err != nil {
			return nil, fmt.Errorf("failed to scan for schema %d: %w", id, err)
		}
		if !more {
			return nil, fmt.Errorf("no schema record found with ID %d", id)
		}
	}
}

// scanForDefinitions finds the next schema, channel or chunk record in the data section, and adds the
// schemas and channels in it. It returns false at the end of the data section.
//
// The spec requires a summary with chunk indexes to repeat the schemas and channels, but some files
// leave them out. Each call continues where the last one stopped, so a lookup reads only as far as
// the record it needs. The Python reader does the same.
func (it *indexedMessageIterator) scanForDefinitions() (bool, error) {
	if err := it.seekTo(it.definitionOffset); err != nil {
		return false, err
	}
	reader := bufio.NewReader(it.rs)
	header := make([]byte, 1+8)
	for {
		if _, err := io.ReadFull(reader, header); err != nil {
			return false, fmt.Errorf("failed to read record header: %w", err)
		}
		length := binary.LittleEndian.Uint64(header[1:])
		next, overflow := checkedAdd(it.definitionOffset+1+8, length)
		if overflow || next >= uint64(it.fileSize) {
			return false, fmt.Errorf("record at offset %d extends past the data section", it.definitionOffset)
		}
		switch OpCode(header[0]) {
		case OpDataEnd, OpFooter:
			return false, nil
		case OpSchema, OpChannel, OpChunk:
			record := io.MultiReader(bytes.NewReader(header), io.LimitReader(reader, int64(length)))
			if err := it.readDefinitions(record); err != nil {
				return false, err
			}
			it.definitionOffset = next
			return true, nil
		}
		it.definitionOffset = next
		// A run of small records, such as message indexes, does not cost a seek each.
		if length <= uint64(reader.Buffered()) {
			if _, err := reader.Discard(int(length)); err != nil {
				return false, err
			}
			continue
		}
		if err := it.seekTo(next); err != nil {
			return false, err
		}
		reader.Reset(it.rs)
	}
}

// readDefinitions adds the schemas and channels in a record, which can be a chunk.
func (it *indexedMessageIterator) readDefinitions(record io.Reader) error {
	// Keep the lexer, because a new one allocates a new decompressor.
	if it.definitionLexer == nil {
		lexer, err := NewLexer(nil, &LexerOptions{
			SkipMagic:         true,
			ValidateChunkCRCs: it.validateChunkCRCs,
		})
		if err != nil {
			return fmt.Errorf("failed to create lexer: %w", err)
		}
		it.definitionLexer = lexer
	}
	lexer := it.definitionLexer
	lexer.basereader = record
	lexer.reset()
	defer lexer.reset()
	var buf []byte
	for {
		tokenType, content, err := lexer.Next(buf)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("failed to get next token: %w", err)
		}
		if cap(content) > cap(buf) {
			buf = content
		}
		switch tokenType {
		case TokenSchema:
			err = it.addSchema(content)
		case TokenChannel:
			err = it.addChannel(content)
		}
		if err != nil {
			return err
		}
	}
}

// addSchema adds the schema in a record from the data section, unless its ID is already known.
func (it *indexedMessageIterator) addSchema(record []byte) error {
	if id, _, err := getUint16(record, 0); err == nil && it.schemas.Get(id) != nil {
		return nil
	}
	schema, err := ParseSchema(record)
	if err != nil {
		return fmt.Errorf("failed to parse schema: %w", err)
	}
	it.schemas.Set(schema.ID, schema)
	return nil
}

// addChannel adds the channel in a record from the data section, unless its ID is already known.
func (it *indexedMessageIterator) addChannel(record []byte) error {
	id, _, err := getUint16(record, 0)
	if err == nil && (it.channels.Get(id) != nil || it.otherChannels.Get(id) != nil) {
		return nil
	}
	channel, err := ParseChannel(record)
	if err != nil {
		return fmt.Errorf("failed to parse channel info: %w", err)
	}
	it.setChannel(channel)
	return nil
}

// loadChunk seeks to and decompresses a chunk into a chunk slot, then populates it.messageIndexes
// with the offsets of messages in that chunk.
func (it *indexedMessageIterator) loadChunk(chunkIndex *ChunkIndex) (err error) {
	err = it.seekTo(chunkIndex.ChunkStartOffset)
	if err != nil {
		return err
	}

	compressedChunkLength := chunkIndex.ChunkLength
	// The length comes from the file, so check it before allocating. seekTo has checked the offset.
	maxLength := min(uint64(it.fileSize)-chunkIndex.ChunkStartOffset, math.MaxInt32)
	if compressedChunkLength < 1+8 || compressedChunkLength > maxLength {
		return fmt.Errorf("chunk index has chunk length %d, outside the supported range of 9 to %d",
			compressedChunkLength, maxLength)
	}
	if uint64(cap(it.recordBuf)) < compressedChunkLength {
		newCapacity := int(float64(compressedChunkLength) * chunkBufferGrowthMultiple)
		it.recordBuf = make([]byte, compressedChunkLength, newCapacity)
	} else {
		it.recordBuf = it.recordBuf[:compressedChunkLength]
	}
	_, err = io.ReadFull(it.rs, it.recordBuf)
	if err != nil {
		return fmt.Errorf("failed to read chunk data: %w", err)
	}
	parsedChunk, err := ParseChunk(it.recordBuf[9:])
	if err != nil {
		return fmt.Errorf("failed to parse chunk: %w", err)
	}
	compression := CompressionFormat(parsedChunk.Compression)
	switch compression {
	case CompressionNone, CompressionZSTD, CompressionLZ4:
	default:
		return fmt.Errorf("unsupported compression %s", compression)
	}
	err = checkUncompressedSize(compression, uint64(len(parsedChunk.Records)), parsedChunk.UncompressedSize)
	if err != nil {
		return err
	}
	// decompress the chunk data
	chunkSlotIndex := -1
	for i, chunkSlot := range it.chunkSlots {
		if chunkSlot.unreadMessages == 0 {
			chunkSlotIndex = i
			break
		}
	}
	if chunkSlotIndex == -1 {
		it.chunkSlots = append(it.chunkSlots, chunkSlot{})
		chunkSlotIndex = len(it.chunkSlots) - 1
	}
	chunkSlot := &it.chunkSlots[chunkSlotIndex]
	bufSize := parsedChunk.UncompressedSize
	if uint64(cap(chunkSlot.buf)) < bufSize {
		chunkSlot.buf, err = makeSafe(bufSize)
		if err != nil {
			return fmt.Errorf("failed to allocate %d bytes for uncompressed chunk: %w", bufSize, err)
		}
	} else {
		chunkSlot.buf = chunkSlot.buf[:bufSize]
	}
	switch compression {
	case CompressionNone:
		copy(chunkSlot.buf, parsedChunk.Records)
	case CompressionZSTD:
		if it.zstdDecoder == nil {
			// Without the limit, DecodeAll would grow the buffer for as long as the data decompresses.
			it.zstdDecoder, err = zstd.NewReader(nil, zstd.WithDecodeAllCapLimit(true))
			if err != nil {
				return fmt.Errorf("failed to instantiate zstd decoder: %w", err)
			}
		}
		chunkSlot.buf, err = it.zstdDecoder.DecodeAll(parsedChunk.Records, chunkSlot.buf[:0])
		if errors.Is(err, zstd.ErrDecoderSizeExceeded) {
			return fmt.Errorf("chunk has more than the expected %d bytes", bufSize)
		}
		if err != nil {
			return fmt.Errorf("failed to decode chunk data: %w", err)
		}
		if uint64(len(chunkSlot.buf)) != bufSize {
			return fmt.Errorf("chunk has %d bytes, expected %d", len(chunkSlot.buf), bufSize)
		}
	case CompressionLZ4:
		if it.lz4Reader == nil {
			it.lz4Reader = lz4.NewReader(bytes.NewReader(parsedChunk.Records))
		} else {
			it.lz4Reader.Reset(bytes.NewReader(parsedChunk.Records))
		}
		if err := readExactly(it.lz4Reader, chunkSlot.buf); err != nil {
			return fmt.Errorf("failed to decompress lz4 chunk: %w", err)
		}
	}
	if it.validateChunkCRCs && parsedChunk.UncompressedCRC != 0 {
		crc := crc32.ChecksumIEEE(chunkSlot.buf)
		if crc != parsedChunk.UncompressedCRC {
			return fmt.Errorf("%w: %x != %x", ErrInvalidChunkCRC, crc, parsedChunk.UncompressedCRC)
		}
	}
	// produce message indexes for the newly decompressed chunk data.
	var maxLogTime uint64
	// Always assume we need to sort newly added message indexes unless there are no outstanding
	// messages. Even though chunks indexes are in order of messageStartTime, the message indexes
	// within them may overlap or be out of order (especially when time/topic filters are considered).
	sortingRequired := true
	// if there are no message indexes outstanding, truncate now.
	if it.curMessageIndex == len(it.messageIndexes) {
		it.curMessageIndex = 0
		it.messageIndexes = it.messageIndexes[:0]
		sortingRequired = false
	}
	startIdx := len(it.messageIndexes)
	defer func() {
		// Drop the messages from a chunk that failed to load, because the next call loads it again.
		if err != nil {
			it.messageIndexes = it.messageIndexes[:startIdx]
			it.chunkSlots[chunkSlotIndex].unreadMessages = 0
		}
	}()
	for offset := uint64(0); offset < bufSize; {
		if bufSize < offset+1+8 {
			return fmt.Errorf("expected another record in chunk, but left with %d bytes", bufSize-offset)
		}
		opcodeAndLengthBuf := chunkSlot.buf[offset : offset+1+8]
		op := OpCode(opcodeAndLengthBuf[0])
		recordLen := binary.LittleEndian.Uint64(opcodeAndLengthBuf[1:])
		recordStart := offset + 1 + 8
		recordEnd, overflow := checkedAdd(recordStart, recordLen)
		if overflow {
			return fmt.Errorf("record length extends past uint64 range: start: %d, len: %d", recordStart, recordLen)
		}
		if bufSize < recordEnd {
			return fmt.Errorf(
				"%s record in chunk has length %d bytes but only %d remaining in chunk",
				op, recordLen, bufSize-recordStart)
		}
		recordContent := chunkSlot.buf[recordStart:recordEnd]
		switch op {
		case OpSchema:
			if err := it.addSchema(recordContent); err != nil {
				return err
			}
		case OpChannel:
			if err := it.addChannel(recordContent); err != nil {
				return err
			}
		case OpMessage:
			msg := Message{}
			if err := msg.PopulateFrom(recordContent, false); err != nil {
				return fmt.Errorf("could not parse message in chunk: %w", err)
			}
			if !it.bounds.includesLogTime(msg.LogTime) {
				break
			}
			selected := it.channels.Get(msg.ChannelID) != nil
			if !selected && it.otherChannels.Get(msg.ChannelID) == nil {
				if selected, err = it.isChannelSelected(msg.ChannelID); err != nil {
					return err
				}
			}
			if selected {
				it.messageIndexes = append(it.messageIndexes, messageIndexWithChunkSlot{
					timestamp:      msg.LogTime,
					offset:         offset,
					chunkSlotIndex: chunkSlotIndex,
				})
				if msg.LogTime < maxLogTime {
					sortingRequired = true
				} else {
					maxLogTime = msg.LogTime
				}
				chunkSlot.unreadMessages++
			}
		}
		offset = recordEnd
	}
	unreadMessageIndexes := it.messageIndexes[it.curMessageIndex:]
	switch it.order {
	case FileOrder:
		// message indexes are already in file order, no sorting needed
	case LogTimeOrder:
		if sortingRequired {
			// We stable-sort to ensure that if messages in different chunks have the
			// same timestamp, the one from the earlier-loaded chunk is returned first. The offset
			// field of the message index is not comparable between indexes of different chunks.
			sort.SliceStable(unreadMessageIndexes, func(i, j int) bool {
				return unreadMessageIndexes[i].timestamp < unreadMessageIndexes[j].timestamp
			})
		}
	case ReverseLogTimeOrder:
		// assume message indexes will always be mostly-in-order, so reversing the newly-added
		// indexes will put them mostly into reverse order, which speeds up sorting.
		// If the chunk is in order, no sorting is needed after reversing.
		slices.Reverse(it.messageIndexes[startIdx:])
		if sortingRequired {
			sort.SliceStable(unreadMessageIndexes, func(i, j int) bool {
				return unreadMessageIndexes[i].timestamp > unreadMessageIndexes[j].timestamp
			})
		}
	}
	// if there is more dead space at the front than there is live, remove the dead space by
	// copying the live data to the front and truncating.
	if len(unreadMessageIndexes) < it.curMessageIndex {
		copy(it.messageIndexes[:len(unreadMessageIndexes)], unreadMessageIndexes)
		it.messageIndexes = it.messageIndexes[:len(unreadMessageIndexes)]
		it.curMessageIndex = 0
	}

	return nil
}

// metadataNeedsScan returns true if the statistics count more metadata than the summary indexes, or
// if the summary has neither statistics nor a metadata index. The Python reader does the same.
func (it *indexedMessageIterator) metadataNeedsScan() bool {
	if it.statistics == nil {
		return len(it.metadataIndexes) == 0
	}
	return uint64(it.statistics.MetadataCount) > uint64(len(it.metadataIndexes))
}

// scanMetadataOffsets replaces it.metadataIndexes with the offsets of the metadata records in the
// data section. It seeks past the content of every record that is not already buffered, so that a
// run of small records, such as message indexes, does not cost a seek each.
func (it *indexedMessageIterator) scanMetadataOffsets() error {
	it.metadataIndexes = nil
	offset := uint64(len(Magic))
	if err := it.seekTo(offset); err != nil {
		return err
	}
	reader := bufio.NewReader(it.rs)
	header := make([]byte, 1+8)
	for {
		if _, err := io.ReadFull(reader, header); err != nil {
			return fmt.Errorf("failed to read record header: %w", err)
		}
		switch OpCode(header[0]) {
		case OpMetadata:
			it.metadataIndexes = append(it.metadataIndexes, &MetadataIndex{Offset: offset})
		case OpDataEnd, OpFooter:
			return nil
		}
		length := binary.LittleEndian.Uint64(header[1:])
		next, overflow := checkedAdd(offset+1+8, length)
		if overflow {
			return fmt.Errorf("record at offset %d extends past uint64 range", offset)
		}
		offset = next
		// At the end of the file, seekTo returns an error that is not io.EOF.
		if length <= uint64(reader.Buffered()) && offset < uint64(it.fileSize) {
			if _, err := reader.Discard(int(length)); err != nil {
				return err
			}
			continue
		}
		if err := it.seekTo(offset); err != nil {
			return err
		}
		reader.Reset(it.rs)
	}
}

func readRecord(r io.Reader, buf []byte) (OpCode, []byte, error) {
	if cap(buf) < 9 {
		buf = make([]byte, 9)
	} else {
		buf = buf[:9]
	}
	_, err := io.ReadFull(r, buf)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to read record header: %w", err)
	}
	opcode := OpCode(buf[0])
	recordLen := binary.LittleEndian.Uint64(buf[1:])
	if uint64(cap(buf)) < recordLen {
		buf, err = makeSafe(recordLen)
		if err != nil {
			return 0, nil, fmt.Errorf("failed to allocate %d bytes for %s record: %w", recordLen, opcode, err)
		}
	} else {
		buf = buf[:recordLen]
	}
	_, err = io.ReadFull(r, buf)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to read record: %w", err)
	}
	return opcode, buf, nil
}

// NextInto yields the next message from the iterator, writing the result into the provided Message
// struct. The msg.Data buffer will be reused if it has enough capacity. If `msg` is nil, a new
// Message will be allocated.
func (it *indexedMessageIterator) NextInto(msg *Message) (*Schema, *Channel, *Message, error) {
	if msg == nil {
		msg = &Message{}
	}
	if !it.hasReadSummarySection {
		if err := it.parseSummarySection(); err != nil {
			return nil, nil, nil, err
		}
		// take care of the metadata here
		if it.metadataCallback != nil {
			if it.metadataNeedsScan() {
				if err := it.scanMetadataOffsets(); err != nil {
					return nil, nil, nil, fmt.Errorf("failed to scan for metadata: %w", err)
				}
			}
			for _, idx := range it.metadataIndexes {
				err := it.seekTo(idx.Offset)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("failed to seek to metadata: %w", err)
				}
				opcode, data, err := readRecord(it.rs, it.recordBuf)
				if cap(data) > cap(it.recordBuf) {
					it.recordBuf = data
				}
				if err != nil {
					return nil, nil, nil, fmt.Errorf("failed to read metadata record: %w", err)
				}
				if opcode != OpMetadata {
					return nil, nil, nil, fmt.Errorf("expected metadata record, found %v", data)
				}
				metadata, err := ParseMetadata(data)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("failed to parse metadata record: %w", err)
				}
				err = it.metadataCallback(metadata)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("metadata callback failed: %w", err)
				}
			}
		}
	}
	if !it.hasSelectedChunks {
		if err := it.selectChunks(); err != nil {
			return nil, nil, nil, err
		}
		it.hasSelectedChunks = true
	}
	for {
		// if there are no indexed messages to yield, load a chunk
		if it.curMessageIndex >= len(it.messageIndexes) {
			// if there are no more chunks, iteration ends
			if it.curChunkIndex >= len(it.chunkIndexes) {
				return nil, nil, nil, io.EOF
			}
			chunkIndex := it.chunkIndexes[it.curChunkIndex]
			if err := it.loadChunk(chunkIndex); err != nil {
				return nil, nil, nil, err
			}
			it.curChunkIndex++
			continue
		}
		// if there are more chunks left, check if the next one should be loaded before yielding another
		// message
		if it.curChunkIndex < len(it.chunkIndexes) {
			chunkIndex := it.chunkIndexes[it.curChunkIndex]
			messageIndex := it.messageIndexes[it.curMessageIndex]
			if (it.order == LogTimeOrder && chunkIndex.MessageStartTime < messageIndex.timestamp) ||
				(it.order == ReverseLogTimeOrder && chunkIndex.MessageEndTime > messageIndex.timestamp) {
				if err := it.loadChunk(chunkIndex); err != nil {
					return nil, nil, nil, err
				}
				it.curChunkIndex++
				continue
			}
		}
		// yield the next message
		messageIndex := it.messageIndexes[it.curMessageIndex]
		chunkSlot := &it.chunkSlots[messageIndex.chunkSlotIndex]
		messageDataStart, overflow := checkedAdd(messageIndex.offset, 1+8)
		if overflow {
			return nil, nil, nil, fmt.Errorf("message offset in chunk too close to uint64 max: %d", messageIndex.offset)
		}
		length := binary.LittleEndian.Uint64(chunkSlot.buf[messageIndex.offset+1:])
		messageDataEnd, overflow := checkedAdd(messageDataStart, length)
		if overflow {
			return nil, nil, nil, fmt.Errorf("message record length extends past uint64 range: %d", length)
		}
		messageData := chunkSlot.buf[messageDataStart:messageDataEnd]
		if err := msg.PopulateFrom(messageData, true); err != nil {
			return nil, nil, nil, err
		}
		chunkSlot.unreadMessages--
		it.curMessageIndex++
		channel := it.channels.Get(msg.ChannelID)
		if channel == nil {
			return nil, nil, nil, fmt.Errorf("message with unrecognized channel ID %d", msg.ChannelID)
		}
		if channel.SchemaID == 0 {
			return nil, channel, msg, nil
		}
		schema, err := it.findSchema(channel.SchemaID)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to find schema for channel %d: %w", channel.ID, err)
		}
		return schema, channel, msg, nil
	}
}

func (it *indexedMessageIterator) Next(buf []byte) (*Schema, *Channel, *Message, error) {
	msg := &Message{Data: buf}
	return it.NextInto(msg)
}

// returns the sum of two uint64s, with a boolean indicating if the sum overflowed.
func checkedAdd(a, b uint64) (uint64, bool) {
	res, carry := bits.Add64(a, b, 0)
	return res, carry != 0
}
