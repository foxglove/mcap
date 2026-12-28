package mcap

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/pierrec/lz4/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLexUnchunkedFile(t *testing.T) {
	file := file(
		header(),
		channelInfo(),
		message(),
		message(),
		attachment(),
		attachment(),
		channelInfo(),
		record(OpAttachmentIndex),
		footer(),
	)
	lexer, err := NewLexer(bytes.NewReader(file))
	require.NoError(t, err)
	expected := []TokenType{
		TokenHeader,
		TokenChannel,
		TokenMessage,
		TokenMessage,
		TokenChannel,
		TokenAttachmentIndex,
		TokenFooter,
	}
	for _, expectedTokenType := range expected {
		tokenType, _, err := lexer.Next(nil)
		require.NoError(t, err)
		assert.Equal(t, expectedTokenType, tokenType)
	}
}

func TestRejectsUnsupportedCompression(t *testing.T) {
	file := file(
		chunk(t, CompressionFormat("unknown"), true,
			chunk(t, CompressionZSTD, true, channelInfo(), message(), message())),
	)
	lexer, err := NewLexer(bytes.NewReader(file))
	require.NoError(t, err)
	_, _, err = lexer.Next(nil)
	assert.Equal(t, "unsupported compression: unknown", err.Error())
}

func TestRejectsTooLargeRecords(t *testing.T) {
	bigHeader := header()
	binary.LittleEndian.PutUint64(bigHeader[1:], 1000)
	file := file(bigHeader)
	lexer, err := NewLexer(bytes.NewReader(file), &LexerOptions{
		MaxRecordSize: 999,
	})
	require.NoError(t, err)
	_, _, err = lexer.Next(nil)
	require.ErrorIs(t, err, ErrRecordTooLarge)
}

func TestRejectsTooLargeChunks(t *testing.T) {
	bigChunk := chunk(t, CompressionZSTD, true, channelInfo(), message(), message())
	binary.LittleEndian.PutUint64(bigChunk[1+8+8+8:], 1000)
	file := file(header(), bigChunk, footer())
	lexer, err := NewLexer(bytes.NewReader(file), &LexerOptions{
		MaxDecompressedChunkSize: 999,
		ValidateChunkCRCs:        true,
	})
	require.NoError(t, err)
	_, _, err = lexer.Next(nil)
	require.NoError(t, err)
	_, _, err = lexer.Next(nil)
	require.ErrorIs(t, err, ErrChunkTooLarge)
}

func TestLargeChunksOKIfNotCheckingCRC(t *testing.T) {
	bigChunk := chunk(t, CompressionZSTD, true, channelInfo(), message(), message())
	binary.LittleEndian.PutUint64(bigChunk[1+8+8+8:], 1000)
	file := file(header(), bigChunk, footer())
	lexer, err := NewLexer(bytes.NewReader(file), &LexerOptions{
		MaxDecompressedChunkSize: 999,
	})
	require.NoError(t, err)
	_, _, err = lexer.Next(nil)
	require.NoError(t, err)
	_, _, err = lexer.Next(nil)
	require.NoError(t, err)
}

func TestRejectsNestedChunks(t *testing.T) {
	file := file(
		header(),
		chunk(t, CompressionZSTD, true, chunk(t, CompressionZSTD, true, channelInfo(), message(), message())),
		footer(),
	)
	lexer, err := NewLexer(bytes.NewReader(file))
	require.NoError(t, err)
	// header, then error
	tokenType, _, err := lexer.Next(nil)
	require.NoError(t, err)
	assert.Equal(t, TokenHeader, tokenType)
	_, _, err = lexer.Next(nil)
	require.ErrorIs(t, err, ErrNestedChunk)
}

func TestRejectsBadChunkLengths(t *testing.T) {
	const (
		recordLenOffset      = 1
		compressionLenOffset = 1 + 8 + 8 + 8 + 8 + 4
		// offset of the records length in a chunk with an empty compression string
		recordsLenOffset = compressionLenOffset + 4
	)
	cases := []struct {
		assertion string
		corrupt   func(chunk []byte)
		expected  string
	}{
		{
			"compression length just past the lexer's fixed buffer",
			func(chunk []byte) { binary.LittleEndian.PutUint32(chunk[compressionLenOffset:], 25) },
			"chunk compression length 25 exceeds remaining chunk bytes",
		},
		{
			"compression length that overflows uint32 when the records length is added",
			func(chunk []byte) { binary.LittleEndian.PutUint32(chunk[compressionLenOffset:], 0xFFFFFFFF) },
			"chunk compression length 4294967295 exceeds remaining chunk bytes",
		},
		{
			"compression name longer than any supported format",
			func(chunk []byte) {
				binary.LittleEndian.PutUint32(chunk[compressionLenOffset:], 25)
				binary.LittleEndian.PutUint64(chunk[recordLenOffset:], 1<<40)
			},
			"unsupported compression: name is 25 bytes long",
		},
		{
			"records length past the end of the record",
			func(chunk []byte) {
				recordsLen := binary.LittleEndian.Uint64(chunk[recordsLenOffset:])
				binary.LittleEndian.PutUint64(chunk[recordsLenOffset:], recordsLen+1)
			},
			"exceeds remaining chunk bytes",
		},
		{
			"record length shorter than the fixed fields",
			func(chunk []byte) { binary.LittleEndian.PutUint64(chunk[recordLenOffset:], 39) },
			"chunk record length 39 is shorter than the minimum of 40",
		},
	}
	for _, c := range cases {
		t.Run(c.assertion, func(t *testing.T) {
			badChunk := chunk(t, CompressionNone, true, channelInfo(), message())
			c.corrupt(badChunk)
			lexer, err := NewLexer(bytes.NewReader(file(header(), badChunk, footer())))
			require.NoError(t, err)
			tokenType, _, err := lexer.Next(nil)
			require.NoError(t, err)
			assert.Equal(t, TokenHeader, tokenType)
			_, _, err = lexer.Next(nil)
			require.ErrorContains(t, err, c.expected)
		})
	}
}

func TestSkipsBytesAfterChunkRecords(t *testing.T) {
	// The extra bytes form a valid record, which the lexer must not emit.
	padded := append(chunk(t, CompressionNone, true, channelInfo(), message()), message()...)
	binary.LittleEndian.PutUint64(padded[1:], uint64(len(padded)-9))
	input := file(header(), padded, footer())
	readers := map[string]io.Reader{
		"seekable":     bytes.NewReader(input),
		"not seekable": io.MultiReader(bytes.NewReader(input)),
	}
	for name, reader := range readers {
		t.Run(name, func(t *testing.T) {
			lexer, err := NewLexer(reader)
			require.NoError(t, err)
			var tokens []TokenType
			for {
				tokenType, _, err := lexer.Next(nil)
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				tokens = append(tokens, tokenType)
			}
			assert.Equal(t, []TokenType{TokenHeader, TokenChannel, TokenMessage, TokenFooter}, tokens)
		})
	}
}

func TestNewReaderBadMagic(t *testing.T) {
	cases := []struct {
		assertion string
		magic     []byte
	}{
		{
			"short magic",
			make([]byte, 4),
		},
		{
			"invalid magic",
			make([]byte, 20),
		},
	}
	for _, c := range cases {
		t.Run(c.assertion, func(t *testing.T) {
			_, err := NewLexer(bytes.NewReader(c.magic))
			require.ErrorIs(t, &ErrBadMagic{}, err)
		})
	}
}

type lzreader struct {
	*lz4.Reader
}

func (l lzreader) Reset(r io.Reader) error {
	l.Reader.Reset(r)
	return nil
}

func TestCustomDecompressor(t *testing.T) {
	buf := file(
		header(),
		chunk(t, CompressionLZ4, true, channelInfo(), message(), message()),
		chunk(t, CompressionLZ4, true, channelInfo(), message(), message()),
		attachment(), attachment(),
		footer(),
	)
	lzr := lz4.NewReader(nil)
	blockCount := 0
	require.NoError(t, lzr.Apply(lz4.OnBlockDoneOption(func(int) {
		blockCount++
	})))
	lexer, err := NewLexer(bytes.NewReader(buf), &LexerOptions{
		Decompressors: map[CompressionFormat]ResettableReader{
			CompressionLZ4: lzreader{lzr},
		},
	})
	require.NoError(t, err)
	expected := []TokenType{
		TokenHeader,
		TokenChannel,
		TokenMessage,
		TokenMessage,
		TokenChannel,
		TokenMessage,
		TokenMessage,
		TokenFooter,
	}
	for i, expectedTokenType := range expected {
		tokenType, _, err := lexer.Next(nil)
		require.NoError(t, err)
		assert.Equalf(t, expectedTokenType, tokenType, "mismatch element %d", i)
	}
	assert.Positive(t, blockCount)
}

func TestReturnsEOFOnSuccessiveCalls(t *testing.T) {
	lexer, err := NewLexer(bytes.NewReader(file(footer())))
	require.NoError(t, err)
	tokenType, _, err := lexer.Next(nil)
	require.NoError(t, err)
	require.Equal(t, TokenFooter, tokenType)
	_, _, err = lexer.Next(nil)
	require.ErrorIs(t, err, io.EOF)
	_, _, err = lexer.Next(nil)
	require.ErrorIs(t, err, io.EOF)
}

func TestEndOfInput(t *testing.T) {
	expectTokens := func(t *testing.T, lexer *Lexer, expected ...TokenType) {
		t.Helper()
		for _, want := range expected {
			tokenType, _, err := lexer.Next(nil)
			require.NoError(t, err)
			require.Equal(t, want, tokenType)
		}
	}
	t.Run("missing trailing magic after the footer", func(t *testing.T) {
		lexer, err := NewLexer(bytes.NewReader(flatten(Magic, header(), footer())))
		require.NoError(t, err)
		expectTokens(t, lexer, TokenHeader, TokenFooter)
		_, _, err = lexer.Next(nil)
		require.ErrorIs(t, err, &ErrBadMagic{})
		require.EqualError(t, err, "Missing magic at end of file")
	})
	t.Run("wrong trailing magic", func(t *testing.T) {
		lexer, err := NewLexer(bytes.NewReader(flatten(Magic, header(), footer(), []byte{1, 2, 3, 4, 5, 6, 7, 8})))
		require.NoError(t, err)
		expectTokens(t, lexer, TokenHeader, TokenFooter)
		_, _, err = lexer.Next(nil)
		require.ErrorIs(t, err, &ErrBadMagic{})
		require.EqualError(t, err, "Invalid magic at end of file, found: [1 2 3 4 5 6 7 8]")
	})
	t.Run("partial trailing magic", func(t *testing.T) {
		lexer, err := NewLexer(bytes.NewReader(flatten(Magic, header(), footer(), Magic[:3])))
		require.NoError(t, err)
		expectTokens(t, lexer, TokenHeader, TokenFooter)
		_, _, err = lexer.Next(nil)
		require.ErrorIs(t, err, &ErrBadMagic{})
		require.EqualError(t, err, "Invalid magic at end of file, found: [137 77 67]")
	})
	t.Run("ends at a record boundary before the footer", func(t *testing.T) {
		lexer, err := NewLexer(bytes.NewReader(flatten(Magic, header())))
		require.NoError(t, err)
		expectTokens(t, lexer, TokenHeader)
		_, _, err = lexer.Next(nil)
		require.ErrorIs(t, err, ErrTruncatedFile)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.NotErrorIs(t, err, io.EOF)
	})
	t.Run("trailing magic without a footer", func(t *testing.T) {
		lexer, err := NewLexer(bytes.NewReader(flatten(Magic, header(), Magic)))
		require.NoError(t, err)
		expectTokens(t, lexer, TokenHeader)
		_, _, err = lexer.Next(nil)
		require.ErrorIs(t, err, ErrTruncatedFile)
	})
	t.Run("skip magic accepts trailing magic without a footer", func(t *testing.T) {
		lexer, err := NewLexer(bytes.NewReader(flatten(header(), Magic)), &LexerOptions{SkipMagic: true})
		require.NoError(t, err)
		expectTokens(t, lexer, TokenHeader)
		_, _, err = lexer.Next(nil)
		require.ErrorIs(t, err, io.EOF)
	})
	t.Run("ends inside a record", func(t *testing.T) {
		lexer, err := NewLexer(bytes.NewReader(flatten(Magic, header(), []byte{byte(OpMessage), 1, 2})))
		require.NoError(t, err)
		expectTokens(t, lexer, TokenHeader)
		_, _, err = lexer.Next(nil)
		var truncated *ErrTruncatedRecord
		require.ErrorAs(t, err, &truncated)
	})
	t.Run("ends after a record header with none of its payload", func(t *testing.T) {
		lexer, err := NewLexer(bytes.NewReader(flatten(Magic, header(), []byte{byte(OpMessage), 5, 0, 0, 0, 0, 0, 0, 0})))
		require.NoError(t, err)
		expectTokens(t, lexer, TokenHeader)
		_, _, err = lexer.Next(nil)
		var truncated *ErrTruncatedRecord
		require.ErrorAs(t, err, &truncated)
		require.EqualError(t, err,
			"MCAP truncated in message (0x5) record content with expected length 5, data ended after 0 bytes")
		require.NotErrorIs(t, err, io.EOF)
	})
	t.Run("ends after a chunk record header with none of its payload", func(t *testing.T) {
		lexer, err := NewLexer(bytes.NewReader(flatten(Magic, header(), []byte{byte(OpChunk), 40, 0, 0, 0, 0, 0, 0, 0})))
		require.NoError(t, err)
		expectTokens(t, lexer, TokenHeader)
		_, _, err = lexer.Next(nil)
		var truncated *ErrTruncatedRecord
		require.ErrorAs(t, err, &truncated)
		require.NotErrorIs(t, err, io.EOF)
	})
	t.Run("bytes after the trailing magic", func(t *testing.T) {
		lexer, err := NewLexer(bytes.NewReader(flatten(Magic, header(), footer(), Magic, []byte{'\n'})))
		require.NoError(t, err)
		expectTokens(t, lexer, TokenHeader, TokenFooter)
		_, _, err = lexer.Next(nil)
		require.ErrorIs(t, err, ErrBytesAfterMagic)
	})
	t.Run("a second file after the trailing magic", func(t *testing.T) {
		single := flatten(Magic, header(), footer(), Magic)
		lexer, err := NewLexer(bytes.NewReader(flatten(single, single)))
		require.NoError(t, err)
		expectTokens(t, lexer, TokenHeader, TokenFooter)
		_, _, err = lexer.Next(nil)
		require.ErrorIs(t, err, ErrBytesAfterMagic)
	})
	t.Run("partial record header at the end of a chunk", func(t *testing.T) {
		for _, compression := range []CompressionFormat{CompressionNone, CompressionLZ4, CompressionZSTD} {
			t.Run(string(compression), func(t *testing.T) {
				badChunk := chunk(t, compression, false, channelInfo(), message(), []byte{byte(OpMessage), 1, 2})
				lexer, err := NewLexer(bytes.NewReader(file(header(), badChunk, footer())))
				require.NoError(t, err)
				expectTokens(t, lexer, TokenHeader, TokenChannel, TokenMessage)
				_, _, err = lexer.Next(nil)
				var truncated *ErrTruncatedRecord
				require.ErrorAs(t, err, &truncated)
				require.EqualError(t, err, "MCAP truncated in record length field after message opcode (5), received 3 bytes")
			})
		}
	})
	t.Run("skip magic accepts input without trailing magic", func(t *testing.T) {
		lexer, err := NewLexer(bytes.NewReader(flatten(header(), footer())), &LexerOptions{SkipMagic: true})
		require.NoError(t, err)
		expectTokens(t, lexer, TokenHeader, TokenFooter)
		_, _, err = lexer.Next(nil)
		require.ErrorIs(t, err, io.EOF)
		_, _, err = lexer.Next(nil)
		require.ErrorIs(t, err, io.EOF)
	})
}

func TestLexChunkedFile(t *testing.T) {
	for _, validateCRC := range []bool{
		true,
		false,
	} {
		t.Run(fmt.Sprintf("crc validation %v", validateCRC), func(t *testing.T) {
			for _, compression := range []CompressionFormat{
				CompressionZSTD,
				CompressionLZ4,
				CompressionNone,
			} {
				t.Run(fmt.Sprintf("chunked %s", compression), func(t *testing.T) {
					file := file(
						header(),
						chunk(t, compression, true, channelInfo(), message(), message()),
						chunk(t, compression, true, channelInfo(), message(), message()),
						attachment(), attachment(),
						footer(),
					)
					lexer, err := NewLexer(bytes.NewReader(file), &LexerOptions{
						ValidateChunkCRCs: validateCRC,
					})
					require.NoError(t, err)
					expected := []TokenType{
						TokenHeader,
						TokenChannel,
						TokenMessage,
						TokenMessage,
						TokenChannel,
						TokenMessage,
						TokenMessage,
						TokenFooter,
					}
					for i, expectedTokenType := range expected {
						tokenType, _, err := lexer.Next(nil)
						require.NoError(t, err)
						assert.Equalf(t, expectedTokenType, tokenType,
							"expected %s but got %s at index %d", expectedTokenType, tokenType, i)
					}

					// now we are eof
					_, _, err = lexer.Next(nil)
					require.ErrorIs(t, err, io.EOF)
				})
			}
		})
	}
}

func TestSkipsUnknownOpcodes(t *testing.T) {
	unrecognized := make([]byte, 9)
	unrecognized[0] = 0x99 // zero-length unknown record
	file := file(
		header(),
		unrecognized,
		message(),
	)
	lexer, err := NewLexer(bytes.NewReader(file))
	require.NoError(t, err)
	expected := []TokenType{TokenHeader, TokenMessage}
	for i, expectedTokenType := range expected {
		tokenType, _, err := lexer.Next(nil)
		require.NoError(t, err)
		assert.Equalf(t, expectedTokenType, tokenType, "mismatch element %d", i)
	}
}

func TestChunkCRCValidation(t *testing.T) {
	t.Run("validates valid file", func(t *testing.T) {
		file := file(
			header(),
			chunk(t, CompressionZSTD, true, channelInfo(), message(), message()),
			chunk(t, CompressionZSTD, true, channelInfo(), message(), message()),
			attachment(), attachment(),
			footer(),
		)
		lexer, err := NewLexer(bytes.NewReader(file), &LexerOptions{
			ValidateChunkCRCs: true,
		})
		require.NoError(t, err)
		expected := []TokenType{
			TokenHeader,
			TokenChannel,
			TokenMessage,
			TokenMessage,
			TokenChannel,
			TokenMessage,
			TokenMessage,
			TokenFooter,
		}
		for i, expectedTokenType := range expected {
			tokenType, _, err := lexer.Next(nil)
			require.NoError(t, err)
			assert.Equalf(t, expectedTokenType, tokenType, "mismatch element %d", i)
		}
	})
	t.Run("validates file with zero'd CRCs", func(t *testing.T) {
		file := file(
			header(),
			chunk(t, CompressionZSTD, false, channelInfo(), message(), message()),
			chunk(t, CompressionZSTD, false, channelInfo(), message(), message()),
			attachment(), attachment(),
			footer(),
		)
		lexer, err := NewLexer(bytes.NewReader(file), &LexerOptions{
			ValidateChunkCRCs: true,
		})
		require.NoError(t, err)
		expected := []TokenType{
			TokenHeader,
			TokenChannel,
			TokenMessage,
			TokenMessage,
			TokenChannel,
			TokenMessage,
			TokenMessage,
			TokenFooter,
		}
		for i, expectedTokenType := range expected {
			tokenType, _, err := lexer.Next(nil)
			require.NoError(t, err)
			assert.Equalf(t, expectedTokenType, tokenType, "mismatch element %d", i)
		}
	})
	t.Run("validation fails on corrupted file", func(t *testing.T) {
		badchunk := chunk(t, CompressionZSTD, true, channelInfo(), message(), message())

		// chunk must be corrupted at a deep enough offset to hit the compressed data section
		require.NotEqual(t, 0x00, badchunk[35])
		badchunk[35] = 0x00
		file := file(
			header(),
			chunk(t, CompressionZSTD, true, channelInfo(), message(), message()),
			badchunk,
			attachment(), attachment(),
			footer(),
		)
		lexer, err := NewLexer(bytes.NewReader(file), &LexerOptions{
			ValidateChunkCRCs: true,
		})
		require.NoError(t, err)
		expected := []TokenType{
			TokenHeader,
			TokenChannel,
			TokenMessage,
			TokenMessage,
		}
		for i, expectedTokenType := range expected {
			tokenType, _, err := lexer.Next(nil)
			require.NoError(t, err)
			assert.Equalf(t, expectedTokenType, tokenType, "mismatch element %d", i)
		}
		_, _, err = lexer.Next(nil)
		require.Error(t, err)
		assert.ErrorContains(t, err, "invalid chunk CRC")
	})
}

func TestAttachmentHandling(t *testing.T) {
	cases := []struct {
		assertion      string
		attachmentData []byte
		attachment     *Attachment
	}{
		{
			"empty attachment",
			[]byte{},
			&Attachment{
				LogTime:    0,
				CreateTime: 0,
				Name:       "empty",
				MediaType:  "mediaType",
				DataSize:   0,
			},
		},
		{
			"nonempty attachment",
			[]byte{0x01, 0x02, 0x03, 0x04},
			&Attachment{
				LogTime:    0,
				CreateTime: 0,
				Name:       "nonempty",
				MediaType:  "media",
				DataSize:   4,
			},
		},
	}
	for _, c := range cases {
		t.Run(c.assertion, func(t *testing.T) {
			c.attachment.Data = bytes.NewReader(c.attachmentData)
			file := &bytes.Buffer{}
			writer, err := NewWriter(file, &WriterOptions{})
			require.NoError(t, err)
			require.NoError(t, writer.WriteHeader(&Header{
				Profile: "",
				Library: "",
			}))
			require.NoError(t, writer.WriteAttachment(c.attachment))
			require.NoError(t, writer.Close())

			var called bool
			lexer, err := NewLexer(file, &LexerOptions{
				ComputeAttachmentCRCs: true,
				AttachmentCallback: func(ar *AttachmentReader) error {
					assert.Equal(t, c.attachment.LogTime, ar.LogTime)
					assert.Equal(t, c.attachment.CreateTime, ar.CreateTime)
					assert.Equal(t, c.attachment.Name, ar.Name)
					assert.Equal(t, c.attachment.MediaType, ar.MediaType)
					data, err := io.ReadAll(ar.Data())
					require.NoError(t, err)
					assert.Equal(t, c.attachmentData, data)
					computedCRC, err := ar.ComputedCRC()
					require.NoError(t, err)
					parsedCRC, err := ar.ParsedCRC()
					require.NoError(t, err)
					assert.Equal(t, computedCRC, parsedCRC)
					called = true
					return nil
				},
			})

			for !errors.Is(err, io.EOF) {
				_, _, err = lexer.Next(nil)
				if !errors.Is(err, io.EOF) {
					require.NoError(t, err)
				}
			}
			assert.True(t, called)
		})
	}
}

func TestChunkEmission(t *testing.T) {
	for _, validateCRC := range []bool{
		true,
		false,
	} {
		t.Run(fmt.Sprintf("crc validation %v", validateCRC), func(t *testing.T) {
			for _, compression := range []CompressionFormat{
				CompressionLZ4,
				CompressionZSTD,
				CompressionNone,
			} {
				t.Run(fmt.Sprintf("chunked %s", compression), func(t *testing.T) {
					file := file(
						header(),
						chunk(t, compression, true, channelInfo(), message(), message()),
						chunk(t, compression, true, channelInfo(), message(), message()),
						attachment(), attachment(),
						footer(),
					)
					lexer, err := NewLexer(bytes.NewReader(file), &LexerOptions{
						ValidateChunkCRCs: validateCRC,
						EmitChunks:        true,
					})
					require.NoError(t, err)
					expected := []TokenType{
						TokenHeader,
						TokenChunk,
						TokenChunk,
						TokenFooter,
					}
					for i, expectedTokenType := range expected {
						tokenType, _, err := lexer.Next(nil)
						require.NoError(t, err)
						assert.Equalf(t, expectedTokenType, tokenType, "mismatch element %d", i)
					}
					_, _, err = lexer.Next(nil)
					require.ErrorIs(t, err, io.EOF)
				})
			}
		})
	}
}

func BenchmarkLexer(b *testing.B) {
	cases := []struct {
		assertion string
		inputfile string
	}{
		{
			"demo.bag",
			"../../testdata/mcap/demo.mcap",
		},
		// {
		// 	"cal_loop.bag",
		// 	"../../testdata/cal_loop.mcap",
		// },
		// {
		// 	"turtlebot.bag",
		// 	"../../testdata/turtlebot3-burger-2021-04-22-15-35-44.mcap",
		// },
	}
	for _, c := range cases {
		input, err := os.ReadFile(c.inputfile)
		require.NoError(b, err)
		reader := &bytes.Reader{}
		msg := make([]byte, 3*1024*1024)
		for _, validateCRC := range []bool{true, false} {
			b.ResetTimer()
			b.Run(fmt.Sprintf("%s - crc validation %v", c.assertion, validateCRC), func(b *testing.B) {
				for n := 0; n < b.N; n++ {
					t0 := time.Now()
					var tokens, bytecount int64
					reader.Reset(input)
					lexer, err := NewLexer(reader, &LexerOptions{
						ValidateChunkCRCs: validateCRC,
					})
					require.NoError(b, err)
					for {
						_, record, err := lexer.Next(msg)
						if errors.Is(err, io.EOF) {
							break
						}
						tokens++
						bytecount += int64(len(record))
					}
					elapsed := time.Since(t0)
					mbRead := bytecount / (1024 * 1024)
					b.ReportMetric(float64(mbRead)/elapsed.Seconds(), "MB/sec")
					b.ReportMetric(float64(tokens)/elapsed.Seconds(), "tokens/sec")
					b.ReportMetric(float64(elapsed.Nanoseconds())/float64(tokens), "ns/token")
				}
			})
		}
	}
}

func TestBadMagic(t *testing.T) {
	t.Run("demonstrate usage of is", func(t *testing.T) {
		err := &ErrBadMagic{
			location: magicLocationStart,
			actual:   []byte{0x00, 0x01, 0x02, 0x03},
		}
		require.ErrorIs(t, err, &ErrBadMagic{})
	})
	t.Run("example of formatting", func(t *testing.T) {
		err := &ErrBadMagic{
			location: magicLocationStart,
			actual:   []byte{0x00, 0x01, 0x02, 0x03},
		}
		require.Equal(t, "Invalid magic at start of file, found: [0 1 2 3]", err.Error())
	})
}

type passthroughResettableReader struct {
	r io.Reader
}

func (p *passthroughResettableReader) Read(buf []byte) (int, error) {
	return p.r.Read(buf)
}

func (p *passthroughResettableReader) Reset(r io.Reader) error {
	p.r = r
	return nil
}

func TestRejectsChunkUncompressedSizeMismatch(t *testing.T) {
	const uncompressedSizeOffset = 1 + 8 + 8 + 8
	compressions := []struct {
		name   string
		format CompressionFormat
		custom bool
	}{
		{name: "none", format: CompressionNone},
		{name: "zstd", format: CompressionZSTD},
		{name: "lz4", format: CompressionLZ4},
		{name: "custom", format: CompressionFormat("custom"), custom: true},
	}
	mismatches := []struct {
		name   string
		adjust func(actual uint64) uint64
	}{
		{name: "declared_larger_than_actual", adjust: func(actual uint64) uint64 { return actual + 16 }},
		{name: "declared_one_byte_smaller", adjust: func(actual uint64) uint64 { return actual - 1 }},
		{name: "declared_smaller_than_actual", adjust: func(actual uint64) uint64 { return actual - 16 }},
		{name: "declared_zero_for_nonempty_chunk", adjust: func(uint64) uint64 { return 0 }},
	}
	for _, comp := range compressions {
		for _, validateCRC := range []bool{false, true} {
			for _, tc := range mismatches {
				name := fmt.Sprintf("%s/crc=%t/%s", comp.name, validateCRC, tc.name)
				t.Run(name, func(t *testing.T) {
					c := chunk(t, comp.format, validateCRC, channelInfo(), message(), message())
					actual := binary.LittleEndian.Uint64(c[uncompressedSizeOffset:])
					binary.LittleEndian.PutUint64(c[uncompressedSizeOffset:], tc.adjust(actual))

					opts := &LexerOptions{ValidateChunkCRCs: validateCRC}
					if comp.custom {
						opts.Decompressors = map[CompressionFormat]ResettableReader{
							comp.format: &passthroughResettableReader{},
						}
					}
					lexer, err := NewLexer(bytes.NewReader(file(header(), c, footer())), opts)
					require.NoError(t, err)

					var lexErr error
					for {
						_, _, err := lexer.Next(nil)
						if err != nil {
							lexErr = err
							break
						}
					}
					require.Error(t, lexErr)
					assert.NotErrorIs(t, lexErr, io.EOF)
				})
			}

			t.Run(fmt.Sprintf("%s/crc=%t/empty_chunk_valid_and_mismatch", comp.name, validateCRC), func(t *testing.T) {
				// Valid empty chunk (0 declared, 0 actual) should succeed.
				emptyChunk := chunk(t, comp.format, validateCRC)
				opts := &LexerOptions{ValidateChunkCRCs: validateCRC}
				if comp.custom {
					opts.Decompressors = map[CompressionFormat]ResettableReader{
						comp.format: &passthroughResettableReader{},
					}
				}
				lexer, err := NewLexer(bytes.NewReader(file(header(), emptyChunk, footer())), opts)
				require.NoError(t, err)
				tok, _, err := lexer.Next(nil)
				require.NoError(t, err)
				assert.Equal(t, TokenHeader, tok)
				tok, _, err = lexer.Next(nil)
				require.NoError(t, err)
				assert.Equal(t, TokenFooter, tok)
				_, _, err = lexer.Next(nil)
				require.ErrorIs(t, err, io.EOF)

				// Empty chunk declaring non-zero uncompressed size must be rejected.
				badEmpty := append([]byte(nil), emptyChunk...)
				binary.LittleEndian.PutUint64(badEmpty[uncompressedSizeOffset:], 16)
				lexer, err = NewLexer(bytes.NewReader(file(header(), badEmpty, footer())), opts)
				require.NoError(t, err)
				_, _, err = lexer.Next(nil)
				require.NoError(t, err)
				_, _, err = lexer.Next(nil)
				require.Error(t, err)
				assert.NotErrorIs(t, err, io.EOF)
			})
		}
	}
}
