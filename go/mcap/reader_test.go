package mcap

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIndexedReaderBreaksTiesOnChunkOffset(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{
		Chunked:   true,
		ChunkSize: 10000,
	})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteSchema(&Schema{
		ID:       1,
		Name:     "",
		Encoding: "",
		Data:     []byte{},
	}))
	require.NoError(t, writer.WriteChannel(&Channel{
		ID:              0,
		SchemaID:        0,
		Topic:           "/foo",
		MessageEncoding: "",
		Metadata: map[string]string{
			"": "",
		},
	}))
	require.NoError(t, writer.WriteChannel(&Channel{
		ID:              1,
		SchemaID:        0,
		Topic:           "/bar",
		MessageEncoding: "",
		Metadata: map[string]string{
			"": "",
		},
	}))
	require.NoError(t, writer.WriteMessage(&Message{
		ChannelID:   0,
		Sequence:    0,
		LogTime:     0,
		PublishTime: 0,
		Data:        []byte{'h', 'e', 'l', 'l', 'o'},
	}))
	require.NoError(t, writer.WriteMessage(&Message{
		ChannelID:   1,
		Sequence:    0,
		LogTime:     0,
		PublishTime: 0,
		Data:        []byte{'g', 'o', 'o', 'd', 'b', 'y', 'e'},
	}))
	writer.Close()

	reader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)

	it, err := reader.Messages(UsingIndex(true))
	require.NoError(t, err)
	expectedTopics := []string{"/foo", "/bar"}
	for i := 0; i < 2; i++ {
		_, channel, _, err := it.Next(nil)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		assert.Equal(t, expectedTopics[i], channel.Topic)
	}
}
func TestReaderFallsBackToLinearScan(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{
		Chunked: false,
	})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteSchema(&Schema{
		ID:       1,
		Name:     "",
		Encoding: "",
		Data:     []byte{},
	}))
	require.NoError(t, writer.WriteChannel(&Channel{
		ID:              0,
		SchemaID:        1,
		Topic:           "/foo",
		MessageEncoding: "",
		Metadata: map[string]string{
			"": "",
		},
	}))
	require.NoError(t, writer.WriteMessage(&Message{
		ChannelID:   0,
		Sequence:    0,
		LogTime:     0,
		PublishTime: 0,
		Data:        []byte("hello"),
	}))
	require.NoError(t, writer.WriteMessage(&Message{
		ChannelID:   0,
		Sequence:    1,
		LogTime:     1,
		PublishTime: 1,
		Data:        []byte("goodbye"),
	}))
	writer.Close()

	reader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)

	it, err := reader.Messages(UsingIndex(true))
	messageContents := []string{"hello", "goodbye"}
	require.NoError(t, err)
	for _, content := range messageContents {
		_, _, msg, err := it.Next(nil)
		require.NoError(t, err)
		assert.Equal(t, content, string(msg.Data))
	}
}

// fileWithLogTimes writes an MCAP with one message for each of the given log times.
func fileWithLogTimes(t *testing.T, opts *WriterOptions, logTimes []uint64, data []byte) []byte {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, opts)
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteSchema(&Schema{ID: 1}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1, SchemaID: 1, Topic: "/foo"}))
	for _, logTime := range logTimes {
		require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1, LogTime: logTime, Data: data}))
	}
	require.NoError(t, writer.Close())
	return buf.Bytes()
}

// readLogTimes calls Messages and returns the log times of up to limit messages.
func readLogTimes(t *testing.T, reader *Reader, useIndex bool, limit int) []uint64 {
	it, err := reader.Messages(UsingIndex(useIndex))
	require.NoError(t, err)
	logTimes := []uint64{}
	for len(logTimes) < limit {
		_, _, msg, err := it.NextInto(nil)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		logTimes = append(logTimes, msg.LogTime)
	}
	return logTimes
}

func TestMessagesStartsFromFirstMessage(t *testing.T) {
	files := []struct {
		name string
		opts *WriterOptions
	}{
		{"unchunked", &WriterOptions{}},
		{"no chunk indexes", &WriterOptions{Chunked: true, SkipChunkIndex: true, Compression: CompressionZSTD}},
		{"chunk indexes", &WriterOptions{Chunked: true, Compression: CompressionZSTD}},
	}
	earlierUses := []struct {
		name string
		use  func(t *testing.T, reader *Reader)
	}{
		{"Info", func(t *testing.T, reader *Reader) {
			_, err := reader.Info()
			require.NoError(t, err)
		}},
		{"full read", func(t *testing.T, reader *Reader) {
			readLogTimes(t, reader, false, math.MaxInt)
		}},
		{"partial read", func(t *testing.T, reader *Reader) {
			readLogTimes(t, reader, false, 1)
		}},
	}
	expected := []uint64{0, 1, 2}
	for _, file := range files {
		data := fileWithLogTimes(t, file.opts, expected, []byte("hello"))
		for _, earlier := range earlierUses {
			for _, useIndex := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s after %s with index %v", file.name, earlier.name, useIndex), func(t *testing.T) {
					reader, err := NewReader(bytes.NewReader(data))
					require.NoError(t, err)
					defer reader.Close()
					earlier.use(t, reader)
					assert.Equal(t, expected, readLogTimes(t, reader, useIndex, math.MaxInt))
					assert.Equal(t, expected, readLogTimes(t, reader, useIndex, math.MaxInt))
				})
			}
		}
	}
}

type slowReader struct {
	*bytes.Reader
}

func (r slowReader) Read(p []byte) (int, error) {
	time.Sleep(time.Millisecond)
	return r.Reader.Read(p)
}

func TestReaderStopsZSTDReadAhead(t *testing.T) {
	// The chunk has to be larger than what the decoder reads ahead, and the input slow enough that
	// it is still reading when the reader is used again.
	data := make([]byte, 128*1024)
	_, err := rand.Read(data)
	require.NoError(t, err)
	expected := []uint64{0, 1, 2, 3, 4, 5, 6, 7}
	file := fileWithLogTimes(t, &WriterOptions{
		Chunked:     true,
		ChunkSize:   4 * 1024 * 1024,
		Compression: CompressionZSTD,
	}, expected, data)
	for _, useIndex := range []bool{true, false} {
		t.Run(fmt.Sprintf("with index %v", useIndex), func(t *testing.T) {
			reader, err := NewReader(slowReader{bytes.NewReader(file)})
			require.NoError(t, err)
			defer reader.Close()
			// Once cached, Info does not stop the read-ahead itself.
			_, err = reader.Info()
			require.NoError(t, err)
			assert.Equal(t, expected[:1], readLogTimes(t, reader, false, 1))
			assert.Equal(t, expected, readLogTimes(t, reader, useIndex, math.MaxInt))
		})
	}
	t.Run("Info", func(t *testing.T) {
		reader, err := NewReader(slowReader{bytes.NewReader(file)})
		require.NoError(t, err)
		defer reader.Close()
		assert.Equal(t, expected[:1], readLogTimes(t, reader, false, 1))
		info, err := reader.Info()
		require.NoError(t, err)
		assert.Equal(t, uint64(len(expected)), info.Statistics.MessageCount)
	})
}

func TestReadingFromPipe(t *testing.T) {
	// A pipe's *os.File is an io.ReadSeeker, but its Seek always fails.
	pipeReader, pipeWriter, err := os.Pipe()
	require.NoError(t, err)
	defer pipeReader.Close()
	// Each message gets its own chunk, so the lexer has to find the next chunk after Info fails.
	writer, err := NewWriter(pipeWriter, &WriterOptions{Chunked: true, ChunkSize: 1, Compression: CompressionZSTD})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteSchema(&Schema{ID: 1}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1, SchemaID: 1, Topic: "/foo"}))
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1, Data: []byte("hello")}))
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1, Data: []byte("world")}))
	require.NoError(t, writer.Close())
	require.NoError(t, pipeWriter.Close())

	reader, err := NewReader(pipeReader)
	require.NoError(t, err)
	_, err = reader.Messages()
	require.Error(t, err)
	it, err := reader.Messages(UsingIndex(false))
	require.NoError(t, err)
	_, _, msg, err := it.NextInto(nil)
	require.NoError(t, err)
	assert.Equal(t, "hello", string(msg.Data))
	// Info needs to seek, so it fails, and must not disturb the read.
	_, err = reader.Info()
	require.Error(t, err)
	_, _, msg, err = it.NextInto(nil)
	require.NoError(t, err)
	assert.Equal(t, "world", string(msg.Data))
	_, _, _, err = it.NextInto(nil)
	require.ErrorIs(t, err, io.EOF)
}

func TestReaderRequiresIndexForNonFileOrderReads(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{
		Chunked: false,
	})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteChannel(&Channel{
		ID:              0,
		SchemaID:        0,
		Topic:           "/foo",
		MessageEncoding: "",
		Metadata: map[string]string{
			"": "",
		},
	}))
	require.NoError(t, writer.WriteMessage(&Message{
		ChannelID:   0,
		Sequence:    0,
		LogTime:     0,
		PublishTime: 0,
		Data:        []byte("hello"),
	}))
	writer.Close()

	reader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)

	_, err = reader.Messages(UsingIndex(true), InOrder(LogTimeOrder))
	require.Error(t, err, "no index available, only file-order reads are supported")
}

func TestReadPrefixedBytes(t *testing.T) {
	cases := []struct {
		assertion      string
		data           []byte
		expectedBytes  []byte
		expectedOffset int
		expectedError  error
	}{
		{
			"short length",
			make([]byte, 3),
			nil,
			0,
			io.ErrShortBuffer,
		},
		{
			"short content",
			[]byte{0x01, 0x00, 0x00, 0x00},
			nil,
			0,
			io.ErrShortBuffer,
		},
		{
			"good bytes",
			[]byte{0x05, 0x00, 0x00, 0x00, 'H', 'e', 'l', 'l', 'o'},
			[]byte{'H', 'e', 'l', 'l', 'o'},
			9,
			nil,
		},
	}
	for _, c := range cases {
		t.Run(c.assertion, func(t *testing.T) {
			s, off, err := getPrefixedBytes(c.data, 0)
			require.ErrorIs(t, c.expectedError, err)
			assert.Equal(t, c.expectedBytes, s)
			assert.Equal(t, c.expectedOffset, off)
		})
	}
}

func TestReadPrefixedMap(t *testing.T) {
	cases := []struct {
		assertion string
		input     []byte
		output    map[string]string
		newOffset int
		err       error
	}{
		{
			"short length",
			[]byte{},
			nil,
			0,
			io.ErrShortBuffer,
		},
		{
			"short key",
			flatten(
				encodedUint32(16),
				encodedUint32(4),
				[]byte("foo"),
			),
			nil,
			0,
			io.ErrShortBuffer,
		},
		{
			"short value",
			flatten(
				encodedUint32(16),
				prefixedString("food"),
				encodedUint32(4),
				[]byte("foo"),
			),
			nil,
			0,
			io.ErrShortBuffer,
		},
		{
			"valid map",
			flatten(
				encodedUint32(14),
				prefixedString("foo"),
				prefixedString("bar"),
			),
			map[string]string{
				"foo": "bar",
			},
			18,
			nil,
		},
	}
	for _, c := range cases {
		t.Run(c.assertion, func(t *testing.T) {
			output, offset, err := getPrefixedMap(c.input, 0)
			require.ErrorIs(t, err, c.err)
			assert.Equal(t, offset, c.newOffset)
			assert.Equal(t, output, c.output)
		})
	}
}

func TestReadPrefixedString(t *testing.T) {
	cases := []struct {
		assertion      string
		data           []byte
		expectedString string
		expectedOffset int
		expectedError  error
	}{
		{
			"short length",
			make([]byte, 3),
			"",
			0,
			io.ErrShortBuffer,
		},
		{
			"short content",
			[]byte{0x01, 0x00, 0x00, 0x00},
			"",
			0,
			io.ErrShortBuffer,
		},
		{
			"good string",
			[]byte{0x05, 0x00, 0x00, 0x00, 0x48, 0x65, 0x6c, 0x6c, 0x6f},
			"Hello",
			9,
			nil,
		},
	}
	for _, c := range cases {
		t.Run(c.assertion, func(t *testing.T) {
			s, off, err := getPrefixedString(c.data, 0)
			require.ErrorIs(t, c.expectedError, err)
			assert.Equal(t, c.expectedString, s)
			assert.Equal(t, c.expectedOffset, off)
		})
	}
}

func TestMessageReading(t *testing.T) {
	for _, compression := range []CompressionFormat{
		CompressionNone,
		CompressionZSTD,
		CompressionLZ4,
	} {
		t.Run(fmt.Sprintf("writer compression %s", compression), func(t *testing.T) {
			for _, useIndex := range []bool{
				true,
				false,
			} {
				t.Run(fmt.Sprintf("indexed reading %v", useIndex), func(t *testing.T) {
					buf := &bytes.Buffer{}
					w, err := NewWriter(buf, &WriterOptions{
						Chunked:     true,
						Compression: compression,
					})
					require.NoError(t, err)
					err = w.WriteHeader(&Header{
						Profile: "ros1",
					})
					require.NoError(t, err)
					require.NoError(t, w.WriteSchema(&Schema{
						ID:       1,
						Name:     "foo",
						Encoding: "msg",
						Data:     []byte{},
					}))
					require.NoError(t, w.WriteChannel(&Channel{
						ID:              0,
						Topic:           "/test1",
						SchemaID:        1,
						MessageEncoding: "ros1",
					}))
					require.NoError(t, w.WriteChannel(&Channel{
						ID:              1,
						Topic:           "/test2",
						MessageEncoding: "ros1",
						SchemaID:        1,
					}))
					for i := 0; i < 1000; i++ {
						err := w.WriteMessage(&Message{
							ChannelID:   uint16(i % 2),
							Sequence:    0,
							LogTime:     uint64(i),
							PublishTime: uint64(i),
							Data:        []byte{1, 2, 3, 4},
						})
						require.NoError(t, err)
					}
					w.Close()
					t.Run("read all messages", func(t *testing.T) {
						reader := bytes.NewReader(buf.Bytes())
						r, err := NewReader(reader)
						require.NoError(t, err)
						it, err := r.Messages(UsingIndex(useIndex))
						require.NoError(t, err)
						c := 0
						for {
							schema, channel, message, err := it.Next(nil)
							if errors.Is(err, io.EOF) {
								break
							}
							require.NoError(t, err)
							require.NotNil(t, channel)
							require.NotNil(t, message)
							assert.Equal(t, message.ChannelID, channel.ID)
							require.NotNil(t, schema)
							assert.Equal(t, schema.ID, channel.SchemaID)
							c++
						}
						assert.Equal(t, 1000, c)
					})
					t.Run("read messages on one topic", func(t *testing.T) {
						reader := bytes.NewReader(buf.Bytes())
						r, err := NewReader(reader)
						require.NoError(t, err)
						it, err := r.Messages(
							WithTopics([]string{"/test1"}),
							UsingIndex(useIndex),
						)
						require.NoError(t, err)
						c := 0
						for {
							schema, channel, message, err := it.Next(nil)
							if errors.Is(err, io.EOF) {
								break
							}
							require.NoError(t, err)
							require.NotNil(t, channel)
							require.NotNil(t, message)
							require.NotNil(t, schema)
							assert.Equal(t, message.ChannelID, channel.ID)
							assert.Equal(t, schema.ID, channel.SchemaID)
							c++
						}
						assert.Equal(t, 500, c)
					})
					t.Run("read messages on multiple topics", func(t *testing.T) {
						reader := bytes.NewReader(buf.Bytes())
						r, err := NewReader(reader)
						require.NoError(t, err)
						it, err := r.Messages(
							WithTopics([]string{"/test1", "/test2"}),
							UsingIndex(useIndex),
						)
						require.NoError(t, err)
						c := 0
						for {
							schema, channel, message, err := it.Next(nil)
							if errors.Is(err, io.EOF) {
								break
							}
							require.NoError(t, err)
							require.NotNil(t, channel)
							require.NotNil(t, message)
							require.NotNil(t, schema)
							assert.Equal(t, message.ChannelID, channel.ID)
							assert.Equal(t, channel.SchemaID, schema.ID)
							c++
						}
						assert.Equal(t, 1000, c)
					})
					t.Run("read messages in time range", func(t *testing.T) {
						reader := bytes.NewReader(buf.Bytes())
						r, err := NewReader(reader)
						require.NoError(t, err)
						it, err := r.Messages(
							StartingAtNanos(100),
							EndingBeforeNanos(200),
							UsingIndex(useIndex),
						)
						require.NoError(t, err)
						c := 0
						for {
							_, _, _, err := it.Next(nil)
							if errors.Is(err, io.EOF) {
								break
							}
							require.NoError(t, err)
							c++
						}
						assert.Equal(t, 100, c)
					})
				})
			}
		})
	}
}

func TestReaderCounting(t *testing.T) {
	for _, indexed := range []bool{
		true,
		false,
	} {
		t.Run(fmt.Sprintf("indexed %v", indexed), func(t *testing.T) {
			f, err := os.Open("../../testdata/mcap/demo.mcap")
			require.NoError(t, err)
			defer f.Close()
			r, err := NewReader(f)
			require.NoError(t, err)
			it, err := r.Messages(UsingIndex(indexed))
			require.NoError(t, err)
			c := 0
			for {
				_, _, _, err := it.Next(nil)
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				c++
			}
			assert.Equal(t, 3, c)
		})
	}
}

func TestMCAPInfo(t *testing.T) {
	cases := []struct {
		assertion   string
		schemas     []*Schema
		channels    []*Channel
		messages    []*Message
		metadata    []*Metadata
		attachments []*Attachment
	}{
		{
			"no metadata or attachments",
			[]*Schema{
				{
					ID: 1,
				},
				{
					ID: 2,
				},
			},
			[]*Channel{
				{
					ID:       1,
					SchemaID: 1,
					Topic:    "/foo",
				},
				{
					ID:       2,
					SchemaID: 2,
					Topic:    "/bar",
				},
			},
			[]*Message{
				{
					ChannelID: 1,
				},
				{
					ChannelID: 2,
				},
			},
			[]*Metadata{},
			[]*Attachment{},
		},
		{
			"no metadata or attachments",
			[]*Schema{
				{
					ID: 1,
				},
				{
					ID: 2,
				},
			},
			[]*Channel{
				{
					ID:       1,
					SchemaID: 1,
					Topic:    "/foo",
				},
				{
					ID:       2,
					SchemaID: 2,
					Topic:    "/bar",
				},
			},
			[]*Message{
				{
					ChannelID: 1,
				},
				{
					ChannelID: 2,
				},
			},
			[]*Metadata{
				{
					Name: "metadata1",
					Metadata: map[string]string{
						"foo": "bar",
					},
				},
				{
					Name: "metadata2",
					Metadata: map[string]string{
						"foo": "bar",
					},
				},
			},
			[]*Attachment{
				{
					Name: "my attachment",
					Data: &bytes.Buffer{},
				},
			},
		},
	}
	for _, c := range cases {
		t.Run(c.assertion, func(t *testing.T) {
			buf := &bytes.Buffer{}
			w, err := NewWriter(buf, &WriterOptions{
				Chunked:     true,
				ChunkSize:   1024,
				Compression: CompressionLZ4,
			})
			require.NoError(t, err)
			require.NoError(t, w.WriteHeader(&Header{}))
			for _, schema := range c.schemas {
				require.NoError(t, w.WriteSchema(schema))
			}
			for _, channel := range c.channels {
				require.NoError(t, w.WriteChannel(channel))
			}
			for _, message := range c.messages {
				require.NoError(t, w.WriteMessage(message))
			}
			for _, metadata := range c.metadata {
				require.NoError(t, w.WriteMetadata(metadata))
			}
			for _, attachment := range c.attachments {
				require.NoError(t, w.WriteAttachment(attachment))
			}
			require.NoError(t, w.Close())

			reader := bytes.NewReader(buf.Bytes())
			r, err := NewReader(reader)
			require.NoError(t, err)
			info, err := r.Info()
			require.NoError(t, err)
			assert.Equal(t, uint64(len(c.messages)), info.Statistics.MessageCount, "unexpected message count")
			assert.Equal(t, uint32(len(c.channels)), info.Statistics.ChannelCount, "unexpected channel count")
			assert.Equal(t, uint32(len(c.metadata)), info.Statistics.MetadataCount, "unexpected metadata count")
			assert.Equal(
				t,
				uint32(len(c.attachments)),
				info.Statistics.AttachmentCount,
				"unexpected attachment count",
			)
			expectedTopicCounts := make(map[string]uint64)
			for _, message := range c.messages {
				channel, err := find(c.channels, func(channel *Channel) bool {
					return channel.ID == message.ChannelID
				})
				require.NoError(t, err)
				expectedTopicCounts[channel.Topic]++
			}
			assert.Equal(t, expectedTopicCounts, info.ChannelCounts())
		})
	}
}

// find returns the first element in items that satisfies the given predicate.
func find[T any](items []T, f func(T) bool) (val T, err error) {
	for _, v := range items {
		if f(v) {
			return v, nil
		}
	}
	return val, fmt.Errorf("not found")
}

func TestReaderMetadataCallback(t *testing.T) {
	cases := []struct {
		assertion string
		useIndex  bool
		// indexed is how many of the two metadata records get a metadata index.
		indexed        int
		skipStatistics bool
	}{
		{"using index", true, 2, false},
		{"without index", false, 2, false},
		{"using index, one metadata indexed", true, 1, false},
		{"using index, metadata not indexed", true, 0, false},
		{"using index, metadata not indexed, no statistics", true, 0, true},
	}
	for _, c := range cases {
		t.Run(c.assertion, func(t *testing.T) {
			buf := &bytes.Buffer{}
			writer, err := NewWriter(buf, &WriterOptions{
				Chunked:        true,
				ChunkSize:      1024,
				SkipStatistics: c.skipStatistics,
			})
			require.NoError(t, err)
			require.NoError(t, writer.WriteHeader(&Header{}))
			require.NoError(t, writer.WriteChannel(&Channel{ID: 1, Topic: "/test"}))
			// Large enough that the scan for metadata has to seek past the chunk.
			require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1, Data: make([]byte, 10000)}))
			require.NoError(t, writer.WriteMetadata(&Metadata{
				Name:     "foo",
				Metadata: map[string]string{"foo": "bar"},
			}))
			require.NoError(t, writer.WriteMetadata(&Metadata{Name: "baz"}))
			writer.MetadataIndexes = writer.MetadataIndexes[:c.indexed]
			require.NoError(t, writer.Close())
			data := bytes.NewReader(buf.Bytes())
			reader, err := NewReader(data)
			require.NoError(t, err)

			var recordNames []string
			it, err := reader.Messages(UsingIndex(c.useIndex), WithMetadataCallback(func(m *Metadata) error {
				recordNames = append(recordNames, m.Name)
				return nil
			}))
			require.NoError(t, err)
			_, _, _, err = it.NextInto(nil)
			require.NoError(t, err)
			_, _, _, err = it.NextInto(nil)
			require.ErrorIs(t, err, io.EOF)

			assert.Equal(t, []string{"foo", "baz"}, recordNames)
		})
	}
}

func TestMetadataScanPastEndIsNotEOF(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{Chunked: true, SkipStatistics: true})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1, Topic: "/test"}))
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1}))
	require.NoError(t, writer.Close())
	reader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	// Corrupt the length of the first record, the header, so that it ends where the file does.
	offset := len(Magic)
	binary.LittleEndian.PutUint64(buf.Bytes()[offset+1:], uint64(buf.Len()-offset-9))

	it, err := reader.Messages(WithMetadataCallback(func(*Metadata) error { return nil }))
	require.NoError(t, err)
	_, _, _, err = it.NextInto(nil)
	require.Error(t, err)
	require.NotErrorIs(t, err, io.EOF)
}

func TestReadingDiagnostics(t *testing.T) {
	f, err := os.Open("../../testdata/mcap/demo.mcap")
	require.NoError(t, err)
	defer f.Close()
	require.NoError(t, err)
	r, err := NewReader(f)
	require.NoError(t, err)
	it, err := r.Messages(WithTopics([]string{"/diagnostics"}))
	require.NoError(t, err)
	c := 0
	for {
		_, _, _, err := it.Next(nil)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		c++
	}
	assert.Equal(t, 1, c)
}

func TestReadingMetadata(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{
		Chunked:     true,
		ChunkSize:   1024,
		Compression: "",
	})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))

	expectedMetadata := &Metadata{
		Name: "foo",
		Metadata: map[string]string{
			"foo": "bar",
		},
	}
	require.NoError(t, writer.WriteMetadata(expectedMetadata))
	require.NoError(t, writer.Close())

	reader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)

	info, err := reader.Info()
	require.NoError(t, err)
	assert.Len(t, info.MetadataIndexes, 1)
	idx := info.MetadataIndexes[0]
	metadata, err := reader.GetMetadata(idx.Offset)
	require.NoError(t, err)
	assert.Equal(t, expectedMetadata, metadata)
}

func TestReadingMetadataAfterSequentialRead(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{
		Chunked:     true,
		ChunkSize:   1024,
		Compression: "",
	})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteSchema(&Schema{ID: 1, Name: "s", Encoding: "e"}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1, SchemaID: 1, Topic: "t", MessageEncoding: "e"}))
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1, LogTime: 1}))
	expectedMetadata := &Metadata{
		Name: "foo",
		Metadata: map[string]string{
			"foo": "bar",
		},
	}
	require.NoError(t, writer.WriteMetadata(expectedMetadata))
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1, LogTime: 2}))
	require.NoError(t, writer.Close())

	reader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)

	// Read the whole file in file order, so the lexer consumes the footer and trailing magic.
	it, err := reader.Messages(UsingIndex(false))
	require.NoError(t, err)
	count := 0
	for {
		_, _, _, err := it.NextInto(nil)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		count++
	}
	assert.Equal(t, 2, count)

	// Random access must still work afterwards.
	info, err := reader.Info()
	require.NoError(t, err)
	require.Len(t, info.MetadataIndexes, 1)
	metadata, err := reader.GetMetadata(info.MetadataIndexes[0].Offset)
	require.NoError(t, err)
	assert.Equal(t, expectedMetadata, metadata)
}

func TestCorruptRecordLengths(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{Chunked: true, Compression: CompressionZSTD})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteMetadata(&Metadata{Name: "foo"}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1, Topic: "/foo"}))
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1}))
	require.NoError(t, writer.Close())
	metadataOffset := writer.MetadataIndexes[0].Offset
	chunkIndex := writer.ChunkIndexes[0]

	t.Run("metadata", func(t *testing.T) {
		data := bytes.Clone(buf.Bytes())
		binary.LittleEndian.PutUint64(data[metadataOffset+1:], math.MaxUint64)
		reader, err := NewReader(bytes.NewReader(data))
		require.NoError(t, err)
		_, err = reader.GetMetadata(metadataOffset)
		require.ErrorIs(t, err, ErrLengthOutOfRange)
	})
	t.Run("chunk uncompressed size", func(t *testing.T) {
		data := bytes.Clone(buf.Bytes())
		// The size follows the record header and two timestamps.
		binary.LittleEndian.PutUint64(data[chunkIndex.ChunkStartOffset+9+16:], math.MaxUint64)
		reader, err := NewReader(bytes.NewReader(data))
		require.NoError(t, err)
		it, err := reader.Messages()
		require.NoError(t, err)
		_, _, _, err = it.NextInto(nil)
		require.ErrorContains(t, err, "cannot decompress to")
	})
	t.Run("chunk uncompressed size with CRC validation", func(t *testing.T) {
		data := bytes.Clone(buf.Bytes())
		// Doubling this size overflows to 0.
		binary.LittleEndian.PutUint64(data[chunkIndex.ChunkStartOffset+9+16:], 1<<63)
		lexer, err := NewLexer(bytes.NewReader(data), &LexerOptions{ValidateChunkCRCs: true})
		require.NoError(t, err)
		defer lexer.Close()
		for err == nil {
			_, _, err = lexer.Next(nil)
		}
		require.ErrorContains(t, err, "cannot decompress to")
	})
	// A length below 9 cannot hold the chunk's opcode and record length.
	for _, length := range []uint64{8, uint64(buf.Len()), math.MaxUint64} {
		t.Run(fmt.Sprintf("chunk index length %d", length), func(t *testing.T) {
			data := bytes.Clone(buf.Bytes())
			lengths := binary.LittleEndian.AppendUint64(nil, chunkIndex.ChunkStartOffset)
			lengths = binary.LittleEndian.AppendUint64(lengths, chunkIndex.ChunkLength)
			pos := bytes.LastIndex(data, lengths)
			require.NotEqual(t, -1, pos)
			binary.LittleEndian.PutUint64(data[pos+8:], length)
			reader, err := NewReader(bytes.NewReader(data))
			require.NoError(t, err)
			it, err := reader.Messages()
			require.NoError(t, err)
			_, _, _, err = it.NextInto(nil)
			require.ErrorContains(t, err, "outside the supported range")
		})
	}
}

func TestGetAttachmentReader(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{
		Chunked:     true,
		ChunkSize:   1024,
		Compression: "",
	})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteAttachment(&Attachment{
		LogTime:    10,
		CreateTime: 1000,
		Name:       "foo",
		MediaType:  "text",
		DataSize:   3,
		Data:       bytes.NewReader([]byte{'a', 'b', 'c'}),
	}))
	require.NoError(t, writer.Close())

	reader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)

	info, err := reader.Info()
	require.NoError(t, err)
	assert.Len(t, info.AttachmentIndexes, 1)
	idx := info.AttachmentIndexes[0]
	ar, err := reader.GetAttachmentReader(idx.Offset)
	require.NoError(t, err)

	assert.Equal(t, "foo", ar.Name)
	assert.Equal(t, "text", ar.MediaType)
	assert.Equal(t, 3, int(ar.DataSize))
	assert.Equal(t, 10, int(ar.LogTime))
	assert.Equal(t, 1000, int(ar.CreateTime))

	data, err := io.ReadAll(ar.Data())
	require.NoError(t, err)
	assert.Equal(t, []byte{'a', 'b', 'c'}, data)
}

func TestReadingAttachmentFromPipe(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteAttachment(&Attachment{
		Name:     "foo",
		DataSize: 3,
		Data:     bytes.NewReader([]byte("abc")),
	}))
	truncated := bytes.Clone(buf.Bytes()[:buf.Len()-1])
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1, Topic: "/foo"}))
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1, Data: []byte("hello")}))
	require.NoError(t, writer.Close())

	// readPipe returns the first message. A pipe has a Seek method, and it always fails.
	readPipe := func(t *testing.T, data []byte) (*Message, error) {
		pipeReader, pipeWriter, err := os.Pipe()
		require.NoError(t, err)
		defer pipeReader.Close()
		_, err = pipeWriter.Write(data)
		require.NoError(t, err)
		require.NoError(t, pipeWriter.Close())
		reader, err := NewReader(pipeReader)
		require.NoError(t, err)
		defer reader.Close()
		it, err := reader.Messages(UsingIndex(false))
		require.NoError(t, err)
		_, _, msg, err := it.NextInto(nil)
		return msg, err
	}

	t.Run("complete file", func(t *testing.T) {
		msg, err := readPipe(t, buf.Bytes())
		require.NoError(t, err)
		assert.Equal(t, "hello", string(msg.Data))
	})
	t.Run("truncated in attachment", func(t *testing.T) {
		_, err := readPipe(t, truncated)
		var truncatedRecord *ErrTruncatedRecord
		require.ErrorAs(t, err, &truncatedRecord)
		assert.Equal(t, OpAttachment, truncatedRecord.opcode)
		assert.Equal(t, truncatedRecord.expectedLen-1, uint64(truncatedRecord.actualLen))
	})
}

func TestReadingMessageOrderWithOverlappingChunks(t *testing.T) {
	buf := &bytes.Buffer{}
	// write an MCAP with two chunks, where in each chunk all messages have ascending timestamps,
	// but their timestamp ranges overlap.
	writer, err := NewWriter(buf, &WriterOptions{
		Chunked:     true,
		ChunkSize:   200,
		Compression: CompressionLZ4,
	})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteSchema(&Schema{ID: 1}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 0}))
	msgCount := 0
	addMsg := func(timestamp uint64) {
		require.NoError(t, writer.WriteMessage(&Message{
			ChannelID:   0,
			LogTime:     timestamp,
			PublishTime: timestamp,
			Data:        []byte("hello"),
		}))
		msgCount++
	}
	var now uint64 = 100
	addMsg(now)
	for writer.compressedWriter.Size() != 0 {
		now += 10
		addMsg(now)
	}
	// ensure that the chunk contains more than one message
	assert.Greater(t, now, uint64(110))
	// add time discontinuity between chunks
	now -= 55

	addMsg(now)
	for writer.compressedWriter.Size() != 0 {
		now += 10
		addMsg(now)
	}
	require.NoError(t, writer.Close())

	// start reading the MCAP back
	reader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)

	it, err := reader.Messages(
		UsingIndex(true),
		InOrder(LogTimeOrder),
	)
	require.NoError(t, err)

	// check that timestamps monotonically increase from the returned iterator
	var lastSeenTimestamp uint64
	for i := 0; i < msgCount; i++ {
		_, _, msg, err := it.Next(nil)
		require.NoError(t, err)
		if i != 0 {
			assert.Greater(t, msg.LogTime, lastSeenTimestamp)
		}
		lastSeenTimestamp = msg.LogTime
	}
	_, _, msg, err := it.Next(nil)
	require.Nil(t, msg)
	require.ErrorIs(t, io.EOF, err)

	// now try iterating in reverse
	reverseIt, err := reader.Messages(
		UsingIndex(true),
		InOrder(ReverseLogTimeOrder),
	)
	require.NoError(t, err)

	// check that timestamps monotonically decrease from the returned iterator
	for i := 0; i < msgCount; i++ {
		_, _, msg, err := reverseIt.NextInto(nil)
		require.NoError(t, err)
		if i != 0 {
			assert.Less(t, msg.LogTime, lastSeenTimestamp)
		}
		lastSeenTimestamp = msg.LogTime
	}
	_, _, msg, err = reverseIt.Next(nil)
	require.Nil(t, msg)
	require.ErrorIs(t, io.EOF, err)
}

// Test reading an MCAP with two overlapping chunks, with a StartingAtNanos filter that causes the
// chunks to be read in reverse order.
func TestReadingMessageOrderWithFilter(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{
		Chunked:     true,
		ChunkSize:   200,
		Compression: CompressionLZ4,
	})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 0}))
	msgCount := 0
	addMsg := func(timestamp uint64) {
		require.NoError(t, writer.WriteMessage(&Message{
			ChannelID:   0,
			LogTime:     timestamp,
			PublishTime: timestamp,
			Data:        []byte("hello"),
		}))
		msgCount++
	}

	addMsg(100)
	addMsg(200)
	addMsg(300)
	addMsg(400)
	addMsg(500)

	// this should have filled and closed the first chunk
	assert.Zero(t, writer.compressedWriter.Size())

	// The second chunk has a message with an earlier log time, but this will be excluded by the filter
	addMsg(1)
	addMsg(10100)
	addMsg(10200)
	addMsg(10300)

	require.NoError(t, writer.Close())

	// start reading the MCAP back
	reader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	info, err := reader.Info()
	require.NoError(t, err)
	require.Len(t, info.ChunkIndexes, 2)

	// We will filter out 1 message
	expectedMsgCount := msgCount - 1

	it, err := reader.Messages(
		UsingIndex(true),
		StartingAtNanos(50),
		InOrder(LogTimeOrder),
	)
	require.NoError(t, err)

	// check that timestamps monotonically increase from the returned iterator
	var lastSeenTimestamp uint64
	for i := 0; i < expectedMsgCount; i++ {
		_, _, msg, err := it.Next(nil)
		require.NoError(t, err)
		if i != 0 {
			assert.Greater(t, msg.LogTime, lastSeenTimestamp)
		}
		lastSeenTimestamp = msg.LogTime
	}
	_, _, msg, err := it.Next(nil)
	require.Nil(t, msg)
	require.ErrorIs(t, io.EOF, err)

	// now try iterating in reverse
	reverseIt, err := reader.Messages(
		UsingIndex(true),
		StartingAtNanos(50),
		InOrder(ReverseLogTimeOrder),
	)
	require.NoError(t, err)

	// check that timestamps monotonically decrease from the returned iterator
	for i := 0; i < expectedMsgCount; i++ {
		_, _, msg, err := reverseIt.NextInto(nil)
		require.NoError(t, err)
		if i != 0 {
			assert.Less(t, msg.LogTime, lastSeenTimestamp)
		}
		lastSeenTimestamp = msg.LogTime
	}
	_, _, msg, err = reverseIt.Next(nil)
	require.Nil(t, msg)
	require.ErrorIs(t, io.EOF, err)
}

func TestOrderStableWithEquivalentTimestamps(t *testing.T) {
	buf := &bytes.Buffer{}
	// write an MCAP with two chunks, where in each chunk all messages have ascending timestamps,
	// but their timestamp ranges overlap.
	writer, err := NewWriter(buf, &WriterOptions{
		Chunked:     true,
		ChunkSize:   200,
		Compression: CompressionLZ4,
	})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteSchema(&Schema{ID: 1}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 0, Topic: "a"}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1, Topic: "b"}))
	var msgCount uint64
	msgData := make([]byte, 8)
	for len(writer.ChunkIndexes) < 3 {
		binary.LittleEndian.PutUint64(msgData, msgCount)
		require.NoError(t, writer.WriteMessage(&Message{
			ChannelID:   uint16(msgCount % 2),
			LogTime:     msgCount % 2,
			PublishTime: msgCount % 2,
			Data:        msgData,
		}))
		msgCount++
	}
	require.NoError(t, writer.Close())

	reader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)

	it, err := reader.Messages(
		UsingIndex(true),
		InOrder(LogTimeOrder),
	)
	require.NoError(t, err)
	var lastMessageNumber uint64
	var numRead uint64
	for {
		_, _, msg, err := it.NextInto(nil)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		if msg.ChannelID != 0 {
			continue
		}
		assert.Equal(t, uint64(0), msg.LogTime)
		msgNumber := binary.LittleEndian.Uint64(msg.Data)
		if numRead != 0 {
			assert.Greater(t, msgNumber, lastMessageNumber)
		}
		lastMessageNumber = msgNumber
		numRead++
	}
	assert.Equal(t, msgCount/2, numRead)

	reverseIt, err := reader.Messages(
		UsingIndex(true),
		InOrder(ReverseLogTimeOrder),
	)
	require.NoError(t, err)
	lastMessageNumber = 0
	numRead = 0
	for {
		_, _, msg, err := reverseIt.NextInto(nil)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		if msg.ChannelID != 0 {
			continue
		}
		assert.Equal(t, uint64(0), msg.LogTime)
		msgNumber := binary.LittleEndian.Uint64(msg.Data)
		if numRead != 0 {
			assert.Less(t, msgNumber, lastMessageNumber)
		}
		lastMessageNumber = msgNumber
		numRead++
	}
}

func TestReadingBigTimestamps(t *testing.T) {
	buf := &bytes.Buffer{}
	w, err := NewWriter(buf, &WriterOptions{
		Chunked:   true,
		ChunkSize: 100,
	})
	require.NoError(t, err)
	require.NoError(t, w.WriteHeader(&Header{}))
	require.NoError(t, w.WriteSchema(&Schema{ID: 1}))
	require.NoError(t, w.WriteChannel(&Channel{SchemaID: 1, Topic: "/topic"}))
	require.NoError(t, w.WriteMessage(&Message{
		LogTime: math.MaxUint64 - 1,
		Data:    []byte("hello"),
	}))
	require.NoError(t, w.Close())
	reader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	t.Run("info works as expected", func(t *testing.T) {
		info, err := reader.Info()
		require.NoError(t, err)
		assert.Equal(t, uint64(math.MaxUint64-1), info.Statistics.MessageEndTime)
	})
	t.Run("message iteration works as expected", func(t *testing.T) {
		it, err := reader.Messages(StartingAtNanos(math.MaxUint64-2), EndingBeforeNanos(math.MaxUint64))
		require.NoError(t, err)
		count := 0
		for {
			_, _, msg, err := it.Next(nil)
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			assert.Equal(t, []byte("hello"), msg.Data)
			count++
		}
		assert.Equal(t, 1, count)
	})
}

func TestExplicitTimeRangeBounds(t *testing.T) {
	buf := &bytes.Buffer{}
	w, err := NewWriter(buf, &WriterOptions{
		Chunked:   true,
		ChunkSize: 100,
	})
	require.NoError(t, err)
	require.NoError(t, w.WriteHeader(&Header{}))
	require.NoError(t, w.WriteSchema(&Schema{ID: 1}))
	require.NoError(t, w.WriteChannel(&Channel{SchemaID: 1, Topic: "/topic"}))
	for i := uint64(1); i <= 6; i++ {
		require.NoError(t, w.WriteMessage(&Message{
			LogTime: i,
			Data:    []byte("hello"),
		}))
	}
	require.NoError(t, w.Close())

	logTimes := func(t *testing.T, opts ...ReadOpt) []uint64 {
		reader, err := NewReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		defer reader.Close()
		it, err := reader.Messages(opts...)
		require.NoError(t, err)
		var times []uint64
		for {
			_, _, msg, err := it.Next(nil)
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			times = append(times, msg.LogTime)
		}
		return times
	}

	// Inclusive and exclusive bounds on both sides.
	assert.Equal(t, []uint64{3, 4}, logTimes(t, StartingAtNanos(3), EndingBeforeNanos(5)))
	assert.Equal(t, []uint64{3, 4, 5}, logTimes(t, StartingAtNanos(3), EndingAtNanos(5)))
	assert.Equal(t, []uint64{4, 5}, logTimes(t, StartingAfterNanos(3), EndingAtNanos(5)))
	// Equal inclusive bounds select the single matching log time.
	assert.Equal(t, []uint64{3}, logTimes(t, StartingAtNanos(3), EndingAtNanos(3)))
	// EndingAtNanos(math.MaxUint64) means no upper bound.
	assert.Equal(t, []uint64{1, 2, 3, 4, 5, 6}, logTimes(t, EndingAtNanos(math.MaxUint64)))
	// An empty range is not a crossing error, in either option order.
	assert.Empty(t, logTimes(t, StartingAtNanos(3), EndingAtNanos(2)))
	assert.Empty(t, logTimes(t, EndingAtNanos(2), StartingAtNanos(3)))
	// A genuinely crossed range still errors, in either option order.
	crossedErr := func(t *testing.T, opts ...ReadOpt) {
		reader, err := NewReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		defer reader.Close()
		_, err = reader.Messages(opts...)
		require.ErrorContains(t, err, "end cannot come before start")
	}
	crossedErr(t, StartingAtNanos(10), EndingAtNanos(5))
	crossedErr(t, EndingAtNanos(5), StartingAtNanos(10))
	// The deprecated options must keep their exact historical behavior.
	//nolint:staticcheck // intentionally exercising deprecated options
	assert.Equal(t, []uint64{3, 4}, logTimes(t, AfterNanos(3), BeforeNanos(5)))
	// The deprecated int64 options must still limit the range on their own and together.
	//nolint:staticcheck // intentionally exercising deprecated options
	assert.Equal(t, []uint64{3, 4, 5, 6}, logTimes(t, After(3)))
	//nolint:staticcheck // intentionally exercising deprecated options
	assert.Equal(t, []uint64{1, 2, 3, 4}, logTimes(t, Before(5)))
	//nolint:staticcheck // intentionally exercising deprecated options
	assert.Equal(t, []uint64{3, 4}, logTimes(t, After(3), Before(5)))
	//nolint:staticcheck // intentionally exercising deprecated options
	crossedErr(t, After(5), Before(3))
}

func TestMaxTimestampBound(t *testing.T) {
	buf := &bytes.Buffer{}
	w, err := NewWriter(buf, &WriterOptions{
		Chunked:   true,
		ChunkSize: 100,
	})
	require.NoError(t, err)
	require.NoError(t, w.WriteHeader(&Header{}))
	require.NoError(t, w.WriteSchema(&Schema{ID: 1}))
	require.NoError(t, w.WriteChannel(&Channel{SchemaID: 1, Topic: "/topic"}))
	for _, logTime := range []uint64{3, math.MaxUint64} {
		require.NoError(t, w.WriteMessage(&Message{
			LogTime: logTime,
			Data:    []byte("hello"),
		}))
	}
	require.NoError(t, w.Close())

	countMessages := func(t *testing.T, opts ...ReadOpt) int {
		reader, err := NewReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		defer reader.Close()
		it, err := reader.Messages(opts...)
		require.NoError(t, err)
		count := 0
		for {
			_, _, _, err := it.Next(nil)
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			count++
		}
		return count
	}

	// EndingAtNanos(math.MaxUint64) includes the message logged at math.MaxUint64.
	assert.Equal(t, 2, countMessages(t, EndingAtNanos(math.MaxUint64)))
	// The unfiltered default keeps its historical exclusive-MaxUint64 upper bound.
	assert.Equal(t, 1, countMessages(t))
	// Info() lists every chunk regardless of the default read bounds.
	infoReader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer infoReader.Close()
	info, err := infoReader.Info()
	require.NoError(t, err)
	assert.Len(t, info.ChunkIndexes, 1)
	// StartingAfterNanos(math.MaxUint64) yields nothing and is not an error.
	assert.Equal(t, 0, countMessages(t, StartingAfterNanos(math.MaxUint64)))
	// StartingAfterNanos below the maximum keeps its normal exclusive behavior.
	assert.Equal(t, 1, countMessages(t, StartingAfterNanos(2)))
	// With an end bound that also reaches the maximum it is still an empty query.
	assert.Equal(t, 0, countMessages(t, StartingAfterNanos(math.MaxUint64), EndingAtNanos(math.MaxUint64)))
	// An end bound that stops short of the maximum makes the range crossed, in either option
	// order, as it does for an inclusive lower bound at the maximum.
	crossedErr := func(t *testing.T, opts ...ReadOpt) {
		reader, err := NewReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		defer reader.Close()
		_, err = reader.Messages(opts...)
		require.ErrorContains(t, err, "end cannot come before start")
	}
	crossedErr(t, StartingAfterNanos(math.MaxUint64), EndingBeforeNanos(5))
	crossedErr(t, EndingBeforeNanos(5), StartingAfterNanos(math.MaxUint64))
	crossedErr(t, StartingAfterNanos(math.MaxUint64), EndingAtNanos(5))
	crossedErr(t, StartingAtNanos(math.MaxUint64), EndingAtNanos(5))
	// An ordinary crossed window below the maximum errors too.
	crossedErr(t, StartingAtNanos(10), EndingBeforeNanos(5))
}

func TestTimeRangeBoundsWithDuplicateLogTimes(t *testing.T) {
	buf := &bytes.Buffer{}
	// A tiny chunk size puts every message in its own chunk, so the duplicates span chunks.
	w, err := NewWriter(buf, &WriterOptions{
		Chunked:   true,
		ChunkSize: 1,
	})
	require.NoError(t, err)
	require.NoError(t, w.WriteHeader(&Header{}))
	require.NoError(t, w.WriteSchema(&Schema{ID: 1}))
	require.NoError(t, w.WriteChannel(&Channel{SchemaID: 1, Topic: "/topic"}))
	written := []uint64{2, 3, 3, 3, 4}
	for _, logTime := range written {
		require.NoError(t, w.WriteMessage(&Message{
			LogTime: logTime,
			Data:    []byte("hello"),
		}))
	}
	require.NoError(t, w.Close())

	infoReader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer infoReader.Close()
	info, err := infoReader.Info()
	require.NoError(t, err)
	assert.Len(t, info.ChunkIndexes, len(written))

	logTimes := func(t *testing.T, opts ...ReadOpt) []uint64 {
		reader, err := NewReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		defer reader.Close()
		it, err := reader.Messages(opts...)
		require.NoError(t, err)
		var times []uint64
		for {
			_, _, msg, err := it.Next(nil)
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			times = append(times, msg.LogTime)
		}
		return times
	}
	withOrder := func(order []ReadOpt, bounds ...ReadOpt) []ReadOpt {
		return append(append([]ReadOpt{}, order...), bounds...)
	}

	for _, order := range [][]ReadOpt{
		{UsingIndex(false)},
		{UsingIndex(true), InOrder(FileOrder)},
		{UsingIndex(true), InOrder(LogTimeOrder)},
		{UsingIndex(true), InOrder(ReverseLogTimeOrder)},
	} {
		// Equal inclusive bounds keep every message at that log time, across chunks.
		assert.Equal(t, []uint64{3, 3, 3}, logTimes(t, withOrder(order, StartingAtNanos(3), EndingAtNanos(3))...))
		// The exclusive spellings drop every one of them.
		assert.Equal(t, []uint64{4}, logTimes(t, withOrder(order, StartingAfterNanos(3))...))
		assert.Equal(t, []uint64{2}, logTimes(t, withOrder(order, EndingBeforeNanos(3))...))
	}
}

func TestLogTimeBounds(t *testing.T) {
	apply := func(t *testing.T, opts ...ReadOpt) logTimeBounds {
		options := ReadOptions{EndNanos: math.MaxUint64}
		for _, opt := range opts {
			require.NoError(t, opt(&options))
		}
		options.Finalize()
		return options.logTimeBounds()
	}

	// The predicates evaluate the bounds exactly as provided, on both sides.
	bounds := apply(t, StartingAfterNanos(3), EndingAtNanos(5))
	assert.False(t, bounds.includesLogTime(3))
	assert.True(t, bounds.includesLogTime(4))
	assert.True(t, bounds.includesLogTime(5))
	assert.False(t, bounds.includesLogTime(6))
	// A chunk overlaps the range if any log time in its closed span does.
	assert.False(t, bounds.overlapsLogTimes(1, 3))
	assert.True(t, bounds.overlapsLogTimes(1, 4))
	assert.True(t, bounds.overlapsLogTimes(5, 9))
	assert.False(t, bounds.overlapsLogTimes(6, 9))

	// The StartNanos/EndNanos fields apply only on a side with no option-set bound.
	fields := apply(t, func(ro *ReadOptions) error {
		ro.StartNanos = 3
		ro.EndNanos = 5
		return nil
	})
	assert.False(t, fields.includesLogTime(2))
	assert.True(t, fields.includesLogTime(3))
	assert.True(t, fields.includesLogTime(4))
	assert.False(t, fields.includesLogTime(5))
	mixed := apply(t, func(ro *ReadOptions) error {
		ro.EndNanos = 5
		return nil
	}, EndingAtNanos(5))
	assert.True(t, mixed.includesLogTime(5))
	// A zero EndNanos, as in a zero-value ReadOptions, means no upper bound.
	unbounded := (&ReadOptions{}).logTimeBounds()
	assert.True(t, unbounded.includesLogTime(math.MaxUint64))
	// Bounds that admit nothing include no log time and overlap no range.
	nothingAfter := apply(t, StartingAfterNanos(math.MaxUint64))
	assert.False(t, nothingAfter.includesLogTime(math.MaxUint64))
	assert.False(t, nothingAfter.overlapsLogTimes(0, math.MaxUint64))
	nothingBefore := apply(t, EndingBeforeNanos(0))
	assert.False(t, nothingBefore.includesLogTime(0))
	assert.False(t, nothingBefore.overlapsLogTimes(0, math.MaxUint64))
	// An empty range reached through ordinary values, with first > last, behaves the same.
	emptyRange := apply(t, StartingAtNanos(5), EndingBeforeNanos(5))
	assert.False(t, emptyRange.includesLogTime(5))
	assert.False(t, emptyRange.overlapsLogTimes(0, 10))

	// Only a strictly crossed range is crossed; empty ranges are not.
	assert.True(t, apply(t, StartingAtNanos(5), EndingBeforeNanos(3)).isCrossed())
	assert.True(t, apply(t, StartingAtNanos(6), EndingAtNanos(4)).isCrossed())
	assert.False(t, apply(t, StartingAtNanos(5), EndingBeforeNanos(5)).isCrossed())
	assert.False(t, apply(t, StartingAtNanos(5), EndingAtNanos(4)).isCrossed())
	assert.False(t, apply(t, StartingAtNanos(math.MaxUint64), EndingAtNanos(math.MaxUint64)).isCrossed())
	// StartingAfterNanos(math.MaxUint64) admits nothing. It is not crossed against the EndNanos
	// default or EndingAtNanos(math.MaxUint64), which reject nothing, but is against any other
	// upper bound, including an explicit EndingBeforeNanos(math.MaxUint64).
	assert.False(t, apply(t, StartingAfterNanos(math.MaxUint64)).isCrossed())
	assert.False(t, apply(t, StartingAfterNanos(math.MaxUint64), EndingAtNanos(math.MaxUint64)).isCrossed())
	assert.True(t, apply(t, StartingAfterNanos(math.MaxUint64), EndingBeforeNanos(5)).isCrossed())
	assert.True(t, apply(t, StartingAfterNanos(math.MaxUint64), EndingBeforeNanos(math.MaxUint64)).isCrossed())
}

func TestUnexpectedTokenOnHeader(t *testing.T) {
	buf := &bytes.Buffer{}
	w, err := NewWriter(buf, &WriterOptions{
		Chunked:   true,
		ChunkSize: 100,
	})
	require.NoError(t, err)
	require.NoError(t, w.WriteSchema(&Schema{ID: 1}))
	require.NoError(t, w.Close())
	_, err = NewReader(bytes.NewReader(buf.Bytes()))
	require.ErrorContains(t, err, "expected first record in MCAP to be header, found \"chunk\"")
}

func BenchmarkReader(b *testing.B) {
	inputParameters := []struct {
		name                   string
		outOfOrderWithinChunks bool
		chunksOverlap          bool
	}{
		{
			name: "msgs_in_order",
		},
		{
			name:                   "jitter_in_chunk",
			outOfOrderWithinChunks: true,
		},
		{
			name:                   "chunks_overlap",
			outOfOrderWithinChunks: true,
			chunksOverlap:          true,
		},
	}
	for _, inputCfg := range inputParameters {
		b.Run(inputCfg.name, func(b *testing.B) {
			b.StopTimer()
			buf := &bytes.Buffer{}
			writer, err := NewWriter(buf, &WriterOptions{
				Chunked:     true,
				Compression: CompressionZSTD,
			})
			require.NoError(b, err)
			messageCount := uint64(4000000)
			require.NoError(b, writer.WriteHeader(&Header{}))
			require.NoError(b, writer.WriteSchema(&Schema{ID: 1, Name: "empty", Encoding: "none"}))
			channelCount := 200
			for i := 0; i < channelCount; i++ {
				require.NoError(b, writer.WriteChannel(&Channel{
					ID:              uint16(i),
					SchemaID:        1,
					Topic:           "/chat",
					MessageEncoding: "none",
				}))
			}
			contentBuf := make([]byte, 32)
			lastChunkMax := uint64(0)
			thisChunkMax := uint64(0)
			for i := uint64(0); i < messageCount; i++ {
				channelID := uint16(i % uint64(channelCount))
				_, err := rand.Read(contentBuf)
				require.NoError(b, err)
				timestamp := i
				if inputCfg.outOfOrderWithinChunks {
					timestamp += (2 * (10 - (i % 10)))
					if !inputCfg.chunksOverlap {
						if timestamp < lastChunkMax {
							timestamp = lastChunkMax
						}
					}
				}
				if timestamp > thisChunkMax {
					thisChunkMax = timestamp
				}
				chunkCount := len(writer.ChunkIndexes)
				require.NoError(b, writer.WriteMessage(&Message{
					ChannelID:   channelID,
					Sequence:    uint32(i),
					LogTime:     timestamp,
					PublishTime: timestamp,
					Data:        contentBuf,
				}))
				if len(writer.ChunkIndexes) != chunkCount {
					lastChunkMax = thisChunkMax
				}
			}
			require.NoError(b, writer.Close())
			b.StartTimer()
			readerConfigs := []struct {
				name     string
				order    ReadOrder
				useIndex bool
			}{
				{
					name:     "no_index",
					order:    FileOrder,
					useIndex: false,
				},
				{
					name:     "file_order",
					order:    FileOrder,
					useIndex: true,
				},
				{
					name:     "time_order",
					order:    LogTimeOrder,
					useIndex: true,
				},
				{
					name:     "rev_order",
					order:    ReverseLogTimeOrder,
					useIndex: true,
				},
			}
			for _, cfg := range readerConfigs {
				b.Run(cfg.name, func(b *testing.B) {
					for i := 0; i < b.N; i++ {
						s := time.Now()
						reader, err := NewReader(bytes.NewReader(buf.Bytes()))
						require.NoError(b, err)
						it, err := reader.Messages(UsingIndex(cfg.useIndex), InOrder(cfg.order))
						require.NoError(b, err)
						readMessages := uint64(0)
						msgBytes := uint64(0)
						msg := Message{}
						var lastErr error
						orderErrors := 0
						var lastSeenTimestamp uint64
						for {
							_, _, msg, err := it.NextInto(&msg)
							if err != nil {
								lastErr = err
								break
							}
							if cfg.order == LogTimeOrder && msg.LogTime < lastSeenTimestamp {
								orderErrors++
							}
							if cfg.order == ReverseLogTimeOrder && msg.LogTime > lastSeenTimestamp && readMessages != 0 {
								orderErrors++
							}
							lastSeenTimestamp = msg.LogTime
							readMessages++
							msgBytes += uint64(len(msg.Data))
						}
						require.ErrorIs(b, lastErr, io.EOF)
						require.Equal(b, messageCount, readMessages)
						require.Equal(b, 0, orderErrors)

						b.ReportMetric(float64(messageCount)/time.Since(s).Seconds(), "msg/s")
						b.ReportMetric(float64(msgBytes)/(time.Since(s).Seconds()*1024*1024), "MB/s")
					}
				})
			}
			b.Run("bare_lexer", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					s := time.Now()
					lexer, err := NewLexer(bytes.NewReader(buf.Bytes()))
					require.NoError(b, err)
					readMessages := uint64(0)
					msgBytes := uint64(0)
					var p []byte
					var lastErr error
					for {
						token, record, err := lexer.Next(p)
						if err != nil {
							lastErr = err
							break
						}
						if cap(record) > cap(p) {
							p = record
						}
						if token == TokenMessage {
							readMessages++
							msgBytes += uint64(len(record) - 22)
						}
					}
					require.ErrorIs(b, lastErr, io.EOF)
					require.Equal(b, messageCount, readMessages)
					b.ReportMetric(float64(messageCount)/time.Since(s).Seconds(), "msg/s")
					b.ReportMetric(float64(msgBytes)/(time.Since(s).Seconds()*1024*1024), "MB/s")
				}
			})
		})
	}
}

func TestFooterOffsetErrorDetected(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{
		Chunked:     true,
		ChunkSize:   1024,
		Compression: "",
	})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1}))
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1}))
	require.NoError(t, writer.Close())

	// break the footer summary offset field. This is 8 + 8 + 4 + 8 bytes from end of file.
	mcapBytes := buf.Bytes()
	end := len(mcapBytes)
	binary.LittleEndian.PutUint64(mcapBytes[end-8-8-4-8:], 999999999)

	reader, err := NewReader(bytes.NewReader(mcapBytes))
	require.NoError(t, err)

	_, err = reader.Info()
	require.ErrorIs(t, err, ErrBadOffset)
}

func TestValidatingChunkCRCs(t *testing.T) {
	// The CRC follows the opcode, record length, start time, end time, and uncompressed size.
	const crcOffset = 1 + 8 + 8 + 8 + 8
	for _, compression := range []CompressionFormat{CompressionNone, CompressionZSTD, CompressionLZ4} {
		for _, useIndex := range []bool{true, false} {
			t.Run(fmt.Sprintf("%q index=%t", compression, useIndex), func(t *testing.T) {
				buf := &bytes.Buffer{}
				writer, err := NewWriter(buf, &WriterOptions{Chunked: true, Compression: compression, IncludeCRC: true})
				require.NoError(t, err)
				require.NoError(t, writer.WriteHeader(&Header{}))
				require.NoError(t, writer.WriteChannel(&Channel{ID: 1, Topic: "/foo"}))
				require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1}))
				require.NoError(t, writer.Close())
				crc := buf.Bytes()[writer.ChunkIndexes[0].ChunkStartOffset+crcOffset:][:4]
				require.NotEqual(t, make([]byte, 4), crc)

				// All reads share one Reader, to check that the option does not carry over to later reads.
				reader, err := NewReader(bytes.NewReader(buf.Bytes()))
				require.NoError(t, err)
				defer reader.Close()
				read := func(opts ...ReadOpt) error {
					it, err := reader.Messages(append(opts, UsingIndex(useIndex))...)
					require.NoError(t, err)
					_, _, _, err = it.NextInto(nil)
					return err
				}

				require.NoError(t, read(ValidatingChunkCRCs(true)))

				crc[0] ^= 1
				require.ErrorIs(t, read(ValidatingChunkCRCs(true)), ErrInvalidChunkCRC)
				require.NoError(t, read(ValidatingChunkCRCs(false)))
				require.ErrorIs(t, read(ValidatingChunkCRCs(true)), ErrInvalidChunkCRC)
				require.NoError(t, read(), "the default should be not to check")

				copy(crc, make([]byte, 4))
				require.NoError(t, read(ValidatingChunkCRCs(true)), "a zero CRC should not be checked")
			})
		}
	}
}

func TestValidatingChunkOfOneGiB(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{Chunked: true, Compression: CompressionZSTD})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1, Topic: "/foo"}))
	// Random data does not compress, so that a declared size of 1 GiB is possible for this chunk.
	data := make([]byte, 64*1024)
	_, err = rand.Read(data)
	require.NoError(t, err)
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1, Data: data}))
	require.NoError(t, writer.Close())
	// Only the declared size is 1 GiB. Reaching the mismatch means that the buffer was allocated.
	sizeField := buf.Bytes()[writer.ChunkIndexes[0].ChunkStartOffset+9+8+8:]
	binary.LittleEndian.PutUint64(sizeField, 1<<30)

	lexer, err := NewLexer(bytes.NewReader(buf.Bytes()), &LexerOptions{ValidateChunkCRCs: true})
	require.NoError(t, err)
	defer lexer.Close()
	_, _, err = lexer.Next(nil) // header
	require.NoError(t, err)
	_, _, err = lexer.Next(nil)
	require.ErrorContains(t, err, "chunk has")
}

func TestChunkUncompressedSizeMismatch(t *testing.T) {
	const messageRecordLen = 9 + 22
	for _, compression := range []CompressionFormat{CompressionZSTD, CompressionLZ4} {
		for name, declaredSize := range map[string]func(actual uint64) uint64{
			"too large": func(actual uint64) uint64 { return actual + messageRecordLen },
			// Leaves out exactly one message, so the records still parse.
			"too small": func(actual uint64) uint64 { return actual - messageRecordLen },
			"zero":      func(uint64) uint64 { return 0 },
		} {
			t.Run(fmt.Sprintf("%s %s", compression, name), func(t *testing.T) {
				buf := &bytes.Buffer{}
				writer, err := NewWriter(buf, &WriterOptions{Chunked: true, Compression: compression})
				require.NoError(t, err)
				require.NoError(t, writer.WriteHeader(&Header{}))
				require.NoError(t, writer.WriteChannel(&Channel{ID: 1, Topic: "/foo"}))
				require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1}))
				require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1}))
				require.NoError(t, writer.Close())
				index := writer.ChunkIndexes[0]
				sizeField := buf.Bytes()[index.ChunkStartOffset+9+8+8:]
				binary.LittleEndian.PutUint64(sizeField, declaredSize(index.UncompressedSize))

				reader, err := NewReader(bytes.NewReader(buf.Bytes()))
				require.NoError(t, err)
				defer reader.Close()
				it, err := reader.Messages()
				require.NoError(t, err)
				_, _, _, err = it.NextInto(nil)
				require.ErrorContains(t, err, "chunk has")
				require.NotErrorIs(t, err, io.EOF)

				lexer, err := NewLexer(bytes.NewReader(buf.Bytes()), &LexerOptions{ValidateChunkCRCs: true})
				require.NoError(t, err)
				defer lexer.Close()
				_, _, err = lexer.Next(nil) // header
				require.NoError(t, err)
				_, _, err = lexer.Next(nil)
				require.ErrorContains(t, err, "chunk has")
				require.NotErrorIs(t, err, io.EOF)
			})
		}
	}
}

func TestIndexedReadWithIncompleteSummary(t *testing.T) {
	// Each chunk holds one message. Channel 1 is defined in the first chunk and channel 2 in the
	// second.
	write := func(t *testing.T, skipMessageIndexing, omitSchemas bool, omitChannels []uint16) []byte {
		t.Helper()
		buf := &bytes.Buffer{}
		writer, err := NewWriter(buf, &WriterOptions{
			Chunked:             true,
			ChunkSize:           1,
			Compression:         CompressionZSTD,
			SkipRepeatedSchemas: omitSchemas,
			SkipMessageIndexing: skipMessageIndexing,
		})
		require.NoError(t, err)
		require.NoError(t, writer.WriteHeader(&Header{}))
		for logTime := range uint64(4) {
			id := uint16(1 + logTime%2)
			if logTime < 2 {
				require.NoError(t, writer.WriteSchema(&Schema{ID: id, Name: fmt.Sprintf("schema%d", id)}))
				require.NoError(t, writer.WriteChannel(&Channel{ID: id, SchemaID: id, Topic: fmt.Sprintf("/%d", id)}))
			}
			require.NoError(t, writer.WriteMessage(&Message{ChannelID: id, LogTime: logTime}))
		}
		for _, id := range omitChannels {
			delete(writer.channels, id)
		}
		require.NoError(t, writer.Close())
		return buf.Bytes()
	}
	files := []struct {
		name         string
		omitSchemas  bool
		omitChannels []uint16
	}{
		{"complete", false, nil},
		{"no schemas", true, nil},
		{"no channels", false, []uint16{1, 2}},
		{"no schemas or channels", true, []uint16{1, 2}},
		{"one channel missing", false, []uint16{2}},
	}
	reads := []struct {
		name     string
		opts     []ReadOpt
		expected []uint64
	}{
		{"file order", nil, []uint64{0, 1, 2, 3}},
		{"log time order", []ReadOpt{InOrder(LogTimeOrder)}, []uint64{0, 1, 2, 3}},
		{"reverse order", []ReadOpt{InOrder(ReverseLogTimeOrder)}, []uint64{3, 2, 1, 0}},
		{"time range", []ReadOpt{AfterNanos(2)}, []uint64{2, 3}},
		{"topic", []ReadOpt{WithTopics([]string{"/2"})}, []uint64{1, 3}},
		{"topic and time range", []ReadOpt{WithTopics([]string{"/2"}), AfterNanos(2)}, []uint64{3}},
		{"unknown topic", []ReadOpt{WithTopics([]string{"/3"})}, nil},
	}
	for _, file := range files {
		for i := range 2 * len(reads) {
			read, skipMessageIndexing := reads[i/2], i%2 == 1
			t.Run(fmt.Sprintf("%s/%s/skipMessageIndexing=%t", file.name, read.name, skipMessageIndexing), func(t *testing.T) {
				data := write(t, skipMessageIndexing, file.omitSchemas, file.omitChannels)
				reader, err := NewReader(bytes.NewReader(data))
				require.NoError(t, err)
				defer reader.Close()
				info, err := reader.Info()
				require.NoError(t, err)
				assert.Len(t, info.Channels, 2-len(file.omitChannels))
				assert.Len(t, info.ChunkIndexes, 4)
				it, err := reader.Messages(read.opts...)
				require.NoError(t, err)
				var logTimes []uint64
				require.NoError(t, Range(it, func(schema *Schema, channel *Channel, message *Message) error {
					assert.Equal(t, fmt.Sprintf("schema%d", message.ChannelID), schema.Name)
					assert.Equal(t, fmt.Sprintf("/%d", message.ChannelID), channel.Topic)
					logTimes = append(logTimes, message.LogTime)
					return nil
				}))
				assert.Equal(t, read.expected, logTimes)
				if file.name == "complete" {
					assert.Equal(t, uint64(len(Magic)), it.(*indexedMessageIterator).definitionOffset, "should not scan")
				}
			})
		}
	}
}

func TestIndexedReadOfUndefinedChannel(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{Chunked: true})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1, Topic: "/a"}))
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1}))
	writer.AddChannel(&Channel{ID: 7, Topic: "/b"})
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 7}))
	delete(writer.channels, 7)
	require.NoError(t, writer.Close())

	for _, opts := range [][]ReadOpt{nil, {WithTopics([]string{"/a"})}, {WithTopics([]string{"/b"})}} {
		reader, err := NewReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		it, err := reader.Messages(opts...)
		require.NoError(t, err)
		// A second call does not return messages from the chunk that failed to load.
		for range 2 {
			_, _, _, err = it.NextInto(nil)
			require.ErrorContains(t, err, "no channel record found with ID 7")
		}
		reader.Close()
	}
}

func TestReadOfUndefinedChannelWithAndWithoutIndex(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{Chunked: true})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1, Topic: "/a"}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 2, Topic: "/b"}))
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1, LogTime: 0}))
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 2, LogTime: 1}))
	// Channel 7 has a message but no channel record.
	writer.AddChannel(&Channel{ID: 7, Topic: "/c"})
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 7, LogTime: 2}))
	delete(writer.channels, 7)
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1, LogTime: 3}))
	require.NoError(t, writer.Close())

	const undefined = "no channel record found with ID 7"
	cases := []struct {
		name     string
		opts     []ReadOpt
		expected []uint64
		err      string
	}{
		{"all messages", nil, []uint64{0, 1}, undefined},
		{"time range before the undefined channel", []ReadOpt{BeforeNanos(2)}, []uint64{0, 1}, ""},
		{"time range after the undefined channel", []ReadOpt{AfterNanos(3)}, []uint64{3}, ""},
		{"topic", []ReadOpt{WithTopics([]string{"/a"})}, []uint64{0}, undefined},
	}
	for _, c := range cases {
		for _, useIndex := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/useIndex=%t", c.name, useIndex), func(t *testing.T) {
				reader, err := NewReader(bytes.NewReader(buf.Bytes()))
				require.NoError(t, err)
				defer reader.Close()
				it, err := reader.Messages(append([]ReadOpt{UsingIndex(useIndex)}, c.opts...)...)
				require.NoError(t, err)
				var logTimes []uint64
				err = Range(it, func(_ *Schema, _ *Channel, message *Message) error {
					logTimes = append(logTimes, message.LogTime)
					return nil
				})
				if c.err == "" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, c.err)
					if useIndex {
						// An indexed read checks a whole chunk before it returns any of its messages.
						return
					}
				}
				assert.Equal(t, c.expected, logTimes)
			})
		}
	}
}

func TestIndexedReadWithCorruptRecordBeforeMissingChannel(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{Chunked: true, SkipRepeatedChannelInfos: true})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	metadataOffset := buf.Len()
	require.NoError(t, writer.WriteMetadata(&Metadata{Name: "a"}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1, Topic: "/a"}))
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1}))
	require.NoError(t, writer.Close())
	// The metadata record claims to take up the rest of the file.
	data := buf.Bytes()
	binary.LittleEndian.PutUint64(data[metadataOffset+1:], uint64(len(data)-metadataOffset-9))

	reader, err := NewReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer reader.Close()
	it, err := reader.Messages(WithTopics([]string{"/a"}))
	require.NoError(t, err)
	_, _, _, err = it.NextInto(nil)
	require.ErrorContains(t, err, "extends past the data section")
}

func TestIndexedReadChecksChunkCRCWhenLookingForChannels(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{Chunked: true, IncludeCRC: true, SkipRepeatedChannelInfos: true})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1, Topic: "/topic"}))
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1}))
	require.NoError(t, writer.Close())
	// With a damaged topic, the chunk looks like it has no messages on "/topic".
	data := buf.Bytes()
	data[bytes.Index(data, []byte("/topic"))] = '?'

	for validate, expected := range map[bool]error{true: ErrInvalidChunkCRC, false: io.EOF} {
		reader, err := NewReader(bytes.NewReader(data))
		require.NoError(t, err)
		it, err := reader.Messages(WithTopics([]string{"/topic"}), ValidatingChunkCRCs(validate))
		require.NoError(t, err)
		_, _, _, err = it.NextInto(nil)
		require.ErrorIs(t, err, expected)
		reader.Close()
	}
}

func TestImpossibleChunkUncompressedSize(t *testing.T) {
	zstdEncoder, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	defer zstdEncoder.Close()
	// Like the writer, a streaming encoder leaves the content size out of a large frame's header.
	streamed := &bytes.Buffer{}
	streamEncoder, err := zstd.NewWriter(streamed)
	require.NoError(t, err)
	_, err = streamEncoder.Write(make([]byte, 64<<20))
	require.NoError(t, err)
	require.NoError(t, streamEncoder.Close())
	var header zstd.Header
	require.NoError(t, header.Decode(streamed.Bytes()))
	require.False(t, header.HasFCS)
	for _, tc := range []struct {
		name         string
		compression  CompressionFormat
		records      []byte
		declaredSize uint64
		wantError    string
	}{
		{"none 1 GiB", CompressionNone, make([]byte, 100), 1 << 30,
			"uncompressed chunk declares uncompressed size 1073741824 but carries 100 bytes"},
		{"zstd 1 GiB", CompressionZSTD, make([]byte, 100), 1 << 30, "cannot decompress to"},
		{"zstd max", CompressionZSTD, make([]byte, 100), math.MaxUint64, "cannot decompress to"},
		{"lz4 1 GiB", CompressionLZ4, make([]byte, 100), 1 << 30, "cannot decompress to"},
		{"lz4 max", CompressionLZ4, make([]byte, 100), math.MaxUint64, "cannot decompress to"},
		{"unsupported max", "foo", make([]byte, 100), math.MaxUint64, "unsupported compression"},
		// The size is possible, but the data decompresses to far more.
		{"zstd 64 MiB of data", CompressionZSTD, zstdEncoder.EncodeAll(make([]byte, 64<<20), nil), 100,
			"chunk has more than the expected 100 bytes"},
		{"zstd 64 MiB of streamed data", CompressionZSTD, streamed.Bytes(), 100,
			"chunk has more than the expected 100 bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := &bytes.Buffer{}
			writer, err := NewWriter(buf, &WriterOptions{})
			require.NoError(t, err)
			require.NoError(t, writer.WriteHeader(&Header{}))
			require.NoError(t, writer.WriteChunkWithIndexes(&Chunk{
				UncompressedSize: tc.declaredSize,
				Compression:      string(tc.compression),
				Records:          tc.records,
			}, nil))
			require.NoError(t, writer.Close())

			reader, err := NewReader(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			defer reader.Close()
			it, err := reader.Messages()
			require.NoError(t, err)
			_, _, _, err = it.NextInto(nil)
			require.ErrorContains(t, err, tc.wantError)

			lexer, err := NewLexer(bytes.NewReader(buf.Bytes()), &LexerOptions{ValidateChunkCRCs: true})
			require.NoError(t, err)
			defer lexer.Close()
			_, _, err = lexer.Next(nil) // header
			require.NoError(t, err)
			_, _, err = lexer.Next(nil)
			require.ErrorContains(t, err, tc.wantError)
		})
	}
}

func TestMostCompressibleChunks(t *testing.T) {
	buf := &bytes.Buffer{}
	writer, err := NewWriter(buf, &WriterOptions{})
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&Header{}))
	start := buf.Len()
	require.NoError(t, writer.WriteChannel(&Channel{ID: 1, Topic: "/foo"}))
	data := make([]byte, 32<<20)
	require.NoError(t, writer.WriteMessage(&Message{ChannelID: 1, Data: data}))
	records := buf.Bytes()[start:]

	lz4Data := &bytes.Buffer{}
	lz4Writer := lz4.NewWriter(lz4Data)
	_, err = lz4Writer.Write(records)
	require.NoError(t, err)
	require.NoError(t, lz4Writer.Close())

	// The zstd encoder does not come close to the highest ratio, so write the frame by hand: a header
	// with a window of 128 KiB, a raw block, and blocks that each repeat one zero 128 Ki times.
	const blockSize, repeatedBlocks = 128 << 10, 256
	raw := records[:len(records)-repeatedBlocks*blockSize]
	zstdData := []byte{0x28, 0xb5, 0x2f, 0xfd, 0, 7 << 3}
	zstdData = append(zstdData, byte(len(raw)<<3), byte(len(raw)>>5), byte(len(raw)>>13))
	zstdData = append(zstdData, raw...)
	for i := range repeatedBlocks {
		blockHeader := blockSize<<3 | 1<<1
		if i == repeatedBlocks-1 {
			blockHeader |= 1 // last block
		}
		zstdData = append(zstdData, byte(blockHeader), byte(blockHeader>>8), byte(blockHeader>>16), 0)
	}

	for _, tc := range []struct {
		compression CompressionFormat
		compressed  []byte
		minRatio    int
	}{
		{CompressionZSTD, zstdData, 29000},
		{CompressionLZ4, lz4Data.Bytes(), 250},
	} {
		t.Run(string(tc.compression), func(t *testing.T) {
			require.Greater(t, len(records)/len(tc.compressed), tc.minRatio)
			buf := &bytes.Buffer{}
			writer, err := NewWriter(buf, &WriterOptions{})
			require.NoError(t, err)
			require.NoError(t, writer.WriteHeader(&Header{}))
			require.NoError(t, writer.WriteChunkWithIndexes(&Chunk{
				UncompressedSize: uint64(len(records)),
				Compression:      string(tc.compression),
				Records:          tc.compressed,
			}, nil))
			require.NoError(t, writer.Close())

			reader, err := NewReader(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			defer reader.Close()
			it, err := reader.Messages()
			require.NoError(t, err)
			_, _, message, err := it.NextInto(nil)
			require.NoError(t, err)
			require.True(t, bytes.Equal(data, message.Data))

			lexer, err := NewLexer(bytes.NewReader(buf.Bytes()), &LexerOptions{ValidateChunkCRCs: true})
			require.NoError(t, err)
			defer lexer.Close()
			for _, expected := range []TokenType{TokenHeader, TokenChannel, TokenMessage} {
				token, _, err := lexer.Next(nil)
				require.NoError(t, err)
				require.Equal(t, expected, token)
			}
		})
	}
}
