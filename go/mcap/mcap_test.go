package mcap

import (
	"encoding/binary"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChannelCounts(t *testing.T) {
	t.Run("no statistics record", func(t *testing.T) {
		info := &Info{Channels: map[uint16]*Channel{1: {ID: 1, Topic: "/foo"}}}
		assert.Empty(t, info.ChannelCounts())
	})
	t.Run("statistics count a channel with no channel record", func(t *testing.T) {
		info := &Info{
			Statistics: &Statistics{ChannelMessageCounts: map[uint16]uint64{1: 10, 2: 20}},
			Channels:   map[uint16]*Channel{1: {ID: 1, Topic: "/foo"}},
		}
		assert.Equal(t, map[string]uint64{"/foo": 10}, info.ChannelCounts())
	})
	t.Run("channels sharing a topic are summed", func(t *testing.T) {
		info := &Info{
			Statistics: &Statistics{ChannelMessageCounts: map[uint16]uint64{1: 10, 2: 5}},
			Channels:   map[uint16]*Channel{1: {ID: 1, Topic: "/foo"}, 2: {ID: 2, Topic: "/foo"}},
		}
		assert.Equal(t, map[string]uint64{"/foo": 15}, info.ChannelCounts())
	})
}

func TestGetUint16(t *testing.T) {
	buf := make([]byte, 2)
	binary.LittleEndian.PutUint16(buf, 123)
	t.Run("uint16 successful read", func(t *testing.T) {
		x, offset, err := getUint16(buf, 0)
		require.NoError(t, err)
		assert.Equal(t, uint16(123), x)
		assert.Equal(t, 2, offset)
	})
	t.Run("uint16 insufficient space", func(t *testing.T) {
		x, offset, err := getUint16(buf, 1)
		require.ErrorIs(t, err, io.ErrShortBuffer)
		assert.Equal(t, uint16(0), x)
		assert.Equal(t, 0, offset)
	})
	t.Run("uint16 offset outside buffer", func(t *testing.T) {
		x, offset, err := getUint16(buf, 10)
		require.ErrorIs(t, err, io.ErrShortBuffer)
		assert.Equal(t, uint16(0), x)
		assert.Equal(t, 0, offset)
	})
}

func TestGetUint32(t *testing.T) {
	buf := make([]byte, 4)
	t.Run("uint32 successful read", func(t *testing.T) {
		binary.LittleEndian.PutUint32(buf, 123)
		x, offset, err := getUint32(buf, 0)
		require.NoError(t, err)
		assert.Equal(t, uint32(123), x)
		assert.Equal(t, 4, offset)
	})
	t.Run("uint32 insufficient space", func(t *testing.T) {
		x, offset, err := getUint32(buf, 1)
		require.ErrorIs(t, err, io.ErrShortBuffer)
		assert.Equal(t, uint32(0), x)
		assert.Equal(t, 0, offset)
	})
	t.Run("uint32 offset outside buffer", func(t *testing.T) {
		x, offset, err := getUint32(buf, 10)
		require.ErrorIs(t, err, io.ErrShortBuffer)
		assert.Equal(t, uint32(0), x)
		assert.Equal(t, 0, offset)
	})
}
func TestGetUint64(t *testing.T) {
	buf := make([]byte, 8)
	binary.LittleEndian.PutUint64(buf, 123)
	t.Run("uint64 successful read", func(t *testing.T) {
		x, offset, err := getUint64(buf, 0)
		require.NoError(t, err)
		assert.Equal(t, uint64(123), x)
		assert.Equal(t, 8, offset)
	})
	t.Run("uint64 insufficient space", func(t *testing.T) {
		x, offset, err := getUint64(buf, 1)
		require.ErrorIs(t, err, io.ErrShortBuffer)
		assert.Equal(t, uint64(0), x)
		assert.Equal(t, 0, offset)
	})
	t.Run("uint64 offset outside buffer", func(t *testing.T) {
		x, offset, err := getUint64(buf, 10)
		require.ErrorIs(t, err, io.ErrShortBuffer)
		assert.Equal(t, uint64(0), x)
		assert.Equal(t, 0, offset)
	})
}

func TestPutByte(t *testing.T) {
	offset, err := putByte(make([]byte, 1), 123)
	require.NoError(t, err)
	assert.Equal(t, 1, offset)
	offset, err = putByte(make([]byte, 0), 123)
	require.ErrorIs(t, err, io.ErrShortBuffer)
	assert.Equal(t, 0, offset)
}
