package mcap

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWriterSnapshotsChannelForSummary(t *testing.T) {
	var buf bytes.Buffer
	w, err := NewWriter(&buf, &WriterOptions{})
	require.NoError(t, err)
	require.NoError(t, w.WriteHeader(&Header{}))
	channel := &Channel{
		ID: 1, Topic: "/camera", MessageEncoding: "json",
		Metadata: map[string]string{"frame_id": "front"},
	}
	require.NoError(t, w.WriteChannel(channel))
	require.NoError(t, w.WriteMessage(&Message{ChannelID: 1, Data: []byte("{}")}))
	channel.Metadata["frame_id"] = "rear"
	channel.Topic = "/rear_camera"
	require.NoError(t, w.Close())

	lexer, err := NewLexer(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer lexer.Close()
	var dataChannel *Channel
	for dataChannel == nil {
		typ, record, err := lexer.Next(nil)
		require.NoError(t, err)
		if typ == TokenChannel {
			dataChannel, err = ParseChannel(record)
			require.NoError(t, err)
		}
	}
	require.Equal(t, "/camera", dataChannel.Topic)
	require.Equal(t, "front", dataChannel.Metadata["frame_id"])
	reader, err := NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer reader.Close()
	info, err := reader.Info()
	require.NoError(t, err)
	require.Equal(t, dataChannel, info.Channels[1])
}
