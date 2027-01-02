package mcap

import (
	"fmt"
)

type unindexedMessageIterator struct {
	lexer   *Lexer
	schemas slicemap[Schema]
	// channels holds the channels on selected topics, and otherChannels the rest. A message in
	// the time range on a channel in neither is an error.
	channels      slicemap[Channel]
	otherChannels slicemap[Channel]
	topics        map[string]bool
	bounds        logTimeRange

	recordBuf []byte

	metadataCallback func(*Metadata) error
}

func (it *unindexedMessageIterator) Next(p []byte) (*Schema, *Channel, *Message, error) {
	msg := &Message{Data: p}
	return it.NextInto(msg)
}

func (it *unindexedMessageIterator) NextInto(msg *Message) (*Schema, *Channel, *Message, error) {
	if msg == nil {
		msg = &Message{}
	}
	for {
		tokenType, record, err := it.lexer.Next(it.recordBuf)
		if err != nil {
			return nil, nil, nil, err
		}
		if cap(record) > cap(it.recordBuf) {
			it.recordBuf = record
		}
		switch tokenType {
		case TokenSchema:
			schema, err := ParseSchema(record)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("failed to parse schema: %w", err)
			}
			it.schemas.Set(schema.ID, schema)
		case TokenChannel:
			channelInfo, err := ParseChannel(record)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("failed to parse channel info: %w", err)
			}
			if len(it.topics) == 0 || it.topics[channelInfo.Topic] {
				it.channels.Set(channelInfo.ID, channelInfo)
			} else {
				it.otherChannels.Set(channelInfo.ID, channelInfo)
			}
		case TokenMessage:
			if err := msg.PopulateFrom(record, true); err != nil {
				return nil, nil, nil, err
			}
			if !it.bounds.includesLogTime(msg.LogTime) {
				continue
			}
			channel := it.channels.Get(msg.ChannelID)
			if channel == nil {
				if it.otherChannels.Get(msg.ChannelID) != nil {
					continue
				}
				return nil, nil, nil, fmt.Errorf("no channel record found with ID %d", msg.ChannelID)
			}
			schema := it.schemas.Get(channel.SchemaID)
			if schema == nil && channel.SchemaID != 0 {
				return nil, nil, nil, fmt.Errorf("channel %d with unrecognized schema ID %d", msg.ChannelID, channel.SchemaID)
			}
			return schema, channel, msg, nil
		case TokenMetadata:
			if it.metadataCallback != nil {
				metadata, err := ParseMetadata(record)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("failed to parse metadata: %w", err)
				}
				err = it.metadataCallback(metadata)
				if err != nil {
					return nil, nil, nil, err
				}
			}
			// we don't emit metadata from the reader, so continue onward
			continue
		default:
			// skip all other tokens
		}
	}
}
