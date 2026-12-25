//! Command-specific summary, chunk-index, and statistics cross-checks for `mcap doctor`.

use std::borrow::Cow;
use std::collections::BTreeSet;

use anyhow::Result;

use super::Doctor;
use crate::byte_source::ByteSource;

impl Doctor {
    pub(super) fn validate_chunk_indexes(&mut self, source: &mut dyn ByteSource) {
        let chunk_indexes: Vec<(u64, mcap::records::ChunkIndex)> = self
            .chunk_indexes
            .iter()
            .map(|(offset, index)| (*offset, index.clone()))
            .collect();
        for (chunk_offset, chunk_index) in chunk_indexes {
            if let Some(channels_referenced) = self
                .channels_referenced_in_chunks_by_offset
                .get(&chunk_offset)
            {
                let channel_ids: Vec<u16> = channels_referenced.iter().copied().collect();
                for channel_id in channel_ids {
                    if !self.channel_ids_in_summary_section.contains(&channel_id) {
                        self.error(format!(
                            "Indexed chunk at offset {} contains messages referencing channel ({}) not duplicated in summary section",
                            chunk_offset, channel_id
                        ));
                    }
                    let schema_id = self
                        .channels_in_data_section
                        .get(&channel_id)
                        .map(|channel| channel.schema_id);
                    if let Some(schema_id) = schema_id {
                        if schema_id != 0
                            && !self.schema_ids_in_summary_section.contains(&schema_id)
                        {
                            self.error(format!(
                                "Indexed chunk at offset {} contains messages referencing schema ({}) not duplicated in summary section",
                                chunk_offset, schema_id
                            ));
                        }
                    }
                }
            }

            let Some(scanned) = self.scanned_chunks.get(&chunk_offset).cloned() else {
                // Only an index that points where the scan saw no chunk costs a read: the
                // nine-byte record header, to name what is there.
                match read_opcode_at_offset(source, chunk_offset) {
                    Ok(opcode) if opcode != mcap::records::op::CHUNK => {
                        self.error(format!(
                            "Chunk index points to offset {} but the record at this offset is a {}",
                            chunk_offset,
                            opcode_name(opcode)
                        ));
                    }
                    Ok(_) => {
                        self.error(format!(
                            "Chunk index points to offset {} but encountered an error parsing the chunk at that offset",
                            chunk_offset
                        ));
                    }
                    Err(err) => {
                        self.error(format!(
                            "Chunk index points to offset {} but encountered an error reading at that offset: {err}",
                            chunk_offset
                        ));
                    }
                }
                continue;
            };
            if chunk_index.chunk_length != scanned.record_length {
                self.error(format!(
                    "Chunk index {} length mismatch: {} vs {}.",
                    chunk_offset, chunk_index.chunk_length, scanned.record_length
                ));
                continue;
            }

            let header = scanned.header;
            if header.message_start_time != chunk_index.message_start_time {
                self.error(format!(
                    "Chunk at offset {} has message start time {}, but its chunk index has message start time {}",
                    chunk_offset, header.message_start_time, chunk_index.message_start_time
                ));
            }
            if header.message_end_time != chunk_index.message_end_time {
                self.error(format!(
                    "Chunk at offset {} has message end time {}, but its chunk index has message end time {}",
                    chunk_offset, header.message_end_time, chunk_index.message_end_time
                ));
            }
            if header.compression != chunk_index.compression {
                self.error(format!(
                    "Chunk at offset {} has compression {:?}, but its chunk index has compression {:?}",
                    chunk_offset, header.compression, chunk_index.compression
                ));
            }
            if header.compressed_size != chunk_index.compressed_size {
                self.error(format!(
                    "Chunk at offset {} has data length {}, but its chunk index has compressed size {}",
                    chunk_offset, header.compressed_size, chunk_index.compressed_size
                ));
            }
            if header.uncompressed_size != chunk_index.uncompressed_size {
                self.error(format!(
                    "Chunk at offset {} has uncompressed size {}, but its chunk index has uncompressed size {}",
                    chunk_offset, header.uncompressed_size, chunk_index.uncompressed_size
                ));
            }
        }
    }

    pub(super) fn validate_statistics(&mut self) {
        let Some(statistics) = self.statistics.clone() else {
            return;
        };

        if self.message_count > 0 {
            if let Some(min_log_time) = self.min_log_time {
                if statistics.message_start_time != min_log_time {
                    self.error(format!(
                        "Statistics has message start time {}, but the minimum message start time is {}",
                        statistics.message_start_time, min_log_time
                    ));
                }
            }
            if let Some(max_log_time) = self.max_log_time {
                if statistics.message_end_time != max_log_time {
                    self.error(format!(
                        "Statistics has message end time {}, but the maximum message end time is {}",
                        statistics.message_end_time, max_log_time
                    ));
                }
            }
        }
        if statistics.message_count != self.message_count {
            self.error(format!(
                "Statistics has message count {}, but actual number of messages is {}",
                statistics.message_count, self.message_count
            ));
        }
    }

    pub(super) fn validate_statistics_summary_channels(
        &mut self,
        statistics: &mcap::records::Statistics,
    ) {
        if statistics.channel_message_counts.is_empty() {
            return;
        }

        let mut required_channel_ids: BTreeSet<u16> =
            self.channels_in_data_section.keys().copied().collect();
        required_channel_ids.extend(statistics.channel_message_counts.keys().copied());

        for channel_id in required_channel_ids {
            if !self.channel_ids_in_summary_section.contains(&channel_id) {
                self.error(format!(
                    "Statistics.channel_message_counts is non-empty, but Channel with ID {} is missing from the summary section before the Statistics record",
                    channel_id
                ));
            }
        }
    }
}

/// Reads the opcode of the record whose nine-byte prefix starts at `offset`.
fn read_opcode_at_offset(source: &mut dyn ByteSource, offset: u64) -> Result<u8> {
    let header = source.read_at(offset, 9)?;
    if header.len() < 9 {
        anyhow::bail!("record header extends beyond file");
    }
    Ok(header[0])
}

pub(super) fn opcode_name(opcode: u8) -> Cow<'static, str> {
    match opcode {
        mcap::records::op::HEADER => Cow::Borrowed("Header"),
        mcap::records::op::FOOTER => Cow::Borrowed("Footer"),
        mcap::records::op::SCHEMA => Cow::Borrowed("Schema"),
        mcap::records::op::CHANNEL => Cow::Borrowed("Channel"),
        mcap::records::op::MESSAGE => Cow::Borrowed("Message"),
        mcap::records::op::CHUNK => Cow::Borrowed("Chunk"),
        mcap::records::op::MESSAGE_INDEX => Cow::Borrowed("MessageIndex"),
        mcap::records::op::CHUNK_INDEX => Cow::Borrowed("ChunkIndex"),
        mcap::records::op::ATTACHMENT => Cow::Borrowed("Attachment"),
        mcap::records::op::ATTACHMENT_INDEX => Cow::Borrowed("AttachmentIndex"),
        mcap::records::op::STATISTICS => Cow::Borrowed("Statistics"),
        mcap::records::op::METADATA => Cow::Borrowed("Metadata"),
        mcap::records::op::METADATA_INDEX => Cow::Borrowed("MetadataIndex"),
        mcap::records::op::SUMMARY_OFFSET => Cow::Borrowed("SummaryOffset"),
        mcap::records::op::DATA_END => Cow::Borrowed("DataEnd"),
        _ => Cow::Owned(format!("opcode 0x{opcode:02x}")),
    }
}
