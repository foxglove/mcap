//! Stable external sort for single-input rewrites. Small selections never touch disk.
//! Larger ones use one anonymous file, regardless of the number of sorted runs.

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Cursor, Read, Seek, SeekFrom, Take, Write};
use std::ops::Range;
use std::sync::Arc;

use anyhow::{ensure, Context, Result};
use binrw::{BinRead, BinWrite};
use mcap::records::MessageHeader;

use crate::cli::MessageOrder;

// Target per run, counting both payloads and entries (including empty messages).
// A single larger message forms a run by itself.
const RUN_BYTES: usize = 64 * 1024 * 1024;

type Channel = Arc<mcap::Channel<'static>>;

fn key(order: MessageOrder, channel: &Channel, time: u64) -> (Option<(&str, u16)>, u64) {
    let group = (order == MessageOrder::Topic).then_some((channel.topic.as_str(), channel.id));
    (group, time)
}

struct Entry {
    channel: Channel,
    header: MessageHeader,
    data: Box<[u8]>,
}

pub(super) struct MessageSorter {
    order: MessageOrder,
    limit: usize,
    bytes: usize,
    batch: Vec<Entry>,
    spool: Option<Spool>,
}

impl MessageSorter {
    pub(super) fn new(order: MessageOrder) -> Self {
        debug_assert_ne!(order, MessageOrder::Preserve);
        Self {
            order,
            limit: RUN_BYTES,
            bytes: 0,
            batch: Vec::new(),
            spool: None,
        }
    }

    pub(super) fn push(
        &mut self,
        channel: Channel,
        header: MessageHeader,
        data: &[u8],
    ) -> Result<()> {
        let size = size_of::<Entry>() + data.len();
        if !self.batch.is_empty() && size > self.limit.saturating_sub(self.bytes) {
            self.sort_batch();
            let spool = match &mut self.spool {
                Some(spool) => spool,
                None => self.spool.insert(Spool::new()?),
            };
            spool.write_run(&mut self.batch)?;
            self.bytes = 0;
        }
        self.batch.push(Entry {
            channel,
            header,
            data: data.into(),
        });
        self.bytes += size;
        Ok(())
    }

    fn sort_batch(&mut self) {
        self.batch.sort_by(|a, b| {
            let a = key(self.order, &a.channel, a.header.log_time);
            let b = key(self.order, &b.channel, b.header.log_time);
            a.cmp(&b)
        });
    }

    pub(super) fn write_to<W: Write + Seek>(mut self, writer: &mut mcap::Writer<W>) -> Result<()> {
        self.sort_batch();
        let mut previous = None;
        let mut emit = |channel: &Channel, header: MessageHeader, data: &[u8]| -> Result<()> {
            // Flush on channel changes, never on run boundaries.
            if self.order == MessageOrder::Topic && previous.is_some_and(|id| id != channel.id) {
                writer
                    .flush()
                    .context("failed to flush chunk between channels")?;
            }
            previous = Some(channel.id);
            writer.write(&mcap::Message {
                channel: channel.clone(),
                sequence: header.sequence,
                log_time: header.log_time,
                publish_time: header.publish_time,
                data: Cow::Borrowed(data),
            })?;
            Ok(())
        };
        if let Some(mut spool) = self.spool {
            spool.write_run(&mut self.batch)?;
            drop(self.batch);
            spool.merge(self.order, emit)?;
        } else {
            for entry in self.batch {
                emit(&entry.channel, entry.header, &entry.data)?;
            }
        }
        Ok(())
    }
}

// Each message on disk is an MCAP message header (22 bytes), u64 payload length and payload.
// Keep only one copy of the channel reference per ID across all runs.
const PREFIX_LEN: usize = 22 + 8;

struct Spool {
    file: File,
    runs: Vec<Range<u64>>,
    channels: HashMap<u16, Channel>,
}

impl Spool {
    fn new() -> Result<Self> {
        Ok(Self {
            file: tempfile::tempfile()
                .context("failed to create sort file in the system temporary directory")?,
            runs: Vec::new(),
            channels: HashMap::new(),
        })
    }

    fn write_run(&mut self, batch: &mut Vec<Entry>) -> Result<()> {
        self.append(batch)
            .context("failed to write sort file in the system temporary directory")
    }

    fn append(&mut self, batch: &mut Vec<Entry>) -> Result<()> {
        let start = self.file.stream_position()?;
        let mut output = BufWriter::new(&mut self.file);
        for entry in batch.drain(..) {
            self.channels
                .entry(entry.channel.id)
                .or_insert(entry.channel);
            let mut prefix = Cursor::new([0; PREFIX_LEN]);
            entry.header.write_le(&mut prefix)?;
            (entry.data.len() as u64).write_le(&mut prefix)?;
            output.write_all(prefix.get_ref())?;
            output.write_all(&entry.data)?;
        }
        output.flush()?;
        self.runs.push(start..output.stream_position()?);
        Ok(())
    }

    fn merge(
        self,
        order: MessageOrder,
        mut emit: impl FnMut(&Channel, MessageHeader, &[u8]) -> Result<()>,
    ) -> Result<()> {
        // Share a fixed read-ahead budget. Even with large camera frames, only the
        // winning run needs to load its next payload, into a single reusable buffer.
        let capacity = (RUN_BYTES / self.runs.len()).min(64 * 1024);
        let mut runs = Vec::with_capacity(self.runs.len());
        let mut heap = BinaryHeap::new();
        for (i, range) in self.runs.into_iter().enumerate() {
            let mut reader = BufReader::with_capacity(
                capacity,
                RunReader {
                    file: &self.file,
                    offset: range.start,
                },
            )
            .take(range.end - range.start);
            let head = read_head(&mut reader, &self.channels)?;
            // A stable sort within each run plus the run index as the final tie-break
            // keeps equal keys in their original order across the entire input.
            heap.push(Reverse((key(order, head.channel, head.header.log_time), i)));
            runs.push((reader, head));
        }
        let mut data = Vec::new();
        while let Some(Reverse((_, i))) = heap.pop() {
            let (reader, head) = &mut runs[i];
            if data.len() < head.len {
                data.resize(head.len, 0);
            }
            let payload = &mut data[..head.len];
            reader
                .read_exact(payload)
                .context("failed to read temporary sort file")?;
            emit(head.channel, head.header, payload)?;
            if reader.limit() > 0 {
                *head = read_head(reader, &self.channels)?;
                heap.push(Reverse((key(order, head.channel, head.header.log_time), i)));
            }
        }
        Ok(())
    }
}

struct Head<'a> {
    channel: &'a Channel,
    header: MessageHeader,
    len: usize,
}

fn read_head<'a>(
    reader: &mut Take<impl Read>,
    channels: &'a HashMap<u16, Channel>,
) -> Result<Head<'a>> {
    let mut buf = [0; PREFIX_LEN];
    reader
        .read_exact(&mut buf)
        .context("failed to read temporary sort file")?;
    let mut prefix = Cursor::new(buf);
    let header = MessageHeader::read_le(&mut prefix)?;
    let len = u64::read_le(&mut prefix)?;
    ensure!(len <= reader.limit(), "message exceeds temporary sort run");
    let channel = channels
        .get(&header.channel_id)
        .context("unknown channel in temporary sort file")?;
    Ok(Head {
        channel,
        header,
        len: usize::try_from(len)?,
    })
}

/// Independent sequential cursors on a single file. Buffer above this layer so a
/// run seeks only when it needs to refill, even when small messages interleave.
struct RunReader<'a> {
    file: &'a File,
    offset: u64,
}

impl Read for RunReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.file.seek(SeekFrom::Start(self.offset))?;
        let n = self.file.read(buf)?;
        self.offset += n as u64;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn channel(id: u16, topic: &str) -> Channel {
        Arc::new(mcap::Channel {
            id,
            topic: topic.into(),
            schema: None,
            message_encoding: "raw".into(),
            metadata: Default::default(),
        })
    }

    fn header(channel_id: u16, log_time: u64, sequence: u32) -> MessageHeader {
        MessageHeader {
            channel_id,
            sequence,
            log_time,
            publish_time: u64::MAX - sequence as u64,
        }
    }

    #[test]
    fn spilled_runs_match_in_memory_sort_including_ties_and_chunk_boundaries() -> Result<()> {
        // Two channels share a topic. Equal keys straddle runs, with sequence
        // numbers in descending order. One payload exceeds the entire budget.
        let channels = [channel(9, "/a"), channel(3, "/b"), channel(1, "/b")];
        let entries = [
            (1, 2, 4),
            (0, u64::MAX, 0),
            (2, 2, 3),
            (0, 0, 1),
            (1, 2, 80_000),
            (2, 2, 0),
            (1, 0, 2),
            (0, 0, 4),
        ];
        let sorted = |order, limit| -> Result<Vec<u8>> {
            let mut sorter = MessageSorter {
                limit,
                ..MessageSorter::new(order)
            };
            for (i, &(idx, time, len)) in entries.iter().enumerate() {
                let channel = channels[idx].clone();
                let h = header(channel.id, time, 10 - i as u32);
                sorter.push(channel, h, &vec![i as u8; len])?;
            }
            if limit == RUN_BYTES {
                assert!(sorter.spool.is_none());
            } else {
                assert!(sorter.spool.as_ref().unwrap().runs.len() >= 3);
            }
            let mut output = Cursor::new(Vec::new());
            {
                let mut writer = mcap::WriteOptions::new()
                    .compression(None)
                    .create(&mut output)?;
                sorter.write_to(&mut writer)?;
                writer.finish()?;
            }
            Ok(output.into_inner())
        };
        for (order, expected) in [
            (MessageOrder::Topic, [3, 7, 1, 2, 5, 6, 0, 4]),
            (MessageOrder::LogTime, [3, 6, 7, 0, 2, 4, 5, 1]),
        ] {
            let output = sorted(order, 2 * size_of::<Entry>() + 4)?;
            assert_eq!(output, sorted(order, RUN_BYTES)?);
            let mut messages = mcap::MessageStream::new(&output)?;
            for i in expected {
                let msg = messages.next().expect("missing message")?;
                let (idx, time, len) = entries[i];
                assert_eq!(msg.channel, channels[idx]);
                assert_eq!(msg.log_time, time);
                assert_eq!(msg.sequence, 10 - i as u32);
                assert_eq!(msg.publish_time, u64::MAX - msg.sequence as u64);
                assert_eq!(msg.data.as_ref(), vec![i as u8; len]);
            }
            assert!(messages.next().is_none());
        }
        Ok(())
    }

    #[test]
    fn empty_payloads_still_count_toward_the_run_limit() -> Result<()> {
        let mut sorter = MessageSorter {
            limit: 2 * size_of::<Entry>(),
            ..MessageSorter::new(MessageOrder::LogTime)
        };
        let channel = channel(1, "/empty");
        sorter.push(channel.clone(), header(1, 0, 0), &[])?;
        sorter.push(channel.clone(), header(1, 0, 1), &[])?;
        assert!(sorter.spool.is_none());
        sorter.push(channel, header(1, 0, 2), &[])?;
        assert_eq!(sorter.spool.unwrap().runs.len(), 1);
        assert_eq!(sorter.batch.len(), 1);
        Ok(())
    }

    #[test]
    fn truncated_run_fails_instead_of_dropping_a_message() -> Result<()> {
        let mut spool = Spool::new()?;
        spool.write_run(&mut vec![Entry {
            channel: channel(1, "/test"),
            header: header(1, 0, 0),
            data: b"abc".as_slice().into(),
        }])?;
        spool.file.set_len(PREFIX_LEN as u64 + 1)?;
        let err = spool
            .merge(MessageOrder::Topic, |_, _, _| panic!("partial message"))
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("failed to read temporary sort file"));
        Ok(())
    }
}
