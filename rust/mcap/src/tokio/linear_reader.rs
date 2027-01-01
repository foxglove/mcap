use tokio::io::{AsyncRead, AsyncReadExt};

use crate::io_utils::MAX_READ_SIZE;
pub use crate::sans_io::linear_reader::LinearReaderOptions;
use crate::sans_io::{decompressor::Decompressor, LinearReadEvent, LinearReader as SansIoReader};
use crate::McapResult;

/// Reads an MCAP file record-by-record, writing the raw record data into a caller-provided Vec.
/// ```no_run
/// use std::fs;
///
/// use tokio::fs::File;
///
/// async fn read_it() {
///     let file = File::open("in.mcap").await.expect("couldn't open file");
///     let mut record_buf: Vec<u8> = Vec::new();
///     let mut reader = mcap::tokio::LinearReader::new(file);
///     while let Some(result) = reader.next_record(&mut record_buf).await {
///         let opcode = result.expect("couldn't read next record");
///         let raw_record = mcap::parse_record(opcode, &record_buf[..]).expect("couldn't parse");
///         // do something with the record...
///     }
/// }
/// ```
pub struct LinearReader<R> {
    source: R,
    reader: SansIoReader,
}

impl<R> LinearReader<R>
where
    R: AsyncRead + std::marker::Unpin,
{
    pub fn new(reader: R) -> Self {
        Self::new_with_options(reader, &LinearReaderOptions::default())
    }

    pub fn new_with_options(source: R, options: &LinearReaderOptions) -> Self {
        Self {
            reader: SansIoReader::new_with_options(options.clone()),
            source,
        }
    }

    /// Registers a chunk decompressor on the inner [`crate::sans_io::LinearReader`].
    ///
    /// See [`crate::sans_io::LinearReader::add_decompressor`] for which names are accepted and
    /// when to call it.
    pub fn add_decompressor(
        &mut self,
        decompressor: impl Decompressor + 'static,
    ) -> McapResult<()> {
        self.reader.add_decompressor(decompressor)
    }

    pub fn into_inner(self) -> McapResult<R> {
        Ok(self.source)
    }

    /// Reads the next record from the input stream and copies the raw content into `data`.
    /// Returns the record's opcode as a result.
    pub async fn next_record(&mut self, data: &mut Vec<u8>) -> Option<McapResult<u8>> {
        while let Some(event) = self.reader.next_event() {
            match event {
                Ok(LinearReadEvent::ReadRequest(n)) => {
                    let written = match self
                        .source
                        .read(self.reader.insert(n.min(MAX_READ_SIZE)))
                        .await
                    {
                        Ok(n) => n,
                        Err(err) => return Some(Err(err.into())),
                    };
                    self.reader.notify_read(written);
                }
                Ok(LinearReadEvent::Record {
                    data: content,
                    opcode,
                }) => {
                    data.clear();
                    data.extend_from_slice(content);
                    return Some(Ok(opcode));
                }
                Err(err) => {
                    return Some(Err(err));
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::McapError;

    #[tokio::test]
    async fn a_huge_record_length_is_an_error() {
        let mut mcap = crate::MAGIC.to_vec();
        mcap.push(crate::records::op::METADATA);
        mcap.extend_from_slice(&(usize::MAX as u64 / 2).to_le_bytes());
        let mut reader = LinearReader::new(&mcap[..]);
        let result = reader.next_record(&mut Vec::new()).await;
        assert!(
            matches!(result, Some(Err(McapError::UnexpectedEof))),
            "{result:?}"
        );
    }
}
