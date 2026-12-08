mod common;

use common::*;

use std::io::BufWriter;

use anyhow::Result;
use itertools::Itertools;
use tempfile::tempfile;

fn round_trip(comp: Option<mcap::Compression>) -> Result<()> {
    let mapped = mcap_test_file()?;

    let mut tmp = tempfile()?;
    let mut writer = mcap::WriteOptions::new()
        .compression(comp)
        .profile("fooey")
        .create(BufWriter::new(&mut tmp))?;

    for m in mcap::MessageStream::new(&mapped)? {
        // IRL, we'd add channels, then write messages to known channels,
        // which skips having to re-hash the channel and its schema each time.
        // But since here we'd need to do the same anyways...
        writer.write(&m?)?;
    }
    drop(writer);

    let ours = read_back(&mut tmp)?;

    // Compare the message stream of our MCAP to the reference one.
    for (theirs, ours) in
        mcap::MessageStream::new(&mapped)?.zip_eq(mcap::MessageStream::new(&ours)?)
    {
        assert_eq!(ours?, theirs?)
    }

    Ok(())
}

#[test]
fn uncompressed_round_trip() -> Result<()> {
    round_trip(None)
}

#[cfg(feature = "zstd")]
#[test]
fn zstd_round_trip() -> Result<()> {
    round_trip(Some(mcap::Compression::Zstd))
}

#[cfg(feature = "lz4")]
#[test]
fn lz4_round_trip() -> Result<()> {
    round_trip(Some(mcap::Compression::Lz4))
}

#[cfg(feature = "lz4")]
#[test]
fn lz4_chunks_decode_with_liblz4() -> Result<()> {
    use std::io::Read;

    let mapped = mcap_test_file()?;
    let mut tmp = tempfile()?;
    let mut writer = mcap::WriteOptions::new()
        .compression(Some(mcap::Compression::Lz4))
        .chunk_size(Some(16 * 1024))
        .create(BufWriter::new(&mut tmp))?;
    for m in mcap::MessageStream::new(&mapped)? {
        writer.write(&m?)?;
    }
    drop(writer);
    let ours = read_back(&mut tmp)?;

    let mut chunks = 0;
    for record in mcap::read::LinearReader::new(&ours)? {
        if let mcap::records::Record::Chunk { header, data } = record? {
            let mut uncompressed = Vec::new();
            lz4::Decoder::new(&data[..])?.read_to_end(&mut uncompressed)?;
            assert_eq!(uncompressed.len() as u64, header.uncompressed_size);
            assert_eq!(crc32fast::hash(&uncompressed), header.uncompressed_crc);
            chunks += 1;
        }
    }
    assert!(chunks > 1);
    Ok(())
}
