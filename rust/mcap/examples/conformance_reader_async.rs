#[path = "common/serialization.rs"]
mod serialization;

use serde_json::{json, Value};

use serialization::as_json;
use std::env;
use std::process;
use tokio::fs::File;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("Please supply an MCAP file as argument");
        process::exit(1);
    }
    let file = File::open(&args[1]).await?;
    let mut reader = mcap::tokio::LinearReader::new(file);

    let mut json_records: Vec<Value> = vec![];
    let mut buf: Vec<u8> = Vec::new();
    let mut result = Ok(());
    while let Some(opcode) = reader.next_record(&mut buf).await {
        let opcode = match opcode {
            Ok(opcode) => opcode,
            Err(err) => {
                result = Err(err.into());
                break;
            }
        };
        if opcode != mcap::records::op::MESSAGE_INDEX {
            let parsed = mcap::parse_record(opcode, &buf[..])?;
            json_records.push(as_json(&parsed));
        }
    }
    let out = json!({ "records": json_records });
    print!("{}", serde_json::to_string_pretty(&out).unwrap());
    result
}
