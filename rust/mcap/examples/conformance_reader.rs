#[path = "common/serialization.rs"]
mod serialization;

use serde_json::{json, Value};

use mcap::records::Record;
use std::env;
use std::process;

pub fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("Please supply an MCAP file as argument");
        process::exit(1);
    }
    let file = std::fs::read(&args[1])?;
    let mut json_records: Vec<Value> = vec![];
    let mut result = Ok(());
    for rec in mcap::read::ChunkFlattener::new(&file)? {
        match rec {
            Ok(Record::MessageIndex(_)) => {}
            Ok(r) => json_records.push(serialization::as_json(&r)),
            Err(err) => {
                result = Err(err.into());
                break;
            }
        }
    }
    let out = json!({ "records": json_records });
    print!("{}", serde_json::to_string_pretty(&out).unwrap());
    result
}
