//! Writes an Avro file with some orders: `cargo run -p avro-file --bin write -- target/orders.avro 1000000`.

use apache_avro::{Codec, Schema, Writer, ZstandardSettings};
use std::fs::File;
use std::io::BufWriter;

#[derive(serde::Serialize)]
struct Order {
    id: i64,
    customer: String,
    amount: i64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    let [_, path, number] = &args[..] else {
        return Err("usage: write <file> <number>".into());
    };
    let schema = Schema::parse_str(include_str!("../../orders.avsc"))?;
    // Under another name until it is complete, because nobody can tell a file that ends between two blocks from a whole one.
    let draft = format!("{path}.new");
    let codec = Codec::Zstandard(ZstandardSettings::default());
    let mut file = Writer::with_codec(&schema, BufWriter::new(File::create(&draft)?), codec)?;
    for id in 0..number.parse()? {
        let customer = format!("C{}", id % 99);
        file.append_ser(Order {
            id,
            customer,
            amount: id % 1000,
        })?;
    }
    file.into_inner()?.into_inner()?.sync_all()?;
    std::fs::rename(draft, path)?;
    Ok(())
}
