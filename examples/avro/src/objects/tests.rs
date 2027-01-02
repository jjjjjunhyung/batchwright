use super::*;
use apache_avro::{Codec, DeflateSettings, Schema, Writer, ZstandardSettings};

const SCHEMA: &str = r#"{ "type": "record", "name": "order", "fields": [
    { "name": "id", "type": "long" }, { "name": "note", "type": ["null", "string"] }] }"#;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Order<I = i64> {
    id: I,
    note: Option<String>,
}

/// A file with blocks of so many records, and where each of them ends. The first of these places is the one in front of them all.
fn blocks(codec: Codec, blocks: &[i64]) -> (Vec<u8>, Vec<usize>) {
    let schema = Schema::parse_str(SCHEMA).unwrap();
    let mut file = Writer::with_codec(&schema, vec![], codec).unwrap();
    file.flush().unwrap();
    let (mut id, mut ends) = (0_i64, vec![file.get_ref().len()]);
    for block in blocks {
        for _ in 0..*block {
            let note = (id % 3 > 0).then(|| format!("note {id}"));
            file.append_ser(Order { id, note }).unwrap();
            id += 1;
        }
        file.flush().unwrap();
        ends.push(file.get_ref().len());
    }
    (file.into_inner().unwrap(), ends)
}

fn file(bytes: &[u8]) -> PathBuf {
    let path = std::env::temp_dir().join(kit::new_name("objects"));
    std::fs::write(&path, bytes).unwrap();
    path
}

/// What a reader gives after a position, up to the end or an error.
async fn read<T: DeserializeOwned + Send>(
    path: &PathBuf,
    after: Option<Place>,
) -> (Vec<(Result<T, String>, Place)>, Result<()>) {
    let mut reader = match objects::<T>(path).open(after).await {
        Ok(reader) => reader,
        Err(e) => return (vec![], Err(e)),
    };
    let mut all = vec![];
    loop {
        match reader.next().await {
            Ok(Some((order, place))) => all.push((order.map_err(|e| e.to_string()), place)),
            Ok(None) => return (all, Ok(())),
            Err(e) => return (all, Err(e)),
        }
    }
}

#[tokio::test]
async fn whoever_goes_on_after_a_record_gets_the_others() {
    let codecs = [
        Codec::Null,
        Codec::Deflate(DeflateSettings::default()),
        Codec::Snappy,
        Codec::Zstandard(ZstandardSettings::default()),
    ];
    for codec in codecs {
        let path = file(&blocks(codec, &[1, 2, 70, 3]).0);
        let (all, ended) = read::<Order>(&path, None).await;
        ended.unwrap();
        let ids: Vec<_> = all
            .iter()
            .map(|(order, _)| order.as_ref().unwrap().id)
            .collect();
        assert_eq!(ids, Vec::from_iter(0..76));
        for (n, (_, place)) in all.iter().enumerate() {
            let (rest, ended) = read::<Order>(&path, Some(*place)).await;
            ended.unwrap();
            assert_eq!(rest, all[n + 1..], "{codec:?}");
        }
        std::fs::remove_file(path).unwrap();
    }
}

#[tokio::test]
async fn only_a_cut_between_two_blocks_is_not_noticed() {
    let (bytes, ends) = blocks(Codec::Null, &[1, 2, 70, 3]);
    for end in 0..=bytes.len() {
        let path = file(&bytes[..end]);
        let (_, ended) = read::<Order>(&path, None).await;
        assert_eq!(ended.is_ok(), ends.contains(&end), "{end}: {ended:?}");
        std::fs::remove_file(path).unwrap();
    }
}

#[tokio::test]
async fn a_broken_block_ends_the_step() {
    let (bytes, ends) = blocks(Codec::Null, &[1, 2, 3]);
    let mark = &bytes[bytes.len() - 16..];
    // The reader of the crate would take a block without a record for the end of the file.
    let empty = [&bytes[..ends[1]], &[0, 0], mark, &bytes[ends[1]..]].concat();
    let mut other = bytes.clone();
    other[ends[2] - 1] ^= 1;
    for (bytes, before) in [(empty, 1), (other, 1)] {
        let path = file(&bytes);
        let (all, ended) = read::<Order>(&path, None).await;
        assert_eq!(all.len(), before);
        ended.unwrap_err();
        std::fs::remove_file(path).unwrap();
    }
}

#[tokio::test]
async fn what_does_not_fit_the_type_is_a_bad_record() {
    let path = file(&blocks(Codec::Null, &[200, 100]).0);
    let (all, ended) = read::<Order<u8>>(&path, None).await;
    ended.unwrap();
    assert_eq!(all.len(), 300);
    for (n, (order, _)) in all.iter().enumerate() {
        assert_eq!(order.is_ok(), n < 256, "{n}: {order:?}");
    }
    let mut reader = objects::<Order<u8>>(&path)
        .open(Some(all[255].1))
        .await
        .unwrap();
    let (order, _) = reader.next().await.unwrap().unwrap();
    println!("{:?}", order.unwrap_err());
    std::fs::remove_file(path).unwrap();
}
