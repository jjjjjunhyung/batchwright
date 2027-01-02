use super::*;

/// All that a file can have without being wrong.
const ALL_SORTS: &str = "\u{feff}<?xml version='1.0' encoding=\"utf-8\" standalone='yes'?>\r
<!-- <orders> --><?go on?><!DOCTYPE orders [<!ELEMENT order ANY>]>\r
<x:orders xmlns:x=\"urn:x\" note='a > b'>\r
  <order id=\"1\"><text>one</text></order>
  <!-- <order id=\"0\"/> -->
  <order id=\"2\" note=\"/> &gt;\"><text>a &amp; b &#x41;</text></order><order id=\"3\"/>
  <?go on?><order id='4'  ><order>inside</order><text><![CDATA[</order>]]></text></order  >
  <order id=\"5\"><text>\u{d55c}\u{ae00}</text></order></x:orders >
<!-- over -->\r
";

fn file(text: impl AsRef<[u8]>) -> PathBuf {
    let path = std::env::temp_dir().join(kit::new_name("elements"));
    std::fs::write(&path, text).unwrap();
    path
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct Order {
    #[serde(rename = "@id")]
    id: i64,
    #[serde(rename = "@note")]
    note: Option<String>,
    text: Option<String>,
}

/// What a reader gives after a position, up to the end or an error.
async fn read(path: &PathBuf, after: Option<Place>) -> (Vec<(String, Place)>, Result<()>) {
    let source = elements::<Order>(path);
    let mut reader = match source.open(after).await {
        Ok(reader) => reader,
        Err(e) => return (vec![], Err(e)),
    };
    let mut all = vec![];
    loop {
        match reader.next().await {
            Ok(Some((Ok(order), place))) => all.push((
                format!("{} {:?} {:?}", order.id, order.note, order.text),
                place,
            )),
            Ok(Some((Err(e), place))) => all.push((e.to_string(), place)),
            Ok(None) => return (all, Ok(())),
            Err(e) => return (all, Err(e)),
        }
    }
}

#[tokio::test]
async fn whoever_goes_on_after_a_record_gets_the_others() {
    let path = file(ALL_SORTS);
    let (all, ended) = read(&path, None).await;
    ended.unwrap();
    let texts: Vec<_> = all.iter().map(|(text, _)| &**text).collect();
    let expected = [
        r#"1 None Some("one")"#,
        r#"2 Some("/> >") Some("a & b A")"#,
        "3 None None",
        r#"4 None Some("</order>")"#,
        "5 None Some(\"\u{d55c}\u{ae00}\")",
    ];
    assert_eq!(texts, expected);
    for (n, (_, place)) in all.iter().enumerate() {
        let (rest, ended) = read(&path, Some(place.clone())).await;
        ended.unwrap();
        assert_eq!(rest, all[n + 1..]);
    }
}

#[tokio::test]
async fn a_file_that_was_cut_off_has_no_end() {
    let whole = ALL_SORTS.find("</x:orders >").unwrap() + "</x:orders >".len();
    for end in 0..=whole {
        let path = file(&ALL_SORTS.as_bytes()[..end]);
        let (_, ended) = read(&path, None).await;
        assert_eq!(ended.is_ok(), end == whole, "{end}: {ended:?}");
        std::fs::remove_file(path).unwrap();
    }
}

#[tokio::test]
async fn what_is_no_record_ends_the_step() {
    for text in [
        "<a><b id='1'/></a><a><b id='2'/></a>",
        "<a><b id='1'/></a>\n<?xml version='1.0'?><a><b id='2'/></a>",
        "<a><b id='1'/></a> and more",
        "<a><b id='1'/>, <b id='2'/></a>",
        "<a><b id='1'/></c>",
        "<a><b id='1'></a>",
        "<a><b id='1'/>&amp;</a>",
        "",
        "id,customer",
        "<?xml version='1.0' encoding='EUC-KR'?><a/>",
    ] {
        let path = file(text);
        let (all, ended) = read(&path, None).await;
        println!("{text}: {all:?} {ended:?}");
        ended.unwrap_err();
    }
}

#[tokio::test]
async fn a_record_has_a_limit_and_the_file_has_none() {
    let record = |mb: usize| format!("<b id='1'><text>{}</text></b>", "x".repeat(mb << 20));
    for (sizes, expected) in [([40, 40], 2), ([1, 65], 1)] {
        let path = file(format!("<a>{}</a>", sizes.map(record).concat()));
        let mut reader = elements::<Order>(&path).open(None).await.unwrap();
        let mut records = 0;
        let ended = loop {
            match reader.next().await {
                Ok(Some(_)) => records += 1,
                Ok(None) => break Ok(()),
                Err(error) => break Err(error),
            }
        };
        assert_eq!((records, ended.is_ok()), (expected, expected == 2));
        std::fs::remove_file(path).unwrap();
    }
}

/// No value changes without a word, but for a field that the type does not know.
#[tokio::test]
async fn what_the_parser_makes_of_a_text() {
    for (text, expected) in [
        (
            "<b id='1'><text>  two  words </text></b>",
            Ok("  two  words "),
        ),
        (
            "<x:b id='1'><x:text>a prefix</x:text></x:b>",
            Ok("a prefix"),
        ),
        ("<b id='1'><text>a<!-- no -->b</text></b>", Ok("ab")),
        ("<b id='1'><text/></b>", Ok("")),
        (
            "<b id='1'><text>&c;</text></b>",
            Err("unrecognized entity `c`"),
        ),
        (
            "<b id='1'><text>one</text><text>two</text></b>",
            Err("duplicate field"),
        ),
        ("<b id='1'><text>a <i>tag</i></text></b>", Err("<i>")),
    ] {
        let path = file(format!(
            "<!DOCTYPE a [<!ENTITY c 'Kim'>]><a xmlns:x='urn:x'>{text}</a>"
        ));
        let mut reader = elements::<Order>(&path).open(None).await.unwrap();
        let (order, _) = reader.next().await.unwrap().expect(text);
        match (order, expected) {
            (Ok(order), Ok(expected)) => assert_eq!(order.text.as_deref(), Some(expected)),
            (Err(error), Err(part)) => {
                let why = Error::new(ErrorKind::Function, "").because(error);
                assert!(format!("{why:?}").contains(part), "{why:?}");
            }
            (order, expected) => panic!("{text}: {order:?}, and not {expected:?}"),
        }
        assert!(reader.next().await.unwrap().is_none());
        std::fs::remove_file(path).unwrap();
    }
}
