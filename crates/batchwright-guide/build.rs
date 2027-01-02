//! Makes a module of each example in the documentation that needs a database. The doctests of the crate only compile these.
//!
//! An example stays as it is printed, with two exceptions: everything in it is `pub`, and its database and its file are those of the
//! test. So whoever breaks an example hears of it here.

use std::fmt::Write as _;
use std::path::PathBuf;
use std::{env, fs};

/// The pages, and how the tests call them.
const PAGES: &[(&str, &str)] = &[
    ("readme", "README.md"),
    ("first_job", "crates/batchwright/src/guide/first_job.md"),
    (
        "table_to_table",
        "crates/batchwright/src/guide/table_to_table.md",
    ),
    ("sending", "crates/batchwright/src/guide/sending.md"),
    ("settings", "crates/batchwright/src/guide/settings.md"),
    ("running", "crates/batchwright/src/guide/running.md"),
    (
        "from_spring_batch",
        "crates/batchwright/src/guide/from_spring_batch.md",
    ),
];

/// The code whose documentation has such examples.
const CODE: &[(&str, &str)] = &[
    ("start", "crates/batchwright/src/lib.rs"),
    ("reading", "crates/batchwright/src/chunk.rs"),
    ("postgres", "crates/batchwright/src/postgres.rs"),
    ("postgres_each", "crates/batchwright/src/postgres/each.rs"),
    ("postgres_rows", "crates/batchwright/src/postgres/rows.rs"),
    ("mysql", "crates/batchwright/src/mysql.rs"),
    ("mysql_each", "crates/batchwright/src/mysql/each.rs"),
    ("mysql_rows", "crates/batchwright/src/mysql/rows.rs"),
    ("mysql_tx", "crates/batchwright/src/mysql/tx.rs"),
    ("mongodb", "crates/batchwright/src/mongodb.rs"),
    (
        "mongodb_documents",
        "crates/batchwright/src/mongodb/documents.rs",
    ),
];

/// Programs in files of their own, to which the guide leads.
const PROGRAMS: &[&str] = &[
    "import_postgres",
    "import_mysql",
    "import_mongodb",
    "operate_postgres",
];

/// An example, and what it is about: the heading above it, or the function that it belongs to.
struct Example {
    about: String,
    code: String,
}

fn main() {
    let root = env::var("CARGO_MANIFEST_DIR").expect("cargo says where");
    let root = PathBuf::from(root).join("../..");
    println!("cargo::rerun-if-changed=build.rs");
    let read = |file: &str| {
        let path = root.join(file);
        println!("cargo::rerun-if-changed={}", path.display());
        fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
    };

    let mut modules = String::new();
    let mut programs = String::new();
    let mut add = |page: &str, examples: Vec<Example>| {
        let mut names: Vec<String> = vec![];
        modules += &format!("#[allow(warnings, clippy::all)]\npub mod {page} {{\n");
        for Example { about, code } in examples {
            if !needs_a_database(&code) {
                continue;
            }
            // The second one under the same heading is called `.._2`.
            let others = names.iter().filter(|name| **name == about).count();
            let name = match others {
                0 => about.clone(),
                others => format!("{about}_{}", others + 1),
            };
            names.push(about);
            if code.contains("fn main() -> ExitCode") {
                programs += &format!("    (\"{page}::{name}\", {page}::{name}::main),\n");
            }
            let code = in_this_crate(&code);
            modules += &format!("pub mod {name} {{\n{code}\n}}\n");
        }
        modules += "}\n";
    };
    for (page, file) in PAGES {
        add(page, in_markdown(&read(file)));
    }
    for (page, file) in CODE {
        add(page, in_code(&read(file)));
    }
    for name in PROGRAMS {
        let code = read(&format!("crates/batchwright/examples/{name}.rs"));
        // What a program says about itself at its top cannot stand inside of a module.
        let code = code.lines().filter(|line| !line.starts_with("//!"));
        let code = code.collect::<Vec<_>>().join("\n");
        let about = "program".into();
        add(name, vec![Example { about, code }]);
    }

    let mut all = modules;
    all += "/// The whole programs, and where they stand.\n";
    all += "pub const PROGRAMS: &[(&str, fn() -> std::process::ExitCode)] = &[\n";
    write!(all, "{programs}];\n").expect("it is a text");
    let out = env::var("OUT_DIR").expect("cargo says where");
    fs::write(PathBuf::from(out).join("examples.rs"), all).expect("it cannot be written");
}

/// Nobody can use a database without one of these.
fn needs_a_database(code: &str) -> bool {
    let drivers = ["postgres::", "mysql::", "mongodb::", "sqlx::"];
    drivers.iter().any(|driver| code.contains(driver))
}

/// The examples that the doctests only compile. They run the others themselves.
fn in_markdown(text: &str) -> Vec<Example> {
    let mut examples = vec![];
    let mut about = "top".to_owned();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        if let Some(language) = line.trim_start().strip_prefix("```") {
            let code = (&mut lines).take_while(|line| !line.trim_start().starts_with("```"));
            // rustdoc leaves these lines out, but compiles them.
            let code = code.map(|line| match line.trim_end() {
                "#" => "",
                line => line.strip_prefix("# ").unwrap_or(line),
            });
            let code = code.collect::<Vec<_>>().join("\n");
            if ["no_run", "rust,no_run"].contains(&language) {
                let about = about.clone();
                examples.push(Example { about, code });
            }
        } else if line.starts_with('#') {
            about = as_name(line.trim_start_matches('#').trim());
        }
    }
    examples
}

fn as_name(heading: &str) -> String {
    let letters = heading.chars().map(|c| match c.is_ascii_alphanumeric() {
        true => c.to_ascii_lowercase(),
        false => '_',
    });
    letters.collect()
}

fn in_code(text: &str) -> Vec<Example> {
    let mut examples = vec![];
    let mut add = |about: &str, documentation: &[&str]| {
        for example in in_markdown(&documentation.join("\n")) {
            let about = about.into();
            examples.push(Example { about, ..example });
        }
    };
    // That of the file itself. In `lib.rs` the features decide what the example begins with.
    let of_the_file = text.lines().filter_map(|line| match line.trim() {
        r#"doc = "```no_run""# => Some("```no_run"),
        _ => documentation("//!", line),
    });
    add("module", &of_the_file.collect::<Vec<_>>());

    let mut above = vec![];
    for line in text.lines() {
        if let Some(line) = documentation("///", line) {
            above.push(line);
            continue;
        }
        let words = line.trim().strip_prefix("pub ").unwrap_or_default();
        let name = words
            .split(|c: char| !c.is_alphanumeric() && c != '_')
            .find(|word| !["async", "const", "enum", "fn", "struct", "trait"].contains(word));
        if let Some(name) = name.filter(|name| !name.is_empty()) {
            add(&name.to_lowercase(), &above);
        }
        // Its attributes stand between the documentation and the function.
        if !line.trim().starts_with("#[") {
            above.clear();
        }
    }
    examples
}

fn documentation<'a>(begins: &str, line: &'a str) -> Option<&'a str> {
    let line = line.trim_start().strip_prefix(begins)?;
    Some(line.strip_prefix(' ').unwrap_or(line))
}

/// The example with everything `pub`, and with the database and the folder of the test.
fn in_this_crate(code: &str) -> String {
    let code = code.replace("#[cfg(feature = \"postgres\")] ", "");
    let mut out = String::new();
    let mut in_struct = false;
    for line in code.lines() {
        let line = with_places(line);
        let words = [
            "async fn ",
            "const ",
            "enum ",
            "fn ",
            "mod ",
            "static ",
            "struct ",
            "type ",
        ];
        // A short one has its attribute in the same line.
        let (attribute, item) = match line.find(")] ") {
            Some(end) if line.starts_with("#[") => line.split_at(end + 3),
            _ => ("", &*line),
        };
        let is_item = words.iter().any(|word| item.starts_with(word));
        in_struct |= item.starts_with("struct ") && item.contains('{');
        out += attribute;
        out += if is_item { "pub " } else { "" };
        out += &if in_struct {
            with_public_fields(item)
        } else {
            item.to_owned()
        };
        out += "\n";
        in_struct &= !item.contains('}');
    }
    out
}

/// Each name in front of a single colon is one of a field.
fn with_public_fields(line: &str) -> String {
    let mut out = String::new();
    let mut rest = line;
    while let Some(at) = rest.find(": ") {
        let (before, after) = rest.split_at(at + 2);
        let name = before.trim_end_matches(": ");
        let begins = name
            .rfind(|c: char| !c.is_alphanumeric() && c != '_')
            .map_or(0, |at| at + 1);
        let (before, name) = name.split_at(begins);
        out += &format!("{before}pub {name}: ");
        rest = after;
    }
    out + rest
}

fn with_places(line: &str) -> String {
    let mut line = line.to_owned();
    for scheme in ["postgres", "mysql", "mongodb"] {
        if let Some(begins) = line.find(&format!("\"{scheme}://")) {
            let length = line[begins + 1..].find('"').expect("the text has an end");
            line.replace_range(begins..begins + length + 2, "&crate::address()");
        }
    }
    // In MongoDB the name of the database is an argument of its own.
    for (begins, name) in [("(", "shop"), (", ", "shop"), (", ", "batchwright")] {
        line = line.replace(
            &format!("{begins}\"{name}\")"),
            &format!("{begins}&crate::name())"),
        );
    }
    line.replace("\"orders.csv\"", "&crate::file(\"orders.csv\")")
}
