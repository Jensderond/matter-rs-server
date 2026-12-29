//! Read-only readers for matter.js's two plain key-value formats, both older
//! than the WAL (matter.js v0.17.9, packages/nodejs/src/storage/fs/):
//!
//! - `file`: one file per value, named `<context>.<key>` and URI-encoded, holding
//!   the value as JSON. What matterjs-server wrote before 0.7.0, at first without
//!   a `driver.json`.
//! - `json`: the whole namespace in one `storage.json`.
//!
//! As in the WAL reader, what cannot be parsed is an error, where matter.js warns
//! and goes on without the value.

use std::path::Path;

use percent_encoding::percent_decode_str;
use serde_json::Value;

use crate::jsdb::{read_bytes, Data, JsdbError};

/// Next to the values, but none (`BaseStorageDriver.RESERVED_FILENAMES`).
const RESERVED: &[&str] = &["driver.json", "matter.lock", "matter.pid"];

pub const JSON_FILE: &str = "storage.json";

/// The serde category and position only: serde can quote a value, which here may
/// be key material.
pub fn parse_error(e: &serde_json::Error) -> String {
    format!("{:?} error at line {} column {}", e.classify(), e.line(), e.column())
}

/// The names of the value files in `dir`. Leaves out the temporary file of a write
/// that never finished, which matter.js deletes on its next start.
pub fn value_files(dir: &Path) -> Result<Vec<String>, JsdbError> {
    let io = |source| JsdbError::Io { path: dir.to_path_buf(), source };
    let mut names = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(io)? {
        let entry = entry.map_err(io)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let is_file = entry.file_type().map_err(io)?.is_file();
        if is_file && !RESERVED.contains(&name.as_str()) && !name.ends_with(".tmp") {
            names.push(name);
        }
    }
    Ok(names)
}

pub fn load_files(dir: &Path) -> Result<Data, JsdbError> {
    let mut data = Data::new();
    for name in value_files(dir)? {
        let path = dir.join(&name);
        let bad = |reason: String| JsdbError::BadValueFile { path: path.clone(), reason };
        let full_key = percent_decode_str(&name)
            .decode_utf8()
            .map_err(|_| bad("the file name is not a URI-encoded key".to_string()))?;
        // A key without a context is at the root, whose context name is empty.
        let (context, key) = full_key.rsplit_once('.').unwrap_or(("", &full_key));
        let value: Value = serde_json::from_slice(&read_bytes(&path)?).map_err(|e| bad(parse_error(&e)))?;
        data.entry(context.to_string()).or_default().insert(key.to_string(), value);
    }
    Ok(data)
}

pub fn load_json(dir: &Path) -> Result<Data, JsdbError> {
    let path = dir.join(JSON_FILE);
    serde_json::from_slice(&read_bytes(&path)?)
        .map_err(|e| JsdbError::BadValueFile { path, reason: parse_error(&e) })
}

#[cfg(test)]
mod tests {
    use crate::jsdb::{JsDb, JsdbError};
    use serde_json::json;

    #[test]
    fn a_file_store_is_split_into_contexts_and_keys() {
        let d = tempfile::tempdir().unwrap();
        let write = |name: &str, body: &str| std::fs::write(d.path().join(name), body).unwrap();
        write("driver.json", r#"{"kind":"file","type":"kv"}"#);
        write("matter.lock", "123");
        write("nodes.peer1.endpoints.0.62.1", "[1]");
        write("fabrics.fabrics", r#"[{"fabricId":"{\"__object__\":\"BigInt\",\"__value__\":\"1\"}"}]"#);
        write("values.a%20b%2Ec", "true"); // ends up as context "values.a b"
        write("toplevel", "7");
        write("fabrics.fabrics.tmp", "[{\"half"); // an interrupted write
        let db = JsDb::open_namespace(d.path()).unwrap();
        assert_eq!(db.field("nodes.peer1.endpoints.0.62", "1"), Some(&json!([1])));
        let id = &db.field("fabrics", "fabrics").unwrap()[0]["fabricId"];
        assert_eq!(crate::decode::as_u64(id), Ok(1), "tags must survive as they are");
        assert_eq!(db.field("values.a b", "c"), Some(&json!(true)));
        assert_eq!(db.field("", "toplevel"), Some(&json!(7)));
        assert_eq!(db.context_keys().count(), 4);

        // Before driver.json existed, a directory with values was a `file` store.
        std::fs::remove_file(d.path().join("driver.json")).unwrap();
        assert!(JsDb::open_namespace(d.path()).unwrap().get("fabrics").is_some());
    }

    #[test]
    fn a_json_store_is_one_file() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("driver.json"), r#"{"kind":"json"}"#).unwrap();
        std::fs::write(d.path().join("storage.json"), r#"{"values":{"nextNodeId":4}}"#).unwrap();
        let read = || JsDb::open_namespace(d.path()).unwrap().field("values", "nextNodeId").cloned();
        assert_eq!(read(), Some(json!(4)));
        std::fs::remove_file(d.path().join("driver.json")).unwrap();
        assert_eq!(read(), Some(json!(4)));
    }

    #[test]
    fn a_broken_value_is_an_error_that_does_not_quote_it() {
        let secret = "5ec7".repeat(16);
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("certificates.rootKeyPair");
        std::fs::write(&path, format!("\"{secret}")).unwrap();
        let err = JsDb::open_namespace(d.path()).unwrap_err();
        assert!(matches!(err, JsdbError::BadValueFile { .. }), "{err}");
        assert!(err.to_string().contains("certificates.rootKeyPair"), "{err}");
        assert!(!err.to_string().contains("5ec7"), "{err}");

        std::fs::remove_file(&path).unwrap();
        std::fs::write(d.path().join("storage.json"), format!("{{\"certificates\":\"{secret}\"}}")).unwrap();
        let err = JsDb::open_namespace(d.path()).unwrap_err();
        assert!(!err.to_string().contains("5ec7"), "{err}");
    }

    #[test]
    fn a_sqlite_store_says_how_to_convert_it() {
        let root = tempfile::tempdir().unwrap();
        let ns = root.path().join("server-1-fff1");
        std::fs::create_dir_all(&ns).unwrap();
        std::fs::write(ns.join("driver.json"), r#"{"kind":"sqlite","type":"kv"}"#).unwrap();
        let err = JsDb::open_store(root.path()).unwrap_err();
        assert!(matches!(err, JsdbError::Sqlite { .. }), "{err}");
        assert!(err.to_string().contains("MATTER_STORAGE_DRIVER"), "{err}");

        // The older place: a database next to where the directory would be.
        std::fs::remove_dir_all(&ns).unwrap();
        std::fs::write(root.path().join("server-1-fff1.db"), b"SQLite format 3").unwrap();
        assert!(matches!(JsDb::open_store(root.path()), Err(JsdbError::Sqlite { .. })));
    }
}
