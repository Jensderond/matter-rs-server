//! Parses idl/controller-clusters-V1.6.0.0.matter, plus the vendor clusters of
//! idl/vendor-clusters.matter, into static Rust tables.
//! Focused extractor, not a general IDL parser: clusters, attributes,
//! commands, (request/response/plain) structs, events. Enum/bitmap blocks
//! are skipped. Unrecognized lines are ignored.

use std::fmt::Write as _;
use std::path::PathBuf;

/// code, name, input, output, timed
type Command = (u64, String, Option<String>, Option<String>, bool);

#[derive(Default)]
struct Cluster {
    name: String,
    code: u64,
    extends: bool,
    attrs: Vec<(u64, String, String, bool)>,      // code, name, ty, is_list
    cmds: Vec<Command>,
    structs: Vec<(String, Vec<Field>)>,
    events: Vec<(u64, String, Vec<Field>)>,
}

/// One "[qualifiers] type name[] = code;" declaration.
struct Field {
    code: u64,
    name: String,
    ty: String,
    is_list: bool,
    /// Entries a list must have, from "name[4]" or "name[0..16]".
    items: Option<(u64, u64)>,
    optional: bool,
    nullable: bool,
}

fn main() {
    println!("cargo:rerun-if-changed=idl/controller-clusters-V1.6.0.0.matter");
    println!("cargo:rerun-if-changed=idl/vendor-clusters.matter");
    println!("cargo:rerun-if-changed=build.rs");
    let src = std::fs::read_to_string("idl/controller-clusters-V1.6.0.0.matter").unwrap();
    let (mut clusters, globals) = parse(&src);
    let vendor = std::fs::read_to_string("idl/vendor-clusters.matter").unwrap();
    add_vendor_clusters(&mut clusters, parse(&vendor).0);
    let out = render(&clusters, &globals);
    let dest = PathBuf::from(std::env::var("OUT_DIR").unwrap()).join("tables.rs");
    std::fs::write(dest, out).unwrap();
}

/// "extend cluster" adds to a standard cluster, "cluster" is a new one.
fn add_vendor_clusters(clusters: &mut Vec<Cluster>, vendor: Vec<Cluster>) {
    for v in vendor {
        match (v.extends, clusters.iter_mut().find(|c| c.code == v.code)) {
            (true, Some(c)) => {
                c.attrs.extend(v.attrs);
                c.cmds.extend(v.cmds);
                c.structs.extend(v.structs);
                c.events.extend(v.events);
            }
            (false, None) => clusters.push(v),
            (true, None) => panic!("{} extends an unknown cluster", v.name),
            (false, Some(c)) => panic!("{} has the id of {}", v.name, c.name),
        }
    }
    clusters.sort_by_key(|c| c.code);
}

/// Decimal, or hexadecimal with a 0x prefix.
fn parse_code(s: &str) -> Option<u64> {
    let s = s.trim();
    match s.strip_prefix("0x") {
        Some(hex) => u64::from_str_radix(hex, 16).ok(),
        None => s.parse().ok(),
    }
}

/// "int8u level = 0;" / "optional nullable CharString<32> foo = 1;" /
/// "DeviceTypeStruct deviceTypeList[] = 0;" -> Field
fn parse_field(line: &str) -> Option<Field> {
    let line = line.trim().trim_end_matches(';');
    let (decl, code) = line.rsplit_once('=')?;
    let code = parse_code(code)?;
    let mut toks: Vec<&str> = decl.split_whitespace().collect();
    let (mut optional, mut nullable) = (false, false);
    // strip qualifiers from the front, keeping the two the encoder needs to
    // decide what a JSON null means. NB: "fabric_idx" is a *type* (the
    // Fabric Index data type), not a qualifier -- it must not be stripped,
    // or fields like "optional fabric_idx fabricIndex = 1;" lose their type
    // token and get dropped (toks.len() < 2 below).
    while let Some(q @ ("optional" | "nullable" | "readonly" | "fabric_sensitive")) = toks.first().copied() {
        optional |= q == "optional";
        nullable |= q == "nullable";
        toks.remove(0);
    }
    if toks.len() < 2 { return None; }
    let name_tok = toks[toks.len() - 1];
    let ty_tok = toks[toks.len() - 2];
    let (name, list) = match name_tok.strip_suffix(']').and_then(|s| s.split_once('[')) {
        Some((name, items)) => (name, Some(items)),
        None => (name_tok, None),
    };
    let items = list.filter(|s| !s.is_empty()).map(|s| {
        let (min, max) = s.split_once("..").unwrap_or((s, s));
        (min.parse().unwrap(), max.parse().unwrap())
    });
    // "octet_string<32>" -> "octet_string"
    let ty = ty_tok.split('<').next().unwrap_or(ty_tok).to_string();
    Some(Field { code, name: name.to_string(), ty, is_list: list.is_some(), items, optional, nullable })
}

/// -> (clusters, structs declared outside any cluster)
fn parse(src: &str) -> (Vec<Cluster>, Vec<(String, Vec<Field>)>) {
    let mut clusters: Vec<Cluster> = Vec::new();
    let mut globals: Vec<(String, Vec<Field>)> = Vec::new();
    let mut cur: Option<Cluster> = None;
    // (kind, name/code, fields) for the struct/event block being collected
    enum Block { Skip, Struct(String), Event(u64, String) }
    let mut block: Option<(Block, Vec<Field>)> = None;
    let mut depth_in_block = 0i32;

    for raw in src.lines() {
        let line = raw.trim();
        if line.starts_with("//") || line.starts_with("/*") || line.is_empty() { continue; }

        if let Some((kind, fields)) = block.as_mut() {
            if line.contains('{') { depth_in_block += 1; }
            if line.contains('}') {
                depth_in_block -= 1;
                if depth_in_block <= 0 {
                    let (kind, fields) = block.take().unwrap();
                    match (kind, cur.as_mut()) {
                        (Block::Struct(name), Some(c)) => c.structs.push((name, fields)),
                        (Block::Struct(name), None) => globals.push((name, fields)),
                        (Block::Event(code, name), Some(c)) => c.events.push((code, name, fields)),
                        (Block::Event(..), None) | (Block::Skip, _) => {}
                    }
                    continue;
                }
            }
            if !matches!(kind, Block::Skip) {
                if let Some(f) = parse_field(line) { fields.push(f); }
            }
            continue;
        }

        let words: Vec<&str> = line.split_whitespace().collect();
        if words.is_empty() { continue; }

        // cluster header: "[provisional|internal|deprecated]* cluster Name = N {"
        if let Some(pos) = words.iter().position(|w| *w == "cluster") {
            if words.get(pos + 2) == Some(&"=") && line.ends_with('{') {
                if let Some(c) = cur.take() { clusters.push(c); }
                cur = Some(Cluster {
                    name: words[pos + 1].to_string(),
                    code: parse_code(words[pos + 3].trim_end_matches('{')).unwrap_or(u64::MAX),
                    extends: words[..pos].contains(&"extend"),
                    ..Default::default()
                });
                continue;
            }
        }
        // Before the "inside a cluster" check: the IDL opens with global structs
        // that any cluster may use.
        if let Some(pos) = words.iter().position(|w| *w == "struct") {
            // "request struct X {" | "response struct X = 8 {" | "struct X {" | "fabric_scoped struct X {"
            let name = words.get(pos + 1).unwrap_or(&"").trim_end_matches('{').to_string();
            if line.ends_with('{') { block = Some((Block::Struct(name), Vec::new())); depth_in_block = 1; }
            continue;
        }
        let Some(c) = cur.as_mut() else { continue };

        if line == "}" { clusters.push(cur.take().unwrap()); continue; }

        if words.contains(&"enum") || words.contains(&"bitmap") {
            if line.ends_with('{') { block = Some((Block::Skip, Vec::new())); depth_in_block = 1; }
            continue;
        }
        if words.contains(&"event") {
            // "critical event StartUp = 0 {" | "fabric_sensitive info event access(read: administer) Foo = 0 {"
            // Qualifiers (critical/info/fabric_sensitive/provisional/...) and an
            // optional access(...) clause may appear between "event" and the
            // "Name = N {" part, so strip by literal split rather than fixed
            // word offsets.
            if line.ends_with('{') {
                let rest = line.split_once("event").map_or("", |(_, rest)| rest);
                let rest = strip_access(rest);
                let rest = rest.trim().trim_end_matches('{').trim();
                if let Some((name_part, code_part)) = rest.rsplit_once('=') {
                    if let Some(code) = parse_code(code_part) {
                        let name = name_part.trim().to_string();
                        block = Some((Block::Event(code, name), Vec::new()));
                        depth_in_block = 1;
                    }
                }
            }
            continue;
        }
        if words.contains(&"attribute") {
            // strip everything up to and including "attribute" and any "access(...)"
            // split_once, not split: "attributeList" contains the keyword too.
            let rest = line.split_once("attribute").map_or("", |(_, rest)| rest);
            let rest = strip_access(rest);
            if let Some(f) = parse_field(&rest) { c.attrs.push((f.code, f.name, f.ty, f.is_list)); }
            continue;
        }
        if let Some(pos) = words.iter().position(|w| *w == "command") {
            // "[timed|fabric]* command [access(...)] Name(Input?): Output = N;"
            let is_timed = words[..pos].contains(&"timed");
            let rest = line.split_once("command").map_or("", |(_, rest)| rest);
            let rest = strip_access(rest);
            if let Some(cap) = parse_command(&rest) {
                let (name, input, output, code) = cap;
                c.cmds.push((code, name, input, output, is_timed));
            }
            continue;
        }
    }
    if let Some(c) = cur.take() { clusters.push(c); }
    clusters.retain(|c| c.code != u64::MAX);
    clusters.sort_by_key(|c| c.code);
    clusters.dedup_by_key(|c| c.code);
    (clusters, globals)
}

/// remove an "access(...)" group anywhere in the fragment
fn strip_access(s: &str) -> String {
    if let Some(start) = s.find("access(") {
        if let Some(end) = s[start..].find(')') {
            let mut out = String::new();
            out.push_str(&s[..start]);
            out.push_str(&s[start + end + 1..]);
            return out;
        }
    }
    s.to_string()
}

/// " Name(Input): Output = N;" -> (name, input, output, code)
fn parse_command(s: &str) -> Option<(String, Option<String>, Option<String>, u64)> {
    let s = s.trim().trim_end_matches(';');
    let (sig, code) = s.rsplit_once('=')?;
    let code = parse_code(code)?;
    let (call, output) = sig.rsplit_once(':')?;
    let output = output.trim();
    let output = if output == "DefaultSuccess" { None } else { Some(output.to_string()) };
    let call = call.trim();
    let open = call.find('(')?;
    let name = call[..open].trim().to_string();
    let inner = call[open + 1..call.rfind(')')?].trim();
    let input = if inner.is_empty() { None } else { Some(inner.to_string()) };
    Some((name, input, output, code))
}

fn render(clusters: &[Cluster], globals: &[(String, Vec<Field>)]) -> String {
    let mut o = String::new();
    let esc = |s: &str| s.replace('"', "\\\"");
    let fields = |o: &mut String, fs: &[Field]| {
        for Field { code, name, ty, is_list, items, optional, nullable } in fs {
            writeln!(o, "        Field {{ code: {code}, name: \"{}\", ty: \"{}\", is_list: {is_list}, items: {items:?}, optional: {optional}, nullable: {nullable} }},", esc(name), esc(ty)).unwrap();
        }
    };
    let structs = |o: &mut String, ss: &[(String, Vec<Field>)]| {
        for (name, fs) in ss {
            writeln!(o, "    Struct {{ name: \"{}\", fields: &[", esc(name)).unwrap();
            fields(o, fs);
            writeln!(o, "    ] }},").unwrap();
        }
    };
    writeln!(o, "static GLOBAL_STRUCTS: &[Struct] = &[").unwrap();
    structs(&mut o, globals);
    writeln!(o, "];").unwrap();
    writeln!(o, "static CLUSTERS: &[Cluster] = &[").unwrap();
    for c in clusters {
        writeln!(o, "Cluster {{ code: {}, name: \"{}\", attributes: &[", c.code, esc(&c.name)).unwrap();
        for (code, name, ty, is_list) in &c.attrs {
            writeln!(o, "    Attr {{ code: {code}, name: \"{}\", ty: \"{}\", is_list: {is_list} }},", esc(name), esc(ty)).unwrap();
        }
        writeln!(o, "], commands: &[").unwrap();
        for (code, name, input, output, timed) in &c.cmds {
            let i = input.as_ref().map(|s| format!("Some(\"{}\")", esc(s))).unwrap_or("None".into());
            let out = output.as_ref().map(|s| format!("Some(\"{}\")", esc(s))).unwrap_or("None".into());
            writeln!(o, "    Cmd {{ code: {code}, name: \"{}\", input: {i}, output: {out}, is_timed: {timed} }},", esc(name)).unwrap();
        }
        writeln!(o, "], structs: &[").unwrap();
        structs(&mut o, &c.structs);
        writeln!(o, "], events: &[").unwrap();
        for (code, name, fs) in &c.events {
            writeln!(o, "    Event {{ code: {code}, name: \"{}\", fields: &[", esc(name)).unwrap();
            fields(&mut o, fs);
            writeln!(o, "    ] }},").unwrap();
        }
        writeln!(o, "] }},").unwrap();
    }
    writeln!(o, "];").unwrap();
    o
}
