//! `--import-matterjs`: the migration of `matter-rs-migrate`, done by the server
//! itself before its first start. For containers, whose image has no shell to run
//! that tool in.

use std::path::Path;

use matter_rs_migrate::{run, Options, Report};

/// Import the matterjs-server store in `source`, unless `storage` has a fabric
/// already. Every error must keep the server from starting: the stack would create
/// a new, empty fabric, and the next start would then take that for the import.
///
/// `server.json` is the last file an import writes, so an interrupted one is
/// simply done again.
pub fn import_once(source: &Path, storage: &Path) -> Result<(), String> {
    let server_json = storage.join("server.json");
    if server_json.try_exists().map_err(|e| refusal(&format!("cannot read {}: {e}", server_json.display())))? {
        tracing::info!(
            "not importing from {}: {} already has a fabric. --import-matterjs can be removed",
            source.display(),
            storage.display()
        );
        return Ok(());
    }

    tracing::info!("importing the matterjs-server store in {}", source.display());
    let options = |write| Options { from: source.into(), to: storage.into(), write };
    // First without writing. The tool leaves a store without devices to whoever
    // reads its report, and here nobody does.
    let report = run(&options(false)).map_err(|e| refusal(&e.to_string()))?;
    if !report.ok() {
        log(&report);
        return Err(refusal("a check of the imported fabric failed, see the log above"));
    }
    if report.nodes.is_empty() {
        return Err(refusal(&format!(
            "the store in {} holds no paired devices, so it is probably not the one matterjs-server uses",
            source.display()
        )));
    }
    let report = run(&options(true)).map_err(|e| refusal(&e.to_string()))?;
    log(&report);
    match report.wrote {
        Some(_) => Ok(()),
        None => Err(refusal("the store changed during the import, so matterjs-server is still running on it")),
    }
}

fn log(report: &Report) {
    for line in report.to_string().lines().filter(|l| !l.is_empty()) {
        match line.starts_with("WARNING") {
            true => tracing::warn!("import: {line}"),
            false => tracing::info!("import: {line}"),
        }
    }
}

fn refusal(reason: &str) -> String {
    format!(
        "--import-matterjs failed: {reason}. Not starting, because that would create a new fabric without your \
         devices. To do that on purpose, start without --import-matterjs"
    )
}
