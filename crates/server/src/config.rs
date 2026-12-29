use std::path::PathBuf;

use clap::Parser;

fn default_storage_path() -> PathBuf {
    dirs_next_home().join(".matter_server")
}

fn dirs_next_home() -> PathBuf {
    std::env::var_os("HOME").map(PathBuf::from).unwrap_or_else(|| PathBuf::from("."))
}

/// CLI compatible with matterjs-server's (docs/cli.md there). Out-of-scope
/// flags are accepted + warned + ignored so existing unit files keep starting.
#[derive(Debug, Parser)]
#[command(name = "matter-rs-server", version)]
pub struct Config {
    #[arg(long, env = "PORT", default_value_t = 5580)]
    pub port: u16,

    /// Repeatable, and (via `value_delimiter`) also comma-splittable within one
    /// occurrence — the latter is what lets `LISTEN_ADDRESS` carry more than one
    /// address, since env vars have no equivalent of repeating a flag.
    /// Empty -> bind all interfaces.
    #[arg(long = "listen-address", env = "LISTEN_ADDRESS", value_delimiter = ',')]
    pub listen_address: Vec<String>,

    /// Repeatable. A web origin (scheme://host[:port]) whose pages may use the WS
    /// API, next to the server's own.
    #[arg(long = "allowed-origin", value_parser = crate::origin::parse)]
    pub allowed_origin: Vec<String>,

    #[arg(long = "storage-path", env = "STORAGE_PATH", default_value_os_t = default_storage_path())]
    pub storage_path: PathBuf,

    #[arg(long = "vendorid", env = "VENDOR_ID", default_value_t = 0xFFF1)]
    pub vendor_id: u16,

    #[arg(long = "fabricid", env = "FABRIC_ID", default_value_t = 1)]
    pub fabric_id: u64,

    /// fatal|critical|error|warning|warn|notice|info|debug|verbose
    #[arg(long = "log-level", env = "LOG_LEVEL", default_value = "info")]
    pub log_level: String,

    #[arg(long = "log-file", env = "LOG_FILE")]
    pub log_file: Option<PathBuf>,

    #[arg(long = "primary-interface", env = "PRIMARY_INTERFACE")]
    pub primary_interface: Option<String>,

    #[arg(long = "default-fabric-label", env = "DEFAULT_FABRIC_LABEL")]
    pub default_fabric_label: Option<String>,

    /// No search for Thread border routers, and no diagnostics from them. Takes an
    /// optional value, like the environment variable does.
    #[arg(long = "disable-thread-diagnostics", env = "DISABLE_THREAD_DIAGNOSTICS", value_parser = parse_switch,
          num_args = 0..=1, default_value_t = false, default_missing_value = "true")]
    pub disable_thread_diagnostics: bool,

    /// The port of the OpenThread REST API on a border router.
    #[arg(long = "thread-rest-probe-port", env = "THREAD_REST_PROBE_PORT",
          default_value_t = matter_rs_controller::thread::diagnostics::DEFAULT_REST_PORT,
          value_parser = clap::value_parser!(u16).range(1..))]
    pub thread_rest_probe_port: u16,

    // ---- accepted-but-ignored (out of scope in v1; see design spec) ----
    #[arg(long = "bluetooth-adapter", env = "BLUETOOTH_ADAPTER", hide = true)]
    pub bluetooth_adapter: Option<u32>,
    #[arg(long = "ble-proxy", env = "BLE_PROXY", hide = true, default_value_t = false)]
    pub ble_proxy: bool,
    #[arg(long = "disable-ota", hide = true, default_value_t = false)]
    pub disable_ota: bool,
    #[arg(long = "ota-provider-dir", hide = true)]
    pub ota_provider_dir: Option<PathBuf>,
    #[arg(long = "disable-dashboard", hide = true, default_value_t = false)]
    pub disable_dashboard: bool,
    #[arg(long = "enable-test-net-dcl", hide = true, default_value_t = false)]
    pub enable_test_net_dcl: bool,
    #[arg(long = "production-mode", hide = true, default_value_t = false)]
    pub production_mode: bool,
}

/// The words matterjs-server takes for on and off, an empty value being off.
fn parse_switch(value: &str) -> Result<bool, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "" | "false" | "0" | "no" | "off" => Ok(false),
        _ => Err("expected true or false".into()),
    }
}

impl Config {
    /// Log one warning per supplied out-of-scope flag.
    pub fn warn_ignored(&self) {
        let mut ignored: Vec<&str> = Vec::new();
        if self.bluetooth_adapter.is_some() { ignored.push("--bluetooth-adapter"); }
        if self.ble_proxy { ignored.push("--ble-proxy"); }
        if self.disable_ota { ignored.push("--disable-ota"); }
        if self.ota_provider_dir.is_some() { ignored.push("--ota-provider-dir"); }
        if self.disable_dashboard { ignored.push("--disable-dashboard"); }
        if self.enable_test_net_dcl { ignored.push("--enable-test-net-dcl"); }
        if self.production_mode { ignored.push("--production-mode"); }
        for flag in ignored {
            tracing::warn!("{flag} is not supported by matter-rs-server v1 and is ignored");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    /// Every env var a `Config` field can bind to. `defaults_match_node_server`
    /// in particular passes no CLI args at all, so it reads whichever of these
    /// happen to be set in the ambient process — a CI runner exporting `PORT`
    /// for its own purposes would otherwise silently break that test's
    /// assertions with no connection to the runner's `PORT` at all.
    const CONFIG_ENV_VARS: &[&str] = &[
        "PORT",
        "LISTEN_ADDRESS",
        "STORAGE_PATH",
        "VENDOR_ID",
        "FABRIC_ID",
        "LOG_LEVEL",
        "LOG_FILE",
        "PRIMARY_INTERFACE",
        "DEFAULT_FABRIC_LABEL",
        "BLUETOOTH_ADAPTER",
        "BLE_PROXY",
        "DISABLE_THREAD_DIAGNOSTICS",
        "THREAD_REST_PROBE_PORT",
    ];

    /// Clears every `Config` env binding, then runs `f` while holding
    /// `crate::test_env`'s crate-wide lock. That lock — not one local to this
    /// module — is what actually closes the race: this crate's `--lib` test
    /// binary also contains `logging`'s tests, one of which writes
    /// `RUST_LOG`, and a module-local mutex
    /// would do nothing to serialize against those. See `crate::test_env` for
    /// the full rationale.
    fn with_clean_env<T>(f: impl FnOnce() -> T) -> T {
        let _guard = crate::test_env::lock();
        for key in CONFIG_ENV_VARS {
            std::env::remove_var(key);
        }
        f()
    }

    #[test]
    fn defaults_match_node_server() {
        with_clean_env(|| {
            let c = Config::try_parse_from(["matter-rs-server"]).unwrap();
            assert_eq!(c.port, 5580);
            assert_eq!(c.vendor_id, 0xFFF1);
            assert_eq!(c.fabric_id, 1);
            assert_eq!(c.log_level, "info");
            assert!(c.listen_address.is_empty());
            assert!(c.storage_path.ends_with(".matter_server"));
        });
    }

    #[test]
    fn parses_node_server_style_invocation() {
        with_clean_env(|| {
            let c = Config::try_parse_from([
                "matter-rs-server",
                "--storage-path", "/var/lib/matter-rs-server",
                "--port", "5581",
                "--listen-address", "127.0.0.1",
                "--listen-address", "::1",
                "--log-level", "debug",
            ])
            .unwrap();
            assert_eq!(c.port, 5581);
            assert_eq!(c.listen_address, vec!["127.0.0.1", "::1"]);
            assert_eq!(c.storage_path, std::path::PathBuf::from("/var/lib/matter-rs-server"));
        });
    }

    #[test]
    fn legacy_out_of_scope_flags_parse_and_are_ignored() {
        with_clean_env(|| {
            // An existing matterjs-server unit file must never fail to start.
            let c = Config::try_parse_from([
                "matter-rs-server",
                "--bluetooth-adapter", "0",
                "--ble-proxy",
                "--disable-ota",
                "--ota-provider-dir", "/tmp/ota",
                "--disable-dashboard",
                "--enable-test-net-dcl",
                "--production-mode",
            ])
            .unwrap();
            assert!(c.ble_proxy); // captured, warned about at startup, never acted on
        });
    }

    #[test]
    fn allowed_origin_is_repeatable_and_validated() {
        with_clean_env(|| {
            let c = Config::try_parse_from([
                "matter-rs-server",
                "--allowed-origin", "http://ha.local:8123/",
                "--allowed-origin", "https://ha.example",
            ])
            .unwrap();
            assert_eq!(c.allowed_origin, vec!["http://ha.local:8123", "https://ha.example"]);
            assert!(Config::try_parse_from(["matter-rs-server", "--allowed-origin", "ha.local"]).is_err());
        });
    }

    #[test]
    fn thread_flags_parse_like_node_server() {
        with_clean_env(|| {
            let parse = |args: &[&str]| Config::try_parse_from([&["matter-rs-server"], args].concat());
            let c = parse(&[]).unwrap();
            assert_eq!((c.disable_thread_diagnostics, c.thread_rest_probe_port), (false, 8081));
            // Bare, also with another flag behind it, and with a value.
            assert!(parse(&["--disable-thread-diagnostics", "--port", "1"]).unwrap().disable_thread_diagnostics);
            assert!(!parse(&["--disable-thread-diagnostics", "off"]).unwrap().disable_thread_diagnostics);
            assert!(parse(&["--disable-thread-diagnostics=maybe"]).is_err());
            assert_eq!(parse(&["--thread-rest-probe-port", "80"]).unwrap().thread_rest_probe_port, 80);
            assert!(parse(&["--thread-rest-probe-port", "0"]).is_err());

            std::env::set_var("THREAD_REST_PROBE_PORT", "8082");
            for (value, disabled) in [("Yes", true), ("1", true), ("", false), ("0", false)] {
                std::env::set_var("DISABLE_THREAD_DIAGNOSTICS", value);
                let c = parse(&[]).unwrap();
                assert_eq!((c.disable_thread_diagnostics, c.thread_rest_probe_port), (disabled, 8082), "{value:?}");
            }
            std::env::remove_var("DISABLE_THREAD_DIAGNOSTICS");
            std::env::remove_var("THREAD_REST_PROBE_PORT");
        });
    }

    #[test]
    fn listen_address_env_accepts_comma_separated_list() {
        // Env vars can't repeat a flag the way argv can, so `LISTEN_ADDRESS`
        // needs `value_delimiter` to carry more than one address at all.
        with_clean_env(|| {
            std::env::set_var("LISTEN_ADDRESS", "127.0.0.1,::1");
            let c = Config::try_parse_from(["matter-rs-server"]).unwrap();
            assert_eq!(c.listen_address, vec!["127.0.0.1", "::1"]);
            std::env::remove_var("LISTEN_ADDRESS");
        });
    }
}
