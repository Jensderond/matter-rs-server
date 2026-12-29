use std::path::PathBuf;

use clap::Parser;

fn default_storage_path() -> PathBuf {
    dirs_next_home().join(".matter_server")
}

fn dirs_next_home() -> PathBuf {
    std::env::var_os("HOME").map(PathBuf::from).unwrap_or_else(|| PathBuf::from("."))
}

/// `--bluetooth-adapter`, off if `None`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Adapter(pub Option<u32>);

/// The values of matterjs-server, where "off" is a value too.
fn parse_adapter(value: &str) -> Result<Adapter, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "" | "false" | "no" | "off" => Ok(Adapter(None)),
        "true" | "yes" | "on" => {
            Err("needs the HCI ID of the adapter (e.g. 0 for hci0)".into())
        }
        id => id.parse().map(|id| Adapter(Some(id))).map_err(|_| "expected a number, as in 0 for hci0".into()),
    }
}

fn parse_switch(value: &str) -> Result<bool, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "" | "false" | "0" | "no" | "off" => Ok(false),
        _ => Err("expected true or false".into()),
    }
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

    /// Pair new devices with this host's Bluetooth: the <N> of hciN. Linux only.
    // Not an `Option`, which clap would take for an optional flag without "off".
    #[arg(long = "bluetooth-adapter", env = "BLUETOOTH_ADAPTER", value_name = "N",
          default_value = "", hide_default_value = true, value_parser = parse_adapter)]
    pub bluetooth_adapter: Adapter,

    /// Pair new devices with the Bluetooth of other programs, such as Home Assistant,
    /// which connect to /ble. Wins over --bluetooth-adapter.
    #[arg(long = "ble-proxy", env = "BLE_PROXY", value_name = "BOOL", num_args = 0..=1,
          default_value = "false", default_missing_value = "true", hide_default_value = true,
          value_parser = parse_switch, action = clap::ArgAction::Set)]
    pub ble_proxy: bool,

    // ---- accepted-but-ignored (out of scope in v1; see design spec) ----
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

impl Config {
    /// Log one warning per supplied out-of-scope flag.
    pub fn warn_ignored(&self) {
        let mut ignored: Vec<&str> = Vec::new();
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
                "--disable-ota",
                "--ota-provider-dir", "/tmp/ota",
                "--disable-dashboard",
                "--enable-test-net-dcl",
                "--production-mode",
            ])
            .unwrap();
            assert!(c.disable_ota); // captured, warned about at startup, never acted on
        });
    }

    #[test]
    fn bluetooth_flags_take_the_values_of_matterjs_server() {
        with_clean_env(|| {
            let parse = |args: &[&str]| {
                let args = ["matter-rs-server"].iter().chain(args);
                Config::try_parse_from(args).map(|c| (c.ble_proxy, c.bluetooth_adapter.0)).map_err(|e| e.to_string())
            };
            assert_eq!(parse(&[]).unwrap(), (false, None));
            assert_eq!(parse(&["--ble-proxy", "--bluetooth-adapter", "1"]).unwrap(), (true, Some(1)));
            assert_eq!(parse(&["--ble-proxy", "off", "--bluetooth-adapter=false"]).unwrap(), (false, None));
            assert!(parse(&["--bluetooth-adapter", "on"]).unwrap_err().contains("0 for hci0"));
            assert!(parse(&["--bluetooth-adapter", "hci0"]).is_err());
            assert!(parse(&["--ble-proxy", "maybe"]).is_err());

            std::env::set_var("BLE_PROXY", "1");
            std::env::set_var("BLUETOOTH_ADAPTER", "");
            assert_eq!(parse(&[]).unwrap(), (true, None));
            std::env::remove_var("BLE_PROXY");
            std::env::remove_var("BLUETOOTH_ADAPTER");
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
