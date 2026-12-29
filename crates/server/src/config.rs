use std::path::PathBuf;

use clap::Parser;

fn default_storage_path() -> PathBuf {
    dirs_next_home().join(".matter_server")
}

fn dirs_next_home() -> PathBuf {
    std::env::var_os("HOME").map(PathBuf::from).unwrap_or_else(|| PathBuf::from("."))
}

/// matterjs-server's booleans: a flag without a value is `true`, and the values
/// are for the environment, where a flag cannot be left out.
fn parse_bool(value: &str) -> Result<bool, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" | "" => Ok(false),
        _ => Err("use true/false, 1/0, yes/no, or on/off".into()),
    }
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

/// CLI compatible with matterjs-server's (docs/cli.md there). Out-of-scope
/// flags are accepted + warned + ignored so existing unit files keep starting.
#[derive(Debug, Parser)]
#[command(name = "matter-rs-server", version)]
pub struct Config {
    #[arg(long, env = "PORT", default_value_t = 5580)]
    pub port: u16,

    /// An IP address, or the name of an interface for all of its addresses.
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

    /// The storage directory of a matterjs-server. On the first start, its fabric
    /// is imported into --storage-path; once that has a fabric this does nothing.
    #[arg(long = "import-matterjs", env = "IMPORT_MATTERJS", value_name = "DIR")]
    pub import_matterjs: Option<PathBuf>,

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

    /// Ask the server that is running on this machine for its health, and exit: 0 if
    /// it answers, 1 if not. Reads the same address and port options.
    #[arg(long = "health-check", default_value_t = false)]
    pub health_check: bool,

    /// Seconds between two reads of the energy values of Eve plugs that do not report
    /// them. A longer interval means less Thread traffic.
    #[arg(long = "custom-cluster-poll-interval", env = "CUSTOM_CLUSTER_POLL_INTERVAL",
          default_value_t = 60, value_parser = clap::value_parser!(u64).range(60..=86_400))]
    pub custom_cluster_poll_interval: u64,

    /// Do not look for firmware updates or serve them to devices.
    #[arg(long = "disable-ota", env = "DISABLE_OTA", default_value = "false", num_args = 0..=1, default_missing_value = "true",
          action = clap::ArgAction::Set, value_parser = parse_bool)]
    pub disable_ota: bool,

    /// Firmware images to import at startup. Needs --enable-test-net-dcl.
    #[arg(long = "ota-provider-dir", env = "OTA_PROVIDER_DIR")]
    pub ota_provider_dir: Option<PathBuf>,

    /// Uploads that may be waiting or running at the same time.
    #[arg(long = "ota-upload-max-in-flight", env = "OTA_UPLOAD_MAX_IN_FLIGHT", default_value_t = 5,
          value_parser = clap::value_parser!(u32).range(1..))]
    pub ota_upload_max_in_flight: u32,

    #[arg(long = "ota-upload-max-size-mb", env = "OTA_UPLOAD_MAX_SIZE_MB", default_value_t = 64,
          value_parser = clap::value_parser!(u32).range(1..))]
    pub ota_upload_max_size_mb: u32,

    /// Also offer uncertified firmware: from the DCL's test net, and images of your own.
    #[arg(long = "enable-test-net-dcl", env = "ENABLE_TEST_NET_DCL", default_value = "false", num_args = 0..=1, default_missing_value = "true",
          action = clap::ArgAction::Set, value_parser = parse_bool)]
    pub enable_test_net_dcl: bool,

    /// Never contact the DCL, the public registry of vendors and firmware.
    #[arg(long = "dcl-offline", env = "DCL_OFFLINE", default_value = "false", num_args = 0..=1, default_missing_value = "true",
          action = clap::ArgAction::Set, value_parser = parse_bool)]
    pub dcl_offline: bool,

    /// No search for Thread border routers, and no diagnostics from them. Takes an
    /// optional value, like the environment variable does.
    #[arg(long = "disable-thread-diagnostics", env = "DISABLE_THREAD_DIAGNOSTICS", value_parser = parse_bool,
          num_args = 0..=1, default_value_t = false, default_missing_value = "true")]
    pub disable_thread_diagnostics: bool,

    /// The port of the OpenThread REST API on a border router.
    #[arg(long = "thread-rest-probe-port", env = "THREAD_REST_PROBE_PORT",
          default_value_t = matter_rs_controller::thread::diagnostics::DEFAULT_REST_PORT,
          value_parser = clap::value_parser!(u16).range(1..))]
    pub thread_rest_probe_port: u16,

    /// Give the time (and time zone) to nodes that keep one, when the clock of this
    /// host is synchronized.
    #[arg(long = "enable-time-sync", env = "ENABLE_TIME_SYNC", default_value_t = false,
          num_args = 0..=1, default_missing_value = "true", value_parser = parse_bool)]
    pub enable_time_sync: bool,

    /// Pair new devices with this host's Bluetooth: the <N> of hciN. Linux only.
    // Not an `Option`, which clap would take for an optional flag without "off".
    #[arg(long = "bluetooth-adapter", env = "BLUETOOTH_ADAPTER", value_name = "N",
          default_value = "", hide_default_value = true, value_parser = parse_adapter)]
    pub bluetooth_adapter: Adapter,

    /// Pair new devices with the Bluetooth of other programs, such as Home Assistant,
    /// which connect to /ble. Wins over --bluetooth-adapter.
    #[arg(long = "ble-proxy", env = "BLE_PROXY", value_name = "BOOL", num_args = 0..=1,
          default_value = "false", default_missing_value = "true", hide_default_value = true,
          value_parser = parse_bool, action = clap::ArgAction::Set)]
    pub ble_proxy: bool,

    // ---- accepted-but-ignored (out of scope in v1; see design spec) ----
    #[arg(long = "disable-dashboard", hide = true, default_value_t = false)]
    pub disable_dashboard: bool,
    #[arg(long = "production-mode", hide = true, default_value_t = false)]
    pub production_mode: bool,
    #[arg(long = "disable-dcl-seed", env = "DISABLE_DCL_SEED", hide = true, default_value_t = false,
          num_args = 0..=1, default_missing_value = "true", value_parser = parse_bool)]
    pub disable_dcl_seed: bool,
    #[arg(long = "disable-auto-subscription", env = "DISABLE_AUTO_SUBSCRIPTION", hide = true, default_value_t = false,
          num_args = 0..=1, default_missing_value = "true", value_parser = parse_bool)]
    pub disable_auto_subscription: bool,
    // Strings, because an empty environment variable is an error for a path.
    #[arg(long = "certificates-dir", env = "CERTIFICATES_DIR", hide = true)]
    pub certificates_dir: Option<String>,
    #[arg(long = "revocation-sets-dir", env = "REVOCATION_SETS_DIR", hide = true)]
    pub revocation_sets_dir: Option<String>,
}

impl Config {
    /// Log one warning per supplied out-of-scope flag.
    pub fn warn_ignored(&self) {
        let mut ignored: Vec<&str> = Vec::new();
        if self.disable_dashboard { ignored.push("--disable-dashboard"); }
        if self.production_mode { ignored.push("--production-mode"); }
        if self.disable_dcl_seed { ignored.push("--disable-dcl-seed"); }
        for flag in ignored {
            tracing::warn!("{flag} is not supported by matter-rs-server v1 and is ignored");
        }
        for (flag, value) in [
            ("--certificates-dir", &self.certificates_dir),
            ("--revocation-sets-dir", &self.revocation_sets_dir),
        ] {
            if value.as_ref().is_some_and(|dir| !dir.is_empty()) {
                tracing::warn!(
                    "{flag} is ignored: matter-rs-server does not check device attestation, so it \
                     also accepts devices that are not certified or whose certificate was revoked"
                );
            }
        }
        if self.disable_auto_subscription {
            tracing::warn!("--disable-auto-subscription is ignored: matter-rs-server always subscribes to every node");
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
        "IMPORT_MATTERJS",
        "VENDOR_ID",
        "FABRIC_ID",
        "LOG_LEVEL",
        "LOG_FILE",
        "PRIMARY_INTERFACE",
        "DEFAULT_FABRIC_LABEL",
        "ENABLE_TIME_SYNC",
        "DISABLE_DCL_SEED",
        "DISABLE_AUTO_SUBSCRIPTION",
        "CERTIFICATES_DIR",
        "REVOCATION_SETS_DIR",
        "BLUETOOTH_ADAPTER",
        "BLE_PROXY",
        "CUSTOM_CLUSTER_POLL_INTERVAL",
        "DISABLE_OTA",
        "OTA_PROVIDER_DIR",
        "OTA_UPLOAD_MAX_IN_FLIGHT",
        "OTA_UPLOAD_MAX_SIZE_MB",
        "ENABLE_TEST_NET_DCL",
        "DCL_OFFLINE",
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
                "--disable-dashboard",
                "--production-mode",
                "--disable-dcl-seed",
                "--disable-auto-subscription=yes",
                "--certificates-dir", "/etc/paa",
                "--revocation-sets-dir", "/etc/crl",
            ])
            .unwrap();
            assert!(c.disable_dcl_seed && c.disable_auto_subscription);

            // Nor may variables that a compose file leaves empty.
            for var in ["DISABLE_DCL_SEED", "DISABLE_AUTO_SUBSCRIPTION", "CERTIFICATES_DIR", "REVOCATION_SETS_DIR"] {
                std::env::set_var(var, "");
            }
            let c = Config::try_parse_from(["matter-rs-server"]).unwrap();
            assert!(!c.disable_dcl_seed && !c.disable_auto_subscription);
        });
    }

    #[test]
    fn time_sync_is_switched_on_as_in_matterjs_server() {
        with_clean_env(|| {
            let enabled = |args: &[&str]| {
                Config::try_parse_from([&["matter-rs-server"], args].concat()).map(|c| c.enable_time_sync)
            };
            assert!(!enabled(&[]).unwrap());
            assert!(enabled(&["--enable-time-sync"]).unwrap());
            assert!(!enabled(&["--enable-time-sync", "off", "--port", "1"]).unwrap());
            assert!(enabled(&["--enable-time-sync=maybe"]).is_err());
            for (value, expected) in [("1", true), ("true", true), ("0", false), ("", false)] {
                std::env::set_var("ENABLE_TIME_SYNC", value);
                assert_eq!(enabled(&[]).unwrap(), expected, "{value:?}");
            }
        });
    }

    #[test]
    fn custom_cluster_poll_interval_is_60_to_86400() {
        with_clean_env(|| {
            let parse = |v: &str| {
                Config::try_parse_from(["matter-rs-server", "--custom-cluster-poll-interval", v])
                    .map(|c| c.custom_cluster_poll_interval)
            };
            assert_eq!(Config::try_parse_from(["matter-rs-server"]).unwrap().custom_cluster_poll_interval, 60);
            assert_eq!(parse("60").unwrap(), 60);
            assert_eq!(parse("86400").unwrap(), 86_400);
            assert!(parse("59").is_err() && parse("86401").is_err() && parse("0").is_err());
            std::env::set_var("CUSTOM_CLUSTER_POLL_INTERVAL", "300");
            assert_eq!(Config::try_parse_from(["matter-rs-server"]).unwrap().custom_cluster_poll_interval, 300);
            std::env::remove_var("CUSTOM_CLUSTER_POLL_INTERVAL");
        });
    }

    #[test]
    fn update_flags_match_matterjs_server() {
        with_clean_env(|| {
            let parse = |args: &[&str]| Config::try_parse_from([&["matter-rs-server"], args].concat());
            let c = parse(&[]).unwrap();
            assert!(!c.disable_ota && !c.enable_test_net_dcl && !c.dcl_offline && c.ota_provider_dir.is_none());
            assert_eq!((c.ota_upload_max_in_flight, c.ota_upload_max_size_mb), (5, 64));

            let c = parse(&["--enable-test-net-dcl", "--disable-ota", "no", "--dcl-offline", "--port", "1",
                            "--ota-provider-dir", "/ota", "--ota-upload-max-size-mb", "8"]).unwrap();
            assert!(c.enable_test_net_dcl && !c.disable_ota && c.dcl_offline);
            assert_eq!((c.port, c.ota_upload_max_size_mb), (1, 8));
            for bad in ["--disable-ota=maybe", "--ota-upload-max-in-flight=0", "--ota-upload-max-size-mb=x"] {
                assert!(parse(&[bad]).is_err(), "{bad}");
            }

            for (value, expected) in [("1", true), ("Yes", true), ("off", false), ("", false)] {
                std::env::set_var("DISABLE_OTA", value);
                assert_eq!(parse(&[]).unwrap().disable_ota, expected, "{value:?}");
            }
            std::env::remove_var("DISABLE_OTA");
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
