//! The Wi-Fi and Thread credentials in matterjs-server's `config` namespace
//! (`ConfigStorage.ts` there): the default ones in fields of their own, the named
//! ones in two lists. They are a convenience for commissioning, so one that
//! cannot be used is a warning and never stops a migration.

use serde_json::Value;

use crate::decode;
use crate::jsdb::JsDb;
use matter_rs_controller::storage::{
    validate_credential_id, validate_thread_dataset, ConfigData, WifiCredential,
};

const DEFAULT_ID: &str = "default";

/// Copy every credential into `target`. Returns a warning, without any secret, for
/// each one that was left out.
pub fn copy_into(target: &mut ConfigData, source: &JsDb) -> Vec<String> {
    let mut warnings = Vec::new();
    let mut skipped = |kind: &str, id: &str, reason: String| {
        warnings.push(format!("the {kind} {id:?} is not migrated: {reason}"));
    };

    let default_wifi = match (value(source, "wifiSsid"), value(source, "wifiCredentials")) {
        (Some(ssid), Some(password)) => Some((DEFAULT_ID.to_string(), text(ssid), text(password))),
        _ => None,
    };
    let named = entries(source, "additionalWifiCredentials")
        .map(|e| (id_of(e), member(e, "ssid"), member(e, "credentials")));
    for (id, ssid, password) in default_wifi.into_iter().chain(named) {
        let checked = ssid.and_then(|ssid| {
            validate_credential_id(&id, target.wifi_credentials.keys().cloned())?;
            Ok(WifiCredential { ssid, password: password? })
        });
        match checked {
            Ok(credential) => { target.wifi_credentials.insert(id, credential); }
            Err(reason) => skipped("Wi-Fi network", &id, reason),
        }
    }

    let default_thread = value(source, "threadDataset").map(|v| (DEFAULT_ID.to_string(), text(v)));
    let named = entries(source, "additionalThreadCredentials").map(|e| (id_of(e), member(e, "dataset")));
    for (id, dataset) in default_thread.into_iter().chain(named) {
        let checked = dataset.and_then(|dataset| {
            validate_credential_id(&id, target.thread_datasets.keys().cloned())?;
            validate_thread_dataset(&dataset)?;
            Ok(dataset)
        });
        match checked {
            Ok(dataset) => { target.thread_datasets.insert(id, dataset); }
            Err(reason) => skipped("Thread dataset", &id, reason),
        }
    }
    warnings
}

/// A field of the `values` context. matterjs-server stores "not set" as a tagged
/// `Undefined`, and older versions as an empty string.
fn value<'a>(source: &'a JsDb, field: &str) -> Option<&'a Value> {
    source
        .field("values", field)
        .filter(|v| !v.is_null() && !decode::is_undefined(v) && v.as_str() != Some(""))
}

fn entries<'a>(source: &'a JsDb, field: &str) -> impl Iterator<Item = &'a Value> {
    value(source, field).and_then(Value::as_array).into_iter().flatten()
}

fn id_of(entry: &Value) -> String {
    member(entry, "id").unwrap_or_default()
}

fn member(entry: &Value, field: &str) -> Result<String, String> {
    entry.get(field).map_or_else(|| Err(format!("it has no {field}")), text)
}

fn text(v: &Value) -> Result<String, String> {
    decode::as_str(v).map(str::to_string).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn copy(values: Value) -> (ConfigData, Vec<String>) {
        let data = [("values".to_string(), values.as_object().unwrap().clone())];
        let mut target = ConfigData::default();
        let warnings = copy_into(&mut target, &JsDb::from_data(data.into_iter().collect()));
        (target, warnings)
    }

    #[test]
    fn default_and_named_credentials_are_copied() {
        let (cfg, warnings) = copy(json!({
            "wifiSsid": "HomeNet", "wifiCredentials": "hunter2",
            "additionalWifiCredentials": [{"id": "garage", "ssid": "GarageNet", "credentials": "pw"}],
            "threadDataset": "0e08",
            "additionalThreadCredentials": [{"id": "shed", "dataset": "0E09"}],
        }));
        assert!(warnings.is_empty(), "{warnings:?}");
        assert_eq!(cfg.wifi_credentials["default"].ssid, "HomeNet");
        assert_eq!(cfg.wifi_credentials["default"].password, "hunter2");
        assert_eq!(cfg.wifi_credentials["garage"].ssid, "GarageNet");
        assert_eq!(cfg.wifi_credentials["garage"].password, "pw");
        assert_eq!(cfg.thread_datasets["default"], "0e08");
        assert_eq!(cfg.thread_datasets["shed"], "0E09");
    }

    #[test]
    fn unset_credentials_are_silently_absent() {
        let undefined = r#"{"__object__":"Undefined"}"#;
        for unset in [json!(undefined), json!(""), json!(null)] {
            let (cfg, warnings) = copy(json!({
                "wifiSsid": unset, "wifiCredentials": unset, "threadDataset": unset,
            }));
            assert!(warnings.is_empty(), "{warnings:?}");
            assert!(cfg.wifi_credentials.is_empty() && cfg.thread_datasets.is_empty());
        }
    }

    #[test]
    fn an_unusable_credential_is_a_warning_without_the_secret() {
        let secret = "5ec7-not-hex";
        let (cfg, warnings) = copy(json!({
            "wifiSsid": 7, "wifiCredentials": secret,
            "additionalWifiCredentials": [
                {"id": "ok", "ssid": "Net", "credentials": "pw"},
                {"id": "OK", "ssid": "Net", "credentials": secret},
                {"ssid": "Net", "credentials": secret},
                {"id": "open", "ssid": "Net"},
            ],
            "threadDataset": secret,
        }));
        assert_eq!(cfg.wifi_credentials.keys().collect::<Vec<_>>(), ["ok"]);
        assert!(cfg.thread_datasets.is_empty());
        assert_eq!(warnings.len(), 5, "{warnings:?}");
        assert!(!warnings.join(" ").contains("5ec7"), "{warnings:?}");
    }
}
