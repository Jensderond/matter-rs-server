//! The network map, and the Thread border routers with what they know.

use serde_json::{Map, Value};

use crate::api::CommandError;
use crate::border_routers::is_ext_pan_id;
use crate::commands::{invalid, opt_bool};
use crate::real::MatterController;

pub async fn get_network_topology(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let topology = &c.network.topology;
    topology.watch();
    let map = if opt_bool(args, "refresh") == Some(true) { topology.refresh().await } else { topology.build() };
    Ok(serde_json::to_value(map).unwrap())
}

pub async fn get_border_routers(c: &MatterController, _args: &Map<String, Value>) -> Result<Value, CommandError> {
    Ok(serde_json::to_value(c.network.border_routers.list()).unwrap())
}

/// One network, or a list of what is known about all of them. The list does not wait for
/// anything: what is being collected follows in events.
pub async fn get_diagnostics(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let force = opt_bool(args, "force") == Some(true);
    let diagnostics = c.network.diagnostics.get();
    let ext_pan_id = match args.get("ext_pan_id") {
        None | Some(Value::Null) => {
            let Some(diagnostics) = diagnostics else { return Ok(Value::Array(vec![])) };
            diagnostics.refresh_all(force);
            return Ok(diagnostics.cached().iter().map(|batch| batch.to_wire()).collect());
        }
        Some(Value::String(s)) => s.clone(),
        Some(other) => other.to_string(),
    };
    if !is_ext_pan_id(&ext_pan_id) {
        return Err(invalid(format!("Invalid ext_pan_id \"{ext_pan_id}\": expected 16 hex characters")));
    }
    match diagnostics {
        Some(diagnostics) => Ok(diagnostics.get(&ext_pan_id, force).await.to_wire()),
        None => Ok(Value::Null),
    }
}

#[cfg(test)]
mod tests {
    use crate::border_routers::{tests::meshcop, Source};
    use crate::real::test_rig::*;
    use serde_json::json;

    #[tokio::test]
    async fn answers_when_diagnostics_are_disabled() {
        let r = rig();
        assert_eq!(call(&r, "get_thread_border_routers", json!({})).await.unwrap(), json!([]));
        assert_eq!(call(&r, "get_thread_diagnostics", json!({})).await.unwrap(), json!([]));
        let one = json!({"ext_pan_id": "1122334455667788"});
        assert_eq!(call(&r, "get_thread_diagnostics", one).await.unwrap(), json!(null));
    }

    #[tokio::test]
    async fn a_malformed_ext_pan_id_is_refused() {
        let r = rig();
        for bad in ["", "11223344556677", "112233445566778G"] {
            let e = call(&r, "get_thread_diagnostics", json!({"ext_pan_id": bad})).await.unwrap_err();
            assert_eq!(e.code.code(), 8);
            assert_eq!(e.details, format!("Invalid ext_pan_id \"{bad}\": expected 16 hex characters"));
        }
    }

    #[tokio::test]
    async fn border_routers_and_diagnostics_once_enabled() {
        let r = rig();
        let found = r.ctrl.enable_thread_diagnostics(1);
        found.resolved(Source::Meshcop, &meshcop([1; 8]));
        let listed = call(&r, "get_thread_border_routers", json!({})).await.unwrap();
        assert_eq!(listed[0]["extAddressHex"], "0101010101010101");
        // A network nobody announced, in lower case.
        let v = call(&r, "get_thread_diagnostics", json!({"ext_pan_id": "aa22334455667788"})).await.unwrap();
        assert_eq!((&v["extPanIdHex"], &v["partialReason"]), (&json!("AA22334455667788"), &json!("border_router_unreachable")));
        // Listing does not wait for the network that was announced.
        let all = call(&r, "get_thread_diagnostics", json!({})).await.unwrap();
        assert_eq!(all, json!([v]));
    }
}
