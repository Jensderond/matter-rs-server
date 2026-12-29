//! `parse_onboarding_payload`: what is in a pairing code, without commissioning.

use serde_json::{json, Map, Value};

use crate::api::CommandError;
use crate::commands::commissioning::commission_failed;
use crate::commands::invalid;
use crate::interactions::OnboardingPayload;
use crate::real::MatterController;

pub fn parse_onboarding_payload(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let Some(Value::String(code)) = args.get("code") else {
        return Err(invalid("parse_onboarding_payload requires code as a string"));
    };
    // A bad code is refused here with the same words as when commissioning with it.
    Ok(match c.stack.parse_onboarding_payload(code).map_err(commission_failed)? {
        OnboardingPayload::Qr(payloads) => {
            let payloads: Vec<Value> = payloads.into_iter().map(|p| {
                let payload = json!({
                    "version": p.version,
                    "flow_type": p.flow_type,
                    "discovery_capabilities": p.discovery_capabilities,
                    "discriminator": p.discriminator,
                    "setup_pin_code": p.passcode,
                });
                with_ids(payload, p.vendor_id, p.product_id)
            }).collect();
            json!({ "type": "qr", "payloads": payloads })
        }
        OnboardingPayload::Manual { short_discriminator, passcode, vendor_id, product_id } => {
            let payload = json!({
                "type": "manual",
                "short_discriminator": short_discriminator,
                "setup_pin_code": passcode,
            });
            with_ids(payload, vendor_id, product_id)
        }
    })
}

fn with_ids(mut payload: Value, vendor_id: Option<u16>, product_id: Option<u16>) -> Value {
    if let Some(id) = vendor_id { payload["vendor_id"] = json!(id); }
    if let Some(id) = product_id { payload["product_id"] = json!(id); }
    payload
}

#[cfg(test)]
mod tests {
    use crate::interactions::{OnboardingPayload, QrPayload};
    use crate::real::test_rig::*;
    use crate::stack_api::{CommissionFailure, StackError, StackErrorKind};
    use serde_json::json;

    #[tokio::test]
    async fn a_decoded_code_in_the_shape_of_matterjs_server() {
        let r = rig();
        let first = QrPayload {
            version: 0, vendor_id: Some(0xfff1), product_id: Some(0x8000), flow_type: 0,
            discovery_capabilities: 4, discriminator: 3840, passcode: 20202021,
        };
        let second = QrPayload { vendor_id: None, product_id: None, ..first.clone() };
        *r.stack.payload_response.lock().unwrap() = Some(Ok(OnboardingPayload::Qr(vec![first, second])));
        let v = call(&r, "parse_onboarding_payload", json!({"code": "MT:X"})).await.unwrap();
        assert_eq!(v, json!({"type": "qr", "payloads": [
            {"version": 0, "vendor_id": 65521, "product_id": 32768, "flow_type": 0,
             "discovery_capabilities": 4, "discriminator": 3840, "setup_pin_code": 20202021},
            {"version": 0, "flow_type": 0,
             "discovery_capabilities": 4, "discriminator": 3840, "setup_pin_code": 20202021},
        ]}));

        *r.stack.payload_response.lock().unwrap() = Some(Ok(OnboardingPayload::Manual {
            short_discriminator: 15, passcode: 20202021, vendor_id: None, product_id: None }));
        let v = call(&r, "parse_onboarding_payload", json!({"code": "34970112332"})).await.unwrap();
        assert_eq!(v, json!({"type": "manual", "short_discriminator": 15, "setup_pin_code": 20202021}));
    }

    #[tokio::test]
    async fn only_a_code_that_was_read_and_refused_carries_a_reason() {
        let r = rig();
        let e = call(&r, "parse_onboarding_payload", json!({"code": 34970112332u64})).await.unwrap_err();
        assert_eq!((e.code.code(), e.extra.reason), (8, None));
        assert_eq!(e.details, "parse_onboarding_payload requires code as a string");

        *r.stack.payload_response.lock().unwrap() = Some(Err(
            StackError::new(StackErrorKind::InvalidArguments, "Invalid pairing code: no")
                .with_reason(CommissionFailure::InvalidPayload)));
        let e = call(&r, "parse_onboarding_payload", json!({"code": "1"})).await.unwrap_err();
        assert_eq!((e.code.code(), e.extra.reason), (8, Some("invalid-payload")));
        assert_eq!(e.details, "Invalid pairing code: no");
    }
}
