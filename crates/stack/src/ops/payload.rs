//! Decoding pairing codes: the text of a QR code (`MT:…`) or the digits of a manual
//! pairing code.
//!
//! rs-matter reads the fields; the checks on top are the ones matter.js makes, so
//! that both servers accept the same codes.

use matter_rs_controller::interactions::{OnboardingPayload, QrPayload};
use matter_rs_controller::stack_api::{CommissionFailure, StackError, StackErrorKind};
use rs_matter::pairing::qr;

const QR_PREFIX: &str = "MT:";

/// Largest legal setup passcode.
const MAX_PASSCODE: u32 = 99_999_998;

/// Largest vendor id the specification hands out, that of the last test vendor.
const MAX_VENDOR_ID: u16 = 0xfff4;

pub(crate) fn parse(code: &str) -> Result<OnboardingPayload, StackError> {
    let code = code.trim();
    match code.strip_prefix(QR_PREFIX) {
        // A code for several devices holds their payloads one after the other.
        Some(body) => body.split('*').map(parse_qr).collect::<Result<_, _>>().map(OnboardingPayload::Qr),
        None => parse_manual(code),
    }
    .map_err(|why| {
        // A mistyped digit is the caller's mistake, not the SDK's.
        StackError::new(StackErrorKind::InvalidArguments, format!("Invalid pairing code: {why}"))
            .with_reason(CommissionFailure::InvalidPayload)
    })
}

fn parse_qr(body: &str) -> Result<QrPayload, String> {
    // Base38 never decodes to more bytes than it has characters.
    let mut buf = vec![0u8; body.len()];
    let payload = qr::QrPayload::parse(&format!("{QR_PREFIX}{body}"), &mut buf)
        .map_err(|_| "not the text of a Matter QR code")?;
    if payload.version() != 0 {
        return Err(format!("unsupported version {}", payload.version()));
    }
    check_passcode(payload.passcode())?;
    let (vendor_id, product_id) = stated_ids(payload.vid(), payload.pid())?;

    Ok(QrPayload {
        version: payload.version(),
        vendor_id,
        product_id,
        flow_type: payload.comm_flow() as u8,
        discovery_capabilities: payload.discovery_capabilities().bits(),
        discriminator: payload.discriminator(),
        passcode: payload.passcode(),
    })
}

fn parse_manual(code: &str) -> Result<OnboardingPayload, String> {
    let digits: String = code.chars().filter(char::is_ascii_digit).collect();
    let payload = qr::QrPayload::parse_pairing_code(&digits)
        .map_err(|_| "not a manual pairing code of 11 or 21 digits with a valid check digit")?;
    check_passcode(payload.passcode())?;
    let (vendor_id, product_id) = payload.vid_pid().map_or(Ok((None, None)), |(v, p)| stated_ids(v, p))?;

    Ok(OnboardingPayload::Manual {
        short_discriminator: payload.short_discriminator(),
        passcode: payload.passcode(),
        vendor_id,
        product_id,
    })
}

/// Rejects the passcodes the specification rules out as too easy to guess.
fn check_passcode(passcode: u32) -> Result<(), String> {
    let repeated = passcode.is_multiple_of(11_111_111);
    if repeated || passcode > MAX_PASSCODE || passcode == 12_345_678 || passcode == 87_654_321 {
        return Err(format!("Invalid passcode {passcode}"));
    }
    Ok(())
}

/// The ids as far as the code states them: 0 stands for none.
fn stated_ids(vendor_id: u16, product_id: u16) -> Result<(Option<u16>, Option<u16>), String> {
    if vendor_id > MAX_VENDOR_ID {
        return Err(format!("Invalid vendor id {vendor_id}"));
    }
    if vendor_id != 0 && product_id == 0 {
        return Err("a vendor id without a product id".into());
    }
    Ok((Some(vendor_id).filter(|id| *id != 0), Some(product_id).filter(|id| *id != 0)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The code of the Matter test device.
    const QR: &str = "MT:-24J0AFN00KA0648G00";

    fn test_device() -> QrPayload {
        QrPayload {
            version: 0,
            vendor_id: Some(0xfff1),
            product_id: Some(0x8001),
            flow_type: 0,
            discovery_capabilities: 4,
            discriminator: 3840,
            passcode: 20_202_021,
        }
    }

    #[test]
    fn a_qr_code_with_one_device_and_with_two() {
        assert_eq!(parse(QR).unwrap(), OnboardingPayload::Qr(vec![test_device()]));
        // The second one states no vendor and product.
        let second = QrPayload { vendor_id: None, product_id: None, ..test_device() };
        assert_eq!(
            parse(&format!("{QR}*00000CQM00KA0648G00")).unwrap(),
            OnboardingPayload::Qr(vec![test_device(), second])
        );
    }

    #[test]
    fn a_manual_code_in_any_notation() {
        let expected = OnboardingPayload::Manual {
            short_discriminator: 15,
            passcode: 20_202_021,
            vendor_id: None,
            product_id: None,
        };
        for code in ["34970112332", "3497-011-2332", " 3497 011 2332 ", "3497.011.2332"] {
            assert_eq!(parse(code).unwrap(), expected, "{code}");
        }
    }

    #[test]
    fn a_malformed_code_is_the_callers_mistake() {
        for code in ["MT:not-base38!!", "MT:", &format!("{QR}*"), "34970112333", "123", "", "abcdefghijk"] {
            let e = parse(code).expect_err(code);
            assert_eq!(e.kind, StackErrorKind::InvalidArguments, "{code}");
            assert_eq!(e.reason, Some(CommissionFailure::InvalidPayload), "{code}");
            assert!(e.message.starts_with("Invalid pairing code: "), "{}", e.message);
        }
    }

    #[test]
    fn values_the_specification_rules_out() {
        for passcode in [0, 11_111_111, 88_888_888, 99_999_999, 12_345_678, 87_654_321, 100_000_000] {
            assert_eq!(check_passcode(passcode), Err(format!("Invalid passcode {passcode}")));
        }
        assert_eq!(check_passcode(MAX_PASSCODE), Ok(()));

        assert_eq!(stated_ids(0, 0), Ok((None, None)));
        assert_eq!(stated_ids(0, 5), Ok((None, Some(5))));
        assert!(stated_ids(0xfff1, 0).is_err());
        assert!(stated_ids(0xfff5, 1).is_err());
    }
}
