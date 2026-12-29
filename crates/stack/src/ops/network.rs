//! Getting a device that was found over Bluetooth onto the IP network, with the
//! `NetworkCommissioning` cluster of its root endpoint.
//!
//! Follows matter.js step by step, messages included, except that it does not make
//! the device scan first (matter.js only uses that to word the error) and that it
//! looks at the credentials before changing anything on the device.

use embassy_futures::select::{select, Either};
use matter_rs_controller::stack_api::{NetworkCredentials, StackError, StackErrorKind};
use matter_rs_controller::storage::WifiCredential;
use rs_matter::crypto::Crypto;
use rs_matter::dm::clusters::decl::general_commissioning::{
    GeneralCommissioningClient as _, RegulatoryLocationTypeEnum,
};
use rs_matter::dm::clusters::decl::network_commissioning::{
    ConnectNetworkResponse, NetworkCommissioningClient as _, NetworkCommissioningStatusEnum,
    NetworkConfigResponse,
};
use rs_matter::error::{Error, ErrorCode};
use rs_matter::tlv::OctetStr;

use crate::ble::Connection;
use crate::ctx::{map_err_established, StackCtx};
use crate::ops::commissioner::{arm_fail_safe, commissioning_ok, PaseSession};
use crate::ops::ROOT_ENDPOINT;

/// `NetworkCommissioning::FeatureMap`.
const WIFI: u32 = 0x1;
const THREAD: u32 = 0x2;
const ETHERNET: u32 = 0x4;

/// The least time a device gets to join, whatever it says it needs.
const MIN_CONNECT_SECS: u16 = 60;

/// How long the device may take to turn up on the network after joining. It can
/// lose Bluetooth when it joins, so its fail-safe must be armed for this before.
pub(super) const APPEAR_SECS: u16 = 300;

/// The network interface of a device's root endpoint.
#[derive(Debug, Clone, Copy)]
pub(super) struct Interface {
    features: u32,
    connected: bool,
}

/// The network a device is to join.
pub(super) enum Join<'a> {
    Wifi(&'a WifiCredential),
    Thread(Vec<u8>),
}

impl Interface {
    /// `None` for a device without the cluster: it takes care of its own network.
    pub async fn read<C: Crypto>(
        ctx: &StackCtx<C>,
        pase: &PaseSession,
    ) -> Result<Option<Self>, Error> {
        let features =
            pase.exchange(ctx)?.network_commissioning().feature_map_read(ROOT_ENDPOINT).await;
        let features = match features {
            Ok(features) => features,
            Err(e) if e.code() == ErrorCode::ClusterNotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let connected = pase
            .exchange(ctx)?
            .network_commissioning()
            .networks_read_with(ROOT_ENDPOINT, |networks| {
                Ok::<_, Error>(match networks?.iter().next() {
                    Some(network) => network?.connected()?,
                    None => false,
                })
            })
            .await??;
        Ok(Some(Self { features, connected }))
    }

    /// Pick the network, `None` if the device needs none from us.
    pub fn choose<'a>(
        &self,
        credentials: &'a NetworkCredentials,
    ) -> Result<Option<Join<'a>>, StackError> {
        let has = |feature| self.features & feature != 0;
        let failed = |message: &str| Err(StackError::new(StackErrorKind::Sdk, message));
        if self.connected {
            return Ok(None);
        }
        match (&credentials.wifi, &credentials.thread_dataset) {
            (Some(wifi), _) if has(WIFI) => Ok(Some(Join::Wifi(wifi))),
            (_, Some(dataset)) if has(THREAD) => match from_hex(dataset) {
                Some(dataset) => Ok(Some(Join::Thread(dataset))),
                None => failed("The stored Thread dataset is not valid hex."),
            },
            _ if has(ETHERNET) => Ok(None),
            (None, None) => failed(
                "No Wi-Fi/Thread network credentials are configured for commissioning and no \
                 Ethernet interface is available on the device and no interface already connected.",
            ),
            _ if has(WIFI) => failed(
                "The device needs Wi-Fi, but only Thread network credentials are configured for \
                 commissioning.",
            ),
            _ => failed(
                "The device needs Thread, but only Wi-Fi network credentials are configured for \
                 commissioning.",
            ),
        }
    }

    /// Tell a device with a radio where it is: anywhere, unless it only supports
    /// indoor or outdoor use. Without this it may not turn its radio on.
    pub async fn set_regulatory_config<C: Crypto>(
        &self,
        ctx: &StackCtx<C>,
        pase: &PaseSession,
    ) -> Result<(), Error> {
        if self.features & (WIFI | THREAD) == 0 {
            return Ok(());
        }
        let location: RegulatoryLocationTypeEnum = pase
            .exchange(ctx)?
            .general_commissioning()
            .location_capability_read(ROOT_ENDPOINT)
            .await?;
        let handle = pase
            .exchange(ctx)?
            .general_commissioning()
            .set_regulatory_config(ROOT_ENDPOINT, |req| {
                req.new_regulatory_config(location)?.country_code("XX")?.breadcrumb(0)?.end()
            })
            .await?;
        let code = handle.response()?.error_code()?;
        handle.complete().await?;
        commissioning_ok(code)
    }
}

/// Why a device did not confirm that it joined.
enum NotJoined {
    /// It went away. That is what a device with one radio for both does when it
    /// joins, so whether it did only shows on the network.
    Gone(String),
    Failed(StackError),
}

impl From<Error> for NotJoined {
    fn from(e: Error) -> Self {
        match e.code() {
            ErrorCode::RxTimeout | ErrorCode::TxTimeout | ErrorCode::NoSession => {
                NotJoined::Gone(format!("Error::{e}"))
            }
            _ => NotJoined::Failed(map_err_established(e)),
        }
    }
}

impl From<String> for NotJoined {
    fn from(message: String) -> Self {
        NotJoined::Failed(StackError::new(StackErrorKind::Sdk, message))
    }
}

/// Make the device join `network`. `Ok` also if the connection was lost while it
/// was at it.
pub(super) async fn join<C: Crypto>(
    ctx: &StackCtx<C>,
    pase: &PaseSession,
    connection: &mut Connection,
    network: &Join<'_>,
) -> Result<(), StackError> {
    extend_fail_safe(ctx, pase).await.map_err(map_err_established)?;

    let result = match select(try_join(ctx, pase, network), connection.ended()).await {
        Either::First(result) => result,
        Either::Second(reason) => Err(NotJoined::Gone(reason)),
    };
    match result {
        Ok(()) => Ok(()),
        Err(NotJoined::Failed(e)) => Err(e),
        Err(NotJoined::Gone(reason)) => {
            tracing::info!("lost the device while it joined its network ({reason}); looking for it there");
            Ok(())
        }
    }
}

async fn extend_fail_safe<C: Crypto>(ctx: &StackCtx<C>, pase: &PaseSession) -> Result<(), Error> {
    let connect: u16 = pase
        .exchange(ctx)?
        .network_commissioning()
        .connect_max_time_seconds_read(ROOT_ENDPOINT)
        .await
        .map(u16::from)
        .unwrap_or(0);
    let max = pase
        .exchange(ctx)?
        .general_commissioning()
        .basic_commissioning_info_read_with(ROOT_ENDPOINT, |info| {
            Ok::<_, Error>(info?.max_cumulative_failsafe_seconds()?)
        })
        .await??;
    arm_fail_safe(ctx, pase, (connect.max(MIN_CONNECT_SECS) + APPEAR_SECS).min(max)).await
}

async fn try_join<C: Crypto>(
    ctx: &StackCtx<C>,
    pase: &PaseSession,
    network: &Join<'_>,
) -> Result<(), NotJoined> {
    let client = pase.exchange(ctx)?.network_commissioning();
    let added = match network {
        Join::Wifi(wifi) => {
            let handle = client
                .add_or_update_wi_fi_network(ROOT_ENDPOINT, |req| {
                    req.ssid(OctetStr::new(wifi.ssid.as_bytes()))?
                        .credentials(OctetStr::new(wifi.password.as_bytes()))?
                        .breadcrumb(None)?
                        .end()
                })
                .await?;
            let added = Answer::of_config(&handle.response()?)?;
            handle.complete().await?;
            added
        }
        Join::Thread(dataset) => {
            let handle = client
                .add_or_update_thread_network(ROOT_ENDPOINT, |req| {
                    req.operational_dataset(OctetStr::new(dataset))?.breadcrumb(None)?.end()
                })
                .await?;
            let added = Answer::of_config(&handle.response()?)?;
            handle.complete().await?;
            added
        }
    };
    if added.status != NetworkCommissioningStatusEnum::Success {
        return Err(added.describe("add", network).into());
    }
    let index =
        added.index.ok_or_else(|| "Commissionee did not return network index".to_string())?;

    let added = pase
        .exchange(ctx)?
        .network_commissioning()
        .networks_read_with(ROOT_ENDPOINT, |networks| {
            Ok::<_, Error>(match networks?.iter().nth(index.into()) {
                Some(network) => {
                    let network = network?;
                    Some((network.network_id()?.0.to_vec(), network.connected()?))
                }
                None => None,
            })
        })
        .await??;
    let (id, connected) =
        added.ok_or_else(|| format!("Commissionee did not return network with index {index}"))?;
    if connected {
        return Ok(());
    }

    let handle = pase
        .exchange(ctx)?
        .network_commissioning()
        .connect_network(ROOT_ENDPOINT, |req| {
            req.network_id(OctetStr::new(&id))?.breadcrumb(None)?.end()
        })
        .await?;
    let answer = Answer::of_connect(&handle.response()?)?;
    handle.complete().await?;
    if answer.status != NetworkCommissioningStatusEnum::Success {
        return Err(answer.describe("connect to", network).into());
    }
    Ok(())
}

/// The outcome of a `NetworkCommissioning` command.
struct Answer {
    status: NetworkCommissioningStatusEnum,
    debug: Option<String>,
    index: Option<u8>,
}

impl Answer {
    fn of_config(resp: &NetworkConfigResponse<'_>) -> Result<Self, Error> {
        Ok(Self {
            status: resp.networking_status()?,
            debug: resp.debug_text()?.map(|t| t.to_string()),
            index: resp.network_index()?,
        })
    }

    fn of_connect(resp: &ConnectNetworkResponse<'_>) -> Result<Self, Error> {
        Ok(Self {
            status: resp.networking_status()?,
            debug: resp.debug_text()?.map(|t| t.to_string()),
            index: None,
        })
    }

    /// The error, as matter.js words it; the status of a Wi-Fi failure is ours to
    /// add, as it is what tells a wrong password from a network out of reach.
    fn describe(&self, what: &str, network: &Join<'_>) -> String {
        let status = format!("status={:?} ({})", self.status, self.status as u8);
        let debug = self.debug.as_deref().filter(|d| !d.is_empty());
        match (network, debug) {
            (Join::Wifi(wifi), debug) => format!(
                "Commissionee failed to {what} WiFi network \"{}\": {}{status}",
                wifi.ssid,
                debug.map(|d| format!("{d}, ")).unwrap_or_default()
            ),
            (Join::Thread(_), debug) => format!(
                "Commissionee failed to {what} Thread network: {status}{}",
                debug.map(|d| format!(", {d}")).unwrap_or_default()
            ),
        }
    }
}

fn from_hex(hex: &str) -> Option<Vec<u8>> {
    if !hex.is_ascii() || !hex.len().is_multiple_of(2) {
        return None;
    }
    (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).ok()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn credentials(wifi: bool, thread: bool) -> NetworkCredentials {
        NetworkCredentials {
            wifi: wifi.then(|| WifiCredential { ssid: "home".into(), password: "secret".into() }),
            thread_dataset: thread.then(|| "0E08".into()),
        }
    }

    fn choose(features: u32, wifi: bool, thread: bool) -> Result<String, String> {
        let credentials = credentials(wifi, thread);
        let interface = Interface { features, connected: false };
        match interface.choose(&credentials) {
            Ok(None) => Ok("nothing".into()),
            Ok(Some(Join::Wifi(w))) => Ok(w.ssid.clone()),
            Ok(Some(Join::Thread(d))) => Ok(format!("{d:02x?}")),
            Err(e) => Err(e.message),
        }
    }

    #[test]
    fn the_device_joins_a_network_it_has_the_radio_for() {
        assert_eq!(choose(WIFI, true, true), Ok("home".into()));
        assert_eq!(choose(THREAD, true, true), Ok("[0e, 08]".into()));
        assert_eq!(choose(WIFI | THREAD, false, true), Ok("[0e, 08]".into()));
        assert_eq!(choose(ETHERNET, true, true), Ok("nothing".into()));
        assert_eq!(choose(ETHERNET, false, false), Ok("nothing".into()));
        let connected = Interface { features: WIFI, connected: true };
        assert!(connected.choose(&credentials(false, false)).unwrap().is_none());
    }

    #[test]
    fn missing_credentials_are_named() {
        for features in [WIFI, THREAD] {
            let e = choose(features, false, false).unwrap_err();
            assert!(e.starts_with("No Wi-Fi/Thread network credentials are configured"), "{e}");
        }
        assert!(choose(WIFI, false, true).unwrap_err().contains("needs Wi-Fi"));
        assert!(choose(THREAD, true, false).unwrap_err().contains("needs Thread"));
    }

    #[test]
    fn a_refusal_names_the_network_but_not_its_password() {
        let credentials = credentials(true, false);
        let wifi = Join::Wifi(credentials.wifi.as_ref().unwrap());
        let mut answer = Answer {
            status: NetworkCommissioningStatusEnum::AuthFailure,
            debug: None,
            index: None,
        };
        assert_eq!(
            answer.describe("connect to", &wifi),
            "Commissionee failed to connect to WiFi network \"home\": status=AuthFailure (7)"
        );
        answer.debug = Some("no".into());
        assert_eq!(
            answer.describe("add", &Join::Thread(vec![0x0e])),
            "Commissionee failed to add Thread network: status=AuthFailure (7), no"
        );
    }

    #[test]
    fn hex() {
        assert_eq!(from_hex("0e08"), Some(vec![0x0e, 0x08]));
        for bad in ["0", "zz", "é"] {
            assert_eq!(from_hex(bad), None);
        }
    }
}
