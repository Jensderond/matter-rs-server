//! The controller's own data model: the clusters it hosts for the devices.
//!
//! A controller is mostly a client, but some features need the devices to call us.
//! Today that is one: firmware updates, for which a device asks an OTA provider.
//!
//! To host another cluster: give it an endpoint in [`NODE`], a link in the handler
//! chain of [`data_model`], and an entry in [`grant_access`], without which every
//! device is refused.

use core::num::NonZeroU8;
use std::sync::Arc;

use matter_rs_controller::commands::ota::OTA_PROVIDER_ENDPOINT;
use matter_rs_controller::ota::offers::Offers;

use rs_matter::acl::{AclEntry, AuthMode, Target};
use rs_matter::bdx::Bdx;
use rs_matter::clusters::desc::{ClusterHandler as _, DescHandler};
use rs_matter::clusters::ota_prov::{
    BdxBuffer, ClusterAsyncHandler as _, OtaApplyOutcome, OtaBdxHandler, OtaImageMeta, OtaImages,
    OtaImagesRegistry, OtaProviderHandler, OtaQueryOutcome, OtaRequestorId,
};
use rs_matter::dm::devices::{DEV_TYPE_OTA_PROVIDER, DEV_TYPE_ROOT_NODE};
use rs_matter::dm::{
    Async, AsyncHandler, Dataver, EmptyHandler, Endpoint, Node, Privilege, ROOT_ENDPOINT_ID,
};
use rs_matter::error::{Error, ErrorCode};
use rs_matter::utils::storage::pooled::PooledBuffers;
use rs_matter::{clusters, devices, Matter};

/// Firmware downloads at the same time. Each also occupies one of the responder's
/// handlers for as long as it runs, which must not starve the reports of the other
/// devices. A device that finds them taken is told to come back later.
const DOWNLOADS: usize = 4;

pub(crate) type DownloadBuffers = PooledBuffers<BdxBuffer, DOWNLOADS>;

const PROVIDER_CLUSTER: u32 = OtaProviderHandler::<Images>::CLUSTER.id;

const NODE: Node<'static> = Node::new(&[
    Endpoint::new(ROOT_ENDPOINT_ID, devices!(DEV_TYPE_ROOT_NODE), clusters!(DescHandler::CLUSTER)),
    Endpoint::new(
        OTA_PROVIDER_ENDPOINT,
        devices!(DEV_TYPE_OTA_PROVIDER),
        clusters!(DescHandler::CLUSTER, OtaProviderHandler::<Images>::CLUSTER),
    ),
]);

/// What the interaction model serves. Without `offers` (`--disable-ota`) the node
/// is empty, as it was before there was anything to host.
pub(crate) fn data_model<'a>(
    matter: &'a Matter<'a>,
    offers: Option<Arc<Offers>>,
) -> (Node<'static>, impl AsyncHandler + 'a) {
    let node = if offers.is_some() { NODE } else { Node::new(&[]) };
    let dataver = || Dataver::new(rand::random());
    let provider = OtaProviderHandler::new(dataver(), matter, Images(offers.unwrap_or_default()));
    let handler = EmptyHandler
        .chain(|e, c| e == ROOT_ENDPOINT_ID && c == DescHandler::CLUSTER.id, Async(DescHandler::new(dataver()).adapt()))
        .chain(|e, c| e == OTA_PROVIDER_ENDPOINT && c == DescHandler::CLUSTER.id, Async(DescHandler::new(dataver()).adapt()))
        .chain(|e, c| e == OTA_PROVIDER_ENDPOINT && c == PROVIDER_CLUSTER, provider.adapt());
    (node, handler)
}

/// Serves the firmware images, over the protocol Matter has for files.
pub(crate) fn downloads(
    buffers: &DownloadBuffers,
    offers: Option<Arc<Offers>>,
) -> Bdx<OtaBdxHandler<&DownloadBuffers, Images>> {
    Bdx::new(OtaBdxHandler::new(buffers, Images(offers.unwrap_or_default())))
}

/// Lets the devices on our fabric use the clusters that are there for them, and
/// nothing else: by default only the controller itself has access to its node.
pub(crate) fn grant_access(matter: &Matter<'_>, fab_idx: NonZeroU8) -> Result<(), Error> {
    let mut entry = AclEntry::new(Some(fab_idx), Privilege::OPERATE, AuthMode::Case);
    entry.add_target(Target::new(Some(OTA_PROVIDER_ENDPOINT), Some(PROVIDER_CLUSTER), None))?;
    matter.with_state(|s| s.fabrics.fabric_mut(fab_idx)?.acl_add(entry).map(|_| ()))
}

/// Answers the provider's questions from the controller's [`Offers`].
pub(crate) struct Images(Arc<Offers>);

impl OtaImagesRegistry for Images {
    async fn query<'b>(
        &self,
        requestor: OtaRequestorId,
        vendor_id: u16,
        product_id: u16,
        current_version: u32,
        _requestor_can_consent: bool,
        buf: &'b mut [u8],
    ) -> OtaQueryOutcome<'b> {
        let node_id = requestor.node_id;
        let Some(offer) = self.0.query(node_id, vendor_id, product_id, current_version) else {
            tracing::debug!("node {node_id} asked for an update, there is none for it");
            return OtaQueryOutcome::NotAvailable;
        };
        tracing::info!("node {node_id} asked for an update, offering version {}", offer.version);
        // The three parts are 64 + 32 + 16 bytes at most, `buf` is at least 192.
        let (version, rest) = buf.split_at_mut(offer.version_string.len());
        let (designator, rest) = rest.split_at_mut(offer.designator.len());
        let (token, _) = rest.split_at_mut(offer.token.len());
        version.copy_from_slice(offer.version_string.as_bytes());
        designator.copy_from_slice(offer.designator.as_bytes());
        token.copy_from_slice(&offer.token);
        OtaQueryOutcome::Available(OtaImageMeta {
            version: offer.version,
            version_str: core::str::from_utf8(version).unwrap_or_default(),
            file_designator: core::str::from_utf8(designator).unwrap_or_default(),
            update_token: token,
            // The user consented by starting the update.
            user_consent_needed: false,
        })
    }

    async fn apply(&self, requestor: OtaRequestorId, update_token: &[u8], new_version: u32) -> OtaApplyOutcome {
        let node_id = requestor.node_id;
        if self.0.may_apply(node_id, update_token) {
            tracing::info!("node {node_id} has the image of version {new_version} and installs it");
            OtaApplyOutcome::Proceed { delay_secs: 0 }
        } else {
            tracing::warn!("node {node_id} wants to install an update that is not on offer (any more)");
            OtaApplyOutcome::Discontinue
        }
    }

    async fn applied(&self, requestor: OtaRequestorId, update_token: &[u8], software_version: u32) {
        tracing::info!("node {} now runs version {software_version}", requestor.node_id);
        self.0.applied(requestor.node_id, update_token);
    }
}

impl OtaImages for Images {
    async fn size(&self, file_designator: &[u8]) -> Option<u64> { self.0.size(file_designator) }

    /// Reads from disk on the stack thread. A block is about a kilobyte, mostly
    /// from the page cache, so handing it to another thread would cost more.
    async fn read(&self, file_designator: &[u8], offset: u64, buf: &mut [u8]) -> Result<usize, Error> {
        self.0.read(file_designator, offset, buf).map_err(|e| {
            tracing::warn!("reading a firmware image failed: {e}");
            ErrorCode::StdIoError.into()
        })
    }
}
