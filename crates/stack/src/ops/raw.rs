//! Interactions exactly as a client describes them: a read of attributes and events
//! together, a write with a data version or without an endpoint, and several commands
//! in one request. [`super::interact`] has the plain ones, and the rules both follow.

use std::cell::Cell;
use std::collections::BTreeMap;

use matter_rs_controller::interactions::{
    BatchRequest, CommandResult, ReadReport, ReadRequest, WriteRequest, WriteStatus,
};
use matter_rs_controller::stack_api::{DeviceStatus, NodeEventData, StackError, StackErrorKind};
use rs_matter::crypto::Crypto;
use rs_matter::error::{Error, ErrorCode};
use rs_matter::im::{
    AttrDataTag, AttrPath, AttrResp, AttrStatus, ClusterPath, CmdDataTag, CmdResp,
    DataVersionFilter, EventFilter, EventPath, EventResp, GenericPath, IMStatusCode, ImClient,
    ReportDataResp, Status, TxOutcome,
};
use rs_matter::sc::ExchangeInitiator as _;
use rs_matter::tlv::{TLVElement, TLVTag, ToTLV};
use rs_matter::transport::exchange::Exchange;

use crate::ctx::{with_timeout_mapped, StackCtx, IM_TIMEOUT_SECS, INTERVIEW_TIMEOUT_SECS};
use crate::ops::interact::{
    encode_anonymous, encode_command_args, normalize_timed, phase_mapper, to_attr_path,
};
use crate::reports::{node_event, AttrAccumulator};
use crate::tlv_json::{self, TypeHint};

fn device_status(status: &Status) -> DeviceStatus {
    DeviceStatus {
        status: status.status as u8,
        cluster_status: status.cluster_status.map(|s| s.get()),
    }
}

const SUCCESS: DeviceStatus = DeviceStatus { status: IMStatusCode::Success as u8, cluster_status: None };

// ---------------------------------------------------------------------- read

pub(crate) async fn read<C: Crypto>(
    ctx: &StackCtx<C>,
    req: &ReadRequest,
) -> Result<ReadReport, StackError> {
    let attrs: Vec<AttrPath> = req.attributes.iter().map(to_attr_path).collect();
    let events: Vec<EventPath> = req
        .events
        .iter()
        .map(|p| EventPath::from_gp(&GenericPath::new(p.endpoint, p.cluster, p.event)))
        .collect();
    let event_filter = req.event_min.map(|min| [EventFilter { node: None, event_min: Some(min) }]);
    let versions: Vec<DataVersionFilter> = req
        .data_version_filters
        .iter()
        .map(|f| DataVersionFilter {
            path: ClusterPath { node: None, endpoint: f.endpoint, cluster: f.cluster },
            data_ver: f.data_version,
        })
        .collect();

    // A wildcard can stand for the whole node, as in an interview.
    let wildcard = req.attributes.iter().any(|p| {
        p.endpoint.is_none() || p.cluster.is_none() || p.attribute.is_none()
    }) || !req.events.is_empty();
    let timeout = if wildcard { INTERVIEW_TIMEOUT_SECS } else { IM_TIMEOUT_SECS };

    let established = Cell::new(false);
    with_timeout_mapped(timeout, async {
        let exchange = Exchange::initiate(ctx.matter, &ctx.crypto, ctx.fab_idx, req.node_id).await?;
        established.set(true);
        let mut sender = exchange.read_sender().await?;

        let mut chunk = loop {
            match sender.tx().await? {
                TxOutcome::BuildRequest(builder) => {
                    // Each part only where the request has it: the filters are not
                    // allowed without the paths they apply to.
                    let builder = if events.is_empty() {
                        builder.attr_requests_from(&attrs)?.fabric_filtered(req.fabric_filtered)?
                    } else {
                        let builder = if attrs.is_empty() {
                            builder.event_requests_from(&events)?
                        } else {
                            builder.attr_requests_from(&attrs)?.event_requests_from(&events)?
                        };
                        match &event_filter {
                            Some(filter) => builder
                                .event_filters_from(filter)?
                                .fabric_filtered(req.fabric_filtered)?,
                            None => builder.fabric_filtered(req.fabric_filtered)?,
                        }
                    };
                    sender = if versions.is_empty() {
                        builder.end()?
                    } else {
                        builder.dataver_filters_from(&versions)?.end()?
                    };
                }
                TxOutcome::GotResponse(c) => break c,
            }
        };

        let mut report = Report::new(format!("read node {}", req.node_id));
        loop {
            report.absorb(&chunk.response()?);
            match chunk.complete().await? {
                Some(next) => chunk = next,
                None => break,
            }
        }
        Ok(report.finish())
    }, phase_mapper(&established))
    .await
}

/// What the messages of one report add up to.
struct Report {
    who: String,
    attributes: AttrAccumulator,
    events: Vec<NodeEventData>,
    attribute_status: Vec<(String, DeviceStatus)>,
    event_status: Vec<(String, DeviceStatus)>,
    data_versions: BTreeMap<(u16, u32), u32>,
}

impl Report {
    fn new(who: String) -> Self {
        Self {
            who,
            attributes: AttrAccumulator::default(),
            events: Vec::new(),
            attribute_status: Vec::new(),
            event_status: Vec::new(),
            data_versions: BTreeMap::new(),
        }
    }

    fn absorb(&mut self, message: &ReportDataResp<'_>) {
        self.attributes.absorb(message, &self.who);
        // Entries that do not parse were logged above.
        for r in message.attr_reports.iter().flat_map(|reports| reports.iter()).flatten() {
            match r {
                AttrResp::Data(data) => {
                    if let (Some(e), Some(c), Some(v)) =
                        (data.path.endpoint, data.path.cluster, data.data_ver)
                    {
                        self.data_versions.insert((e, c), v);
                    }
                }
                AttrResp::Status(s) => self.attribute_status.push((
                    status_path(s.path.endpoint, s.path.cluster, s.path.attr),
                    device_status(&s.status),
                )),
            }
        }
        for r in message.event_reports.iter().flat_map(|reports| reports.iter()) {
            match r {
                Ok(EventResp::Data(data)) => self.events.push(node_event(&data)),
                Ok(EventResp::Status(s)) => self.event_status.push((
                    status_path(s.path.endpoint, s.path.cluster, s.path.event),
                    device_status(&s.status),
                )),
                Err(e) => tracing::warn!("{}: unparseable event report: {e}", self.who),
            }
        }
    }

    fn finish(self) -> ReadReport {
        if self.attributes.failures() > 0 {
            tracing::warn!("{}: {} attribute report(s) skipped", self.who, self.attributes.failures());
        }
        ReadReport {
            attributes: self.attributes.into_pairs(),
            events: self.events,
            attribute_status: self.attribute_status,
            event_status: self.event_status,
            data_versions: self
                .data_versions
                .into_iter()
                .map(|((e, c), v)| (format!("{e}/{c}"), v))
                .collect(),
        }
    }
}

fn status_path(endpoint: Option<u16>, cluster: Option<u32>, id: Option<u32>) -> String {
    let part = |id: Option<u32>| id.map_or_else(|| "*".to_string(), |id| id.to_string());
    format!("{}/{}/{}", part(endpoint.map(u32::from)), part(cluster), part(id))
}

// --------------------------------------------------------------------- write

pub(crate) async fn write<C: Crypto>(
    ctx: &StackCtx<C>,
    req: &WriteRequest,
) -> Result<Vec<WriteStatus>, StackError> {
    let path = AttrPath::from_gp(&GenericPath::new(req.endpoint, Some(req.cluster), Some(req.attribute)));
    let name = status_path(req.endpoint, Some(req.cluster), Some(req.attribute));

    let meta = matter_rs_gen::cluster(req.cluster);
    // `TypeHint` requires `cluster` whenever `ty` names a struct; `meta` is the
    // cluster the attribute was just looked up on, so it always resolves.
    let hint = meta
        .and_then(|cl| cl.attr(req.attribute))
        .map(|a| TypeHint { ty: a.ty, is_list: a.is_list, cluster: meta });
    let encoded = encode_anonymous(|w| tlv_json::write_json(w, &TLVTag::Anonymous, &req.value, hint))
        .map_err(|e| if e.code() == ErrorCode::NoSpace { too_large(&name) } else {
            StackError::new(
                StackErrorKind::InvalidArguments,
                format!("Invalid value for attribute {name}: Error::{e}"),
            )
        })?;

    let timed_ms = req.timed_ms.filter(|ms| *ms > 0);
    let established = Cell::new(false);
    let map = phase_mapper(&established);
    let result = with_timeout_mapped(IM_TIMEOUT_SECS, async {
        let exchange = Exchange::initiate(ctx.matter, &ctx.crypto, ctx.fab_idx, req.node_id).await?;
        established.set(true);
        let mut sender = exchange.write_sender(timed_ms).await?;

        let handle = loop {
            match sender.tx().await? {
                TxOutcome::BuildRequest(builder) => {
                    let entry = builder.timed_request(timed_ms.is_some())?.write_requests()?.push()?;
                    let entry = match req.data_version {
                        Some(version) => entry.data_version(version)?.path_from(&path)?,
                        None => entry.path_from(&path)?,
                    };
                    let entry = entry
                        .data(|w| {
                            Ok(TLVElement::new(&encoded)
                                .to_tlv(&TLVTag::Context(AttrDataTag::Data as u8), w)?)
                        })?
                        .end()?;
                    sender = entry.end()?.end()?;
                }
                TxOutcome::GotResponse(h) => break h,
            }
        };

        let resp = handle.response()?;
        let statuses = resp.write_responses.iter().collect::<Result<Vec<_>, _>>()?;
        Ok(write_statuses(&statuses, req))
    }, |e: Error| if e.code() == ErrorCode::NoSpace { too_large(&name) } else { map(e) })
    .await;

    match (result, req.endpoint) {
        // No status at all is not success: it means we have no idea what the device did.
        (Ok(statuses), Some(_)) if statuses.is_empty() => Err(StackError::new(
            StackErrorKind::Sdk,
            format!("device returned no write status for {name}"),
        )),
        // A status for the request as a whole is that of the one attribute in it.
        (Err(StackError { device_status: Some(status), .. }), Some(endpoint)) => {
            Ok(vec![WriteStatus { endpoint, status }])
        }
        (result, _) => result,
    }
}

/// One status per endpoint, the first failure on it if there is any: a list can be
/// answered per element, and a later success must not mask that.
///
/// Statuses for a path we did not write are left out. A device may echo a stale one,
/// and counting that would report an unrelated success.
fn write_statuses(statuses: &[AttrStatus], req: &WriteRequest) -> Vec<WriteStatus> {
    let mut out: Vec<WriteStatus> = Vec::new();
    for s in statuses {
        let Some(endpoint) = s.path.endpoint.filter(|e| req.endpoint.is_none_or(|ours| ours == *e)
            && s.path.cluster == Some(req.cluster)
            && s.path.attr == Some(req.attribute))
        else {
            tracing::debug!("write: ignoring status for unrelated path {:?}", s.path);
            continue;
        };
        let status = device_status(&s.status);
        match out.iter_mut().find(|w| w.endpoint == endpoint) {
            Some(known) if known.status.status == 0 => known.status = status,
            Some(_) => {}
            None => out.push(WriteStatus { endpoint, status }),
        }
    }
    out
}

/// rs-matter sends a write as one message, where matter.js spreads a long list over
/// several.
fn too_large(name: &str) -> StackError {
    StackError::new(
        StackErrorKind::InvalidArguments,
        format!("The value for attribute {name} is too large: it has to fit in one Matter message"),
    )
}

// -------------------------------------------------------------------- invoke

pub(crate) async fn invoke_batch<C: Crypto>(
    ctx: &StackCtx<C>,
    req: &BatchRequest,
) -> Result<Vec<CommandResult>, StackError> {
    let invalid = |message: String| StackError::new(StackErrorKind::InvalidArguments, message);

    let mut commands = Vec::with_capacity(req.commands.len());
    for c in &req.commands {
        let meta = matter_rs_gen::cluster(c.cluster)
            .ok_or_else(|| invalid(format!("Cluster Id \"{}\" unknown", c.cluster)))?;
        let cmd = meta.find_command_ci(&c.command_name).ok_or_else(|| {
            invalid(format!("Command \"{}\" does not exist on cluster \"{}\"", c.command_name, meta.name))
        })?;
        let args = encode_command_args(meta, cmd, &c.payload)
            .map_err(|e| invalid(format!("Invalid payload for command \"{}\": Error::{e}", c.command_name)))?;
        commands.push((c.endpoint, meta, cmd, args));
    }
    // The request is timed as a whole, so also when one command requires it.
    let timed_ms = commands.iter().find_map(|(_, _, cmd, _)| normalize_timed(req.timed_ms, cmd));

    let established = Cell::new(false);
    let map = phase_mapper(&established);
    with_timeout_mapped(IM_TIMEOUT_SECS, async {
        let exchange = Exchange::initiate(ctx.matter, &ctx.crypto, ctx.fab_idx, req.node_id).await?;
        established.set(true);
        let mut sender = exchange.invoke_sender(timed_ms).await?;

        let mut chunk = loop {
            match sender.tx().await? {
                TxOutcome::BuildRequest(builder) => {
                    let mut entries = builder
                        .suppress_response(false)?
                        .timed_request(timed_ms.is_some())?
                        .invoke_requests()?;
                    for (i, (endpoint, meta, cmd, args)) in commands.iter().enumerate() {
                        let entry = entries.push()?.path(*endpoint, meta.code, cmd.code)?.data(|w| {
                            Ok(TLVElement::new(args)
                                .to_tlv(&TLVTag::Context(CmdDataTag::Data as u8), w)?)
                        })?;
                        // What ties an answer to its command, needed from two on.
                        entries = if commands.len() > 1 {
                            entry.command_ref(i as u16)?.end()?
                        } else {
                            entry.end()?
                        };
                    }
                    sender = entries.end()?.end()?;
                }
                TxOutcome::GotResponse(c) => break c,
            }
        };

        let mut results: Vec<Option<CommandResult>> = vec![None; commands.len()];
        // The command an answer belongs to; a batch is of no use without the reference.
        let answered = |command_ref: Option<u16>| match command_ref {
            _ if commands.len() == 1 => Some(0),
            Some(i) if usize::from(i) < commands.len() => Some(usize::from(i)),
            _ => {
                tracing::warn!("batched invoke: answer with command reference {command_ref:?}, ignoring it");
                None
            }
        };
        loop {
            match chunk.response()? {
                // A bare success, which only a single command can be answered with.
                None => if let [only] = results.as_mut_slice() {
                    *only = Some(CommandResult { status: SUCCESS, response: None });
                },
                Some(resp) => {
                    for r in resp.invoke_responses.iter().flat_map(|responses| responses.iter()) {
                        let (command_ref, result) = match r? {
                            CmdResp::Status(s) => {
                                (s.command_ref, CommandResult { status: device_status(&s.status), response: None })
                            }
                            CmdResp::Cmd(data) => {
                                let Some(i) = answered(data.command_ref) else { continue };
                                let (_, meta, cmd, _) = &commands[i];
                                let response = match cmd.output.and_then(|o| meta.find_struct(o)) {
                                    Some(out) => tlv_json::tlv_to_json_named(&data.data, out.fields, meta)?,
                                    None => tlv_json::tlv_to_json(&data.data)?,
                                };
                                (data.command_ref, CommandResult { status: SUCCESS, response: Some(response) })
                            }
                        };
                        if let Some(i) = answered(command_ref) {
                            results[i].get_or_insert(result);
                        }
                    }
                }
            }
            match chunk.complete().await? {
                Some(next) => chunk = next,
                None => break,
            }
        }

        let unanswered = DeviceStatus { status: IMStatusCode::NoCommandResponse as u8, cluster_status: None };
        Ok(results
            .into_iter()
            .map(|r| r.unwrap_or(CommandResult { status: unanswered, response: None }))
            .collect())
    }, |e: Error| if e.code() == ErrorCode::NoSpace {
        StackError::new(StackErrorKind::InvalidArguments, "The commands do not fit in one Matter message")
    } else { map(e) })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use rs_matter::tlv::{FromTLV as _, TLVWrite as _};
    use serde_json::{json, Value};

    #[test]
    fn a_write_has_one_status_per_endpoint_and_a_failure_wins() {
        let status = |endpoint, attr, code, cluster_status| AttrStatus {
            path: AttrPath::from_gp(&GenericPath::new(Some(endpoint), Some(6), Some(attr))),
            status: Status::new(code, core::num::NonZeroU8::new(cluster_status)),
        };
        let answered = [
            status(1, 0, IMStatusCode::Success, 0),
            status(1, 0, IMStatusCode::ConstraintError, 3),
            status(1, 0, IMStatusCode::Busy, 0),
            status(2, 0, IMStatusCode::Success, 0),
            // Not the attribute that was written.
            status(3, 1, IMStatusCode::Success, 0),
        ];
        let mut req = WriteRequest {
            node_id: 1, endpoint: None, cluster: 6, attribute: 0, value: Value::Null,
            timed_ms: None, data_version: None,
        };
        let failed = WriteStatus {
            endpoint: 1,
            status: DeviceStatus { status: 0x87, cluster_status: Some(3) },
        };
        assert_eq!(
            write_statuses(&answered, &req),
            [failed, WriteStatus { endpoint: 2, status: SUCCESS }]
        );
        req.endpoint = Some(1);
        assert_eq!(write_statuses(&answered, &req), [failed]);
    }

    #[test]
    fn a_report_keeps_versions_and_statuses_next_to_the_values() {
        // One attribute with a data version, one path answered with a status.
        let bytes = encode_anonymous(|w| {
            w.start_struct(&TLVTag::Anonymous)?;
            w.start_array(&TLVTag::Context(1))?;
            w.start_struct(&TLVTag::Anonymous)?; // AttributeReportIB
            w.start_struct(&TLVTag::Context(1))?; // AttributeDataIB
            w.u32(&TLVTag::Context(0), 4_000_000_000)?;
            path(w, 1, 1, 6, 0)?;
            w.bool(&TLVTag::Context(2), true)?;
            w.end_container()?;
            w.end_container()?;
            w.start_struct(&TLVTag::Anonymous)?;
            w.start_struct(&TLVTag::Context(0))?; // AttributeStatusIB
            path(w, 0, 9, 6, 0)?;
            w.start_struct(&TLVTag::Context(1))?;
            w.u8(&TLVTag::Context(0), 0x7f)?;
            w.end_container()?;
            w.end_container()?;
            w.end_container()?;
            w.end_container()?;
            Ok(w.end_container()?)
        })
        .expect("build");
        fn path(w: &mut impl rs_matter::tlv::TLVWrite, tag: u8, e: u16, c: u32, a: u32) -> Result<(), Error> {
            w.start_list(&TLVTag::Context(tag))?;
            w.u16(&TLVTag::Context(2), e)?;
            w.u32(&TLVTag::Context(3), c)?;
            w.u32(&TLVTag::Context(4), a)?;
            Ok(w.end_container()?)
        }

        let mut report = Report::new("test".into());
        report.absorb(&ReportDataResp::from_tlv(&TLVElement::new(&bytes)).expect("parse"));
        let report = report.finish();
        assert_eq!(report.attributes, [("1/6/0".to_string(), json!(true))]);
        assert_eq!(report.data_versions, [("1/6".to_string(), 4_000_000_000)]);
        assert_eq!(
            report.attribute_status,
            [("9/6/0".to_string(), DeviceStatus { status: 0x7f, cluster_status: None })]
        );
    }

    #[test]
    fn a_wildcard_in_a_status_path_is_a_star() {
        assert_eq!(status_path(None, Some(6), None), "*/6/*");
    }
}
