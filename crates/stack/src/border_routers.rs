//! Finds Thread border routers over mDNS, for [`BorderRouters`] to keep.
//!
//! rs-matter has a browser of its own ([`crate::mdns`]), but it looks for Matter nodes
//! only. This one runs next to it on a thread and sockets of its own. Those are bound to
//! the multicast group instead of to all addresses: port 5353 is shared with rs-matter
//! and possibly with avahi, and a reply sent to one of them directly must not end up here.
//!
//! It does not have to be quick, so it is quiet: it asks a few times after the start and
//! then twice an hour. Border routers announce themselves when they appear or change.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6, UdpSocket};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_io::{Async, Timer};
use domain::base::name::ToLabelIter;
use domain::base::{Message, MessageBuilder, Name, Rtype, ToName};
use domain::rdata::AllRecordData;
use futures_lite::future;
use matter_rs_controller::border_routers::{BorderRouters, Service, Source};
use socket2::{Domain, Protocol, Socket, Type};

const PORT: u16 = 5353;
const GROUP_V4: Ipv4Addr = Ipv4Addr::new(224, 0, 0, 251);
const GROUP_V6: Ipv6Addr = Ipv6Addr::new(0xff02, 0, 0, 0, 0, 0, 0, 0xfb);

const SERVICES: [(Source, &str); 2] =
    [(Source::Meshcop, "_meshcop._udp.local."), (Source::Trel, "_trel._udp.local.")];

/// Between the first two questions, doubled for every one after that.
const ASK_MIN: Duration = Duration::from_secs(1);
/// Well within the 75 minutes most records are valid.
const ASK_MAX: Duration = Duration::from_secs(30 * 60);
const TICK: Duration = Duration::from_secs(1);
/// When the network is not there, or not yet.
const RETRY: Duration = Duration::from_secs(10);

/// A record that is withdrawn lives on this long (RFC 6762 §10.1), and an address that is
/// replaced as well (§10.2).
const GRACE: Duration = Duration::from_secs(1);
const MAX_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// Anything on the LAN can fill these.
const MAX_INSTANCES: usize = 512;
const MAX_ADDRESSES: usize = 32;
/// Keeps a question well below the size of a packet: a name is at most 255 bytes.
const MAX_QUESTIONS: usize = 4;

/// Starts looking, until the process ends. `interface` is `--primary-interface`.
pub fn spawn(found: Arc<BorderRouters>, interface: Option<String>) {
    let run = move || {
        async_io::block_on(async {
            let mut reported = false;
            loop {
                let Err(e) = browse(&found, interface.as_deref()).await;
                // rs-matter reports the same trouble, as long as it lasts.
                if !reported { tracing::warn!("cannot look for Thread border routers, will keep trying: {e}"); }
                reported = true;
                Timer::after(RETRY).await;
            }
        })
    };
    if let Err(e) = std::thread::Builder::new().name("border-routers".into()).spawn(run) {
        tracing::error!("could not start looking for Thread border routers: {e}");
    }
}

struct Link {
    socket: Async<UdpSocket>,
    group: SocketAddr,
}

/// One socket for IPv4 and one for IPv6, or whichever of them works.
fn links(interface: Option<&str>) -> std::io::Result<Vec<Link>> {
    let interface = crate::mdns::current_interface(&if_addrs::get_if_addrs()?, interface)
        .map_err(|e| std::io::Error::other(e.to_string()))?;
    let open = |domain, group: SocketAddr, join: &dyn Fn(&Socket) -> std::io::Result<()>| {
        let socket = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))?;
        socket.set_reuse_address(true)?;
        #[cfg(unix)]
        socket.set_reuse_port(true)?;
        if domain == Domain::IPV6 { socket.set_only_v6(true)?; }
        socket.bind(&group.into())?;
        join(&socket)?;
        Ok(Link { socket: Async::new(socket.into())?, group })
    };
    let v4 = open(Domain::IPV4, (GROUP_V4, PORT).into(), &|s| {
        s.set_multicast_if_v4(&interface.ipv4)?;
        s.set_multicast_ttl_v4(255)?;
        s.join_multicast_v4(&GROUP_V4, &interface.ipv4)
    });
    let v6 = open(Domain::IPV6, SocketAddrV6::new(GROUP_V6, PORT, 0, interface.index).into(), &|s| {
        s.set_multicast_if_v6(interface.index)?;
        s.set_multicast_hops_v6(255)?;
        s.join_multicast_v6(&GROUP_V6, interface.index)
    });
    tracing::debug!("looking for Thread border routers on {}", interface.name);
    match (v4, v6) {
        (Err(e), Err(_)) => Err(e),
        (v4, v6) => Ok([v4, v6].into_iter().filter_map(|link: std::io::Result<Link>| {
            link.inspect_err(|e| tracing::debug!("no mDNS over one of IPv4 and IPv6: {e}")).ok()
        }).collect()),
    }
}

async fn browse(found: &BorderRouters, interface: Option<&str>) -> std::io::Result<std::convert::Infallible> {
    let links = links(interface)?;
    let mut cache = Cache::new(Instant::now());
    let (mut v4, mut v6) = (vec![0; 9000], vec![0; 9000]);
    loop {
        for query in cache.tick(Instant::now(), found) {
            let mut sent = Err(std::io::Error::other("no socket"));
            for link in &links {
                sent = link.socket.send_to(&query, link.group).await.map(|_| ()).or(sent);
            }
            sent?;
        }
        let next_tick = Instant::now() + TICK;
        loop {
            let received = future::or(
                future::or(receive(links.first(), &mut v4), receive(links.get(1), &mut v6)),
                async { Timer::at(next_tick).await; Ok(None) },
            );
            match received.await? {
                Some(packet) => cache.receive(&packet, Instant::now(), found),
                None => break,
            }
            if Instant::now() >= next_tick { break; } // also when it is busy
        }
    }
}

async fn receive(link: Option<&Link>, buffer: &mut [u8]) -> std::io::Result<Option<Vec<u8>>> {
    match link {
        Some(link) => link.socket.recv(buffer).await.map(|n| Some(buffer[..n].to_vec())),
        None => future::pending().await,
    }
}

/// When to ask for something again.
struct Asking {
    at: Instant,
    interval: Duration,
}

impl Asking {
    fn from(at: Instant) -> Self { Self { at, interval: ASK_MIN } }

    fn is_due(&mut self, now: Instant) -> bool {
        if now < self.at { return false; }
        self.at = now + self.interval;
        self.interval = (self.interval * 2).min(ASK_MAX);
        true
    }
}

struct Instance {
    source: Source,
    name: Name<Vec<u8>>,
    /// The first label of the name, as text.
    label: String,
    txt: Option<Vec<(String, Vec<u8>)>>,
    /// The key of its host, the host name as it was written, and the port.
    srv: Option<(String, String, u16)>,
    expires: Instant,
    /// When to ask again, once it is complete: before it expires.
    refresh: Instant,
    asking: Asking,
    /// The border router it was last counted for.
    ext_address: Option<String>,
}

struct Host {
    name: Name<Vec<u8>>,
    /// With the moment each was last heard.
    addresses: Vec<(IpAddr, Instant)>,
    asking: Asking,
}

/// What the network said so far. Names are the keys, in lowercase.
struct Cache {
    browsing: Asking,
    instances: HashMap<String, Instance>,
    hosts: HashMap<String, Host>,
}

/// A name as text. Without escaping: it is for people, and for looking things up.
fn text(name: &impl ToLabelIter) -> String {
    let labels: Vec<_> = name.iter_labels().filter(|l| !l.is_root())
        .map(|l| String::from_utf8_lossy(l.as_slice()).into_owned()).collect();
    labels.join(".")
}

fn source_of(key: &str) -> Option<Source> {
    SERVICES.iter()
        .find(|(_, service)| key.strip_suffix(service.trim_end_matches('.')).is_some_and(|rest| rest.ends_with('.')))
        .map(|(source, _)| *source)
}

impl Cache {
    fn new(now: Instant) -> Self {
        Self { browsing: Asking::from(now), instances: HashMap::new(), hosts: HashMap::new() }
    }

    /// Forgets what expired, and returns the questions to ask now.
    fn tick(&mut self, now: Instant, found: &BorderRouters) -> Vec<Vec<u8>> {
        self.instances.retain(|_, instance| {
            if instance.expires > now { return true; }
            tracing::debug!("{:?} is gone", instance.label);
            if let Some(ext_address) = &instance.ext_address { found.gone(instance.source, ext_address); }
            false
        });
        let in_use: HashSet<&String> = self.instances.values().filter_map(|i| Some(&i.srv.as_ref()?.0)).collect();
        self.hosts.retain(|key, _| in_use.contains(key));

        let mut questions = Vec::new();
        if self.browsing.is_due(now) {
            for (_, service) in SERVICES {
                questions.push((service.parse().expect("a valid name"), Rtype::PTR));
            }
        }
        for instance in self.instances.values_mut() {
            if instance.asking.is_due(now) {
                questions.push((instance.name.clone(), Rtype::SRV));
                questions.push((instance.name.clone(), Rtype::TXT));
            }
        }
        for host in self.hosts.values_mut().filter(|h| h.addresses.is_empty()) {
            if host.asking.is_due(now) {
                questions.push((host.name.clone(), Rtype::A));
                questions.push((host.name.clone(), Rtype::AAAA));
            }
        }
        questions.chunks(MAX_QUESTIONS).map(|chunk| {
            let mut query = MessageBuilder::new_vec().question();
            for question in chunk {
                query.push(question).expect("a vector has room");
            }
            query.finish()
        }).collect()
    }

    fn receive(&mut self, packet: &[u8], now: Instant, found: &BorderRouters) {
        let Ok(message) = Message::from_octets(packet) else { return };
        if !message.header().qr() { return; }
        let (Ok(answer), Ok(additional)) = (message.answer(), message.additional()) else { return };
        let records: Vec<_> = answer.chain(additional).map_while(Result::ok).collect();

        let mut touched = HashSet::new();
        for record in &records {
            let owner = record.owner();
            let key = text(&owner).to_lowercase();
            let ttl = Duration::from_secs(record.ttl().as_secs().into()).min(MAX_TTL);
            let Ok(record) = record.to_any_record::<AllRecordData<_, _>>() else { continue };
            match record.data() {
                AllRecordData::Ptr(ptr) => {
                    if !SERVICES.iter().any(|(_, s)| s.trim_end_matches('.') == key) { continue; }
                    let instance = text(ptr.ptrdname()).to_lowercase();
                    self.instance(&instance, ptr.ptrdname(), ttl, now);
                }
                AllRecordData::Txt(txt) => {
                    let Some(instance) = self.instance(&key, &owner, ttl, now) else { continue };
                    instance.txt = Some(txt.iter().filter_map(txt_entry).collect());
                    instance.refresh = now + ttl * 4 / 5;
                    touched.insert(key);
                }
                AllRecordData::Srv(srv) => {
                    let host = text(srv.target());
                    // No service at all (RFC 2782), or only a name that is claimed.
                    if host.is_empty() || srv.port() == 0 { continue; }
                    let Some(instance) = self.instance(&key, &owner, ttl, now) else { continue };
                    let host_key = host.to_lowercase();
                    instance.srv = Some((host_key.clone(), host, srv.port()));
                    self.hosts.entry(host_key).or_insert_with(|| Host {
                        name: srv.target().to_name(), addresses: vec![], asking: Asking::from(now + ASK_MIN),
                    });
                    touched.insert(key);
                }
                _ => {}
            }
        }
        // Second, because the hosts are only known by now.
        for record in &records {
            let key = text(&record.owner()).to_lowercase();
            let Some(host) = self.hosts.get_mut(&key) else { continue };
            let Ok(data) = record.to_any_record::<AllRecordData<_, _>>() else { continue };
            let ip: IpAddr = match data.data() {
                AllRecordData::A(a) => a.addr().into(),
                AllRecordData::Aaaa(a) => a.addr().into(),
                _ => continue,
            };
            let replaces_all = record.class().to_int() & 0x8000 != 0;
            host.addresses.retain(|(known, seen)| {
                let outdated = replaces_all && known.is_ipv4() == ip.is_ipv4() && now - *seen > GRACE;
                *known != ip && !outdated
            });
            if record.ttl().as_secs() > 0 && host.addresses.len() < MAX_ADDRESSES {
                host.addresses.push((ip, now));
            }
            let users = self.instances.iter().filter(|(_, i)| i.srv.as_ref().is_some_and(|srv| srv.0 == key));
            touched.extend(users.map(|(instance, _)| instance.clone()));
        }
        for key in touched {
            self.report(&key, found);
        }
    }

    /// The instance with this name, if it is one of a border router. A TTL of zero
    /// withdraws it.
    fn instance(&mut self, key: &str, name: &impl ToName, ttl: Duration, now: Instant) -> Option<&mut Instance> {
        let source = source_of(key)?;
        if ttl.is_zero() {
            if let Some(instance) = self.instances.get_mut(key) { instance.expires = now + GRACE; }
            return None;
        }
        if !self.instances.contains_key(key) && self.instances.len() >= MAX_INSTANCES {
            tracing::debug!("more than {MAX_INSTANCES} border router services announced, ignoring {key:?}");
            return None;
        }
        let instance = self.instances.entry(key.to_string()).or_insert_with(|| Instance {
            source, name: name.to_name(),
            label: name.iter_labels().next().map(|l| String::from_utf8_lossy(l.as_slice()).into_owned())
                .unwrap_or_default(),
            txt: None, srv: None, expires: now, refresh: now, asking: Asking::from(now + ASK_MIN), ext_address: None,
        });
        instance.expires = instance.expires.max(now + ttl);
        Some(instance)
    }

    fn report(&mut self, key: &str, found: &BorderRouters) {
        let Some(instance) = self.instances.get_mut(key) else { return };
        let host = instance.srv.as_ref().and_then(|srv| self.hosts.get(&srv.0));
        // Without its TXT record it is not known whose service this is.
        let Some(txt) = instance.txt.clone() else { return };
        if instance.srv.is_some() && instance.asking.at < instance.refresh {
            instance.asking = Asking::from(instance.refresh);
        }
        let service = Service {
            instance: instance.label.clone(),
            txt,
            srv: instance.srv.as_ref().map(|(_, host, port)| (host.clone(), *port)),
            addresses: host.map(|h| h.addresses.iter().map(|(ip, _)| *ip).collect()).unwrap_or_default(),
        };
        instance.ext_address = service.ext_address(instance.source);
        found.resolved(instance.source, &service);
    }
}

/// `key=value`, where the value is binary. No key means it is to be ignored (RFC 6763
/// §6.4).
fn txt_entry(entry: &[u8]) -> Option<(String, Vec<u8>)> {
    let mut parts = entry.splitn(2, |b| *b == b'=');
    let key = parts.next().filter(|key| !key.is_empty())?;
    Some((String::from_utf8_lossy(key).into_owned(), parts.next().unwrap_or_default().to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use domain::base::iana::Class;
    use domain::base::{Record, Ttl};
    use domain::rdata::{Aaaa, Ptr, Srv, Txt, A};

    const FLUSH: u16 = 0x8001;
    const INSTANCE: &str = "OpenThread\\032BR._meshcop._udp.local.";

    fn name(s: &str) -> Name<Vec<u8>> { s.parse().unwrap() }

    /// What a border router sends, with the same TTL for every record.
    struct Announcement { ttl: u32, records: Vec<(Name<Vec<u8>>, Data)> }

    enum Data { Ptr(&'static str), Srv(&'static str, u16), Txt(Vec<Vec<u8>>), Ip(IpAddr) }

    impl Announcement {
        fn packet(&self) -> Vec<u8> {
            let mut m = MessageBuilder::new_vec();
            m.header_mut().set_qr(true);
            let mut m = m.answer();
            let (ttl, class) = (Ttl::from_secs(self.ttl), Class::from_int(FLUSH));
            for (owner, data) in &self.records {
                match data {
                    Data::Ptr(to) => m.push(Record::new(owner, Class::IN, ttl, Ptr::new(name(to)))),
                    Data::Srv(host, port) => m.push(Record::new(owner, class, ttl, Srv::new(0, 0, *port, name(host)))),
                    Data::Txt(entries) => {
                        let wire: Vec<u8> = entries.iter()
                            .flat_map(|e| [&[e.len() as u8], e.as_slice()].concat()).collect();
                        m.push(Record::new(owner, class, ttl, Txt::from_octets(wire).unwrap()))
                    }
                    Data::Ip(IpAddr::V4(ip)) => m.push(Record::new(owner, class, ttl, A::new(*ip))),
                    Data::Ip(IpAddr::V6(ip)) => m.push(Record::new(owner, class, ttl, Aaaa::new(*ip))),
                }.unwrap();
            }
            m.finish()
        }
    }

    fn txt() -> Data {
        Data::Txt(vec![b"nn=Home=1".to_vec(), [b"xa=".as_slice(), &[0xAA; 8]].concat(), b"".to_vec(), b"=x".to_vec()])
    }

    fn ip(s: &str) -> IpAddr { s.parse().unwrap() }

    fn questions(packets: &[Vec<u8>]) -> Vec<(String, Rtype)> {
        packets.iter().flat_map(|p| {
            let m = Message::from_octets(p.clone()).unwrap();
            m.question().map(|q| q.unwrap()).map(|q| (text(q.qname()), q.qtype())).collect::<Vec<_>>()
        }).collect()
    }

    fn setup() -> (Cache, BorderRouters, Instant) {
        let now = Instant::now();
        let mut cache = Cache::new(now);
        let found = BorderRouters::default();
        cache.tick(now, &found); // the first round of questions
        (cache, found, now)
    }

    #[test]
    fn an_announcement_in_one_packet_needs_no_questions() {
        let (mut cache, found, now) = setup();
        let all = Announcement { ttl: 4500, records: vec![
            // The address first: nobody promises an order.
            (name("BR.local."), Data::Ip(ip("192.0.2.7"))),
            (name("_meshcop._udp.local."), Data::Ptr(INSTANCE)),
            (name(INSTANCE), txt()),
            (name(INSTANCE), Data::Srv("br.local.", 49154)),
        ] };
        cache.receive(&all.packet(), now, &found);
        let e = &found.list()[0];
        assert_eq!(e.ext_address_hex, "AAAAAAAAAAAAAAAA");
        assert_eq!((e.network_name.as_deref(), e.hostname.as_deref()), (Some("Home=1"), Some("br.local")));
        assert_eq!((e.meshcop_port, e.addresses.clone()), (Some(49154), vec![ip("192.0.2.7")]));

        let asked = questions(&cache.tick(now + Duration::from_secs(5), &found));
        assert!(asked.iter().all(|(_, kind)| *kind == Rtype::PTR), "{asked:?}");
        // And again before it expires.
        let asked = questions(&cache.tick(now + Duration::from_secs(3700), &found));
        assert!(asked.contains(&("OpenThread BR._meshcop._udp.local".into(), Rtype::TXT)), "{asked:?}");
        assert_eq!(found.list()[0].sources, [Source::Meshcop]);
    }

    #[test]
    fn what_is_missing_is_asked_for() {
        let (mut cache, found, now) = setup();
        let at = |secs| now + Duration::from_secs(secs);
        let send = |cache: &mut Cache, secs, owner: &str, data| {
            cache.receive(&Announcement { ttl: 4500, records: vec![(name(owner), data)] }.packet(), at(secs), &found);
        };
        send(&mut cache, 0, "_meshcop._udp.local.", Data::Ptr(INSTANCE));
        let asked = questions(&cache.tick(at(1), &found));
        for kind in [Rtype::SRV, Rtype::TXT] {
            assert!(asked.contains(&("OpenThread BR._meshcop._udp.local".into(), kind)), "{asked:?}");
        }
        send(&mut cache, 1, INSTANCE, txt());
        send(&mut cache, 1, INSTANCE, Data::Srv("br.local.", 1));
        let asked = questions(&cache.tick(at(3), &found));
        assert!(asked.contains(&("br.local".into(), Rtype::AAAA)), "{asked:?}");
        assert!(found.list()[0].addresses.is_empty());

        send(&mut cache, 3, "br.local.", Data::Ip(ip("fd00::7")));
        assert_eq!(found.list()[0].addresses, [ip("fd00::7")]);
        assert!(!questions(&cache.tick(at(60), &found)).iter().any(|(_, kind)| *kind == Rtype::AAAA));
    }

    #[test]
    fn a_new_address_replaces_the_old_one_of_its_kind() {
        let (mut cache, found, now) = setup();
        let send = |cache: &mut Cache, secs, ips: &[&str]| {
            let mut records = vec![(name(INSTANCE), txt()), (name(INSTANCE), Data::Srv("br.local.", 1))];
            records.extend(ips.iter().map(|a| (name("br.local."), Data::Ip(ip(a)))));
            cache.receive(&Announcement { ttl: 120, records }.packet(), now + Duration::from_secs(secs), &found);
        };
        send(&mut cache, 0, &["192.0.2.7", "fd00::7", "fd00::8"]);
        assert_eq!(found.list()[0].addresses.len(), 3);
        send(&mut cache, 10, &["192.0.2.9"]);
        assert_eq!(found.list()[0].addresses, [ip("192.0.2.9"), ip("fd00::7"), ip("fd00::8")]);
    }

    #[test]
    fn a_goodbye_ends_the_service_but_not_the_entry() {
        let (mut cache, found, now) = setup();
        let records = || vec![(name(INSTANCE), txt()), (name(INSTANCE), Data::Srv("br.local.", 1))];
        cache.receive(&Announcement { ttl: 120, records: records() }.packet(), now, &found);
        cache.receive(&Announcement { ttl: 0, records: records() }.packet(), now, &found);
        assert_eq!(found.list()[0].sources, [Source::Meshcop]);
        cache.tick(now + GRACE, &found);
        assert!(found.list()[0].sources.is_empty());
        cache.tick(now + GRACE * 2, &found);
        assert!(cache.instances.is_empty() && cache.hosts.is_empty());
    }

    #[test]
    fn other_traffic_is_ignored() {
        let (mut cache, found, now) = setup();
        for (service, instance) in [("_matter._tcp.local.", "X._matter._tcp.local."), ("_meshcop._udp.local.", "X._matter._tcp.local.")] {
            let records = vec![(name(service), Data::Ptr("X._matter._tcp.local.")), (name(instance), txt()),
                (name("_meshcop._udp.local."), txt())];
            cache.receive(&Announcement { ttl: 120, records }.packet(), now, &found);
        }
        cache.receive(b"\x00\x01garbage that is long enough", now, &found);
        let query = cache.tick(now + Duration::from_secs(1), &found).remove(0);
        cache.receive(&query, now, &found);
        assert!(cache.instances.is_empty() && found.list().is_empty());
    }
}
