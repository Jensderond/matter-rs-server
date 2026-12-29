//! Bluetooth for commissioning: the BTP transport rs-matter runs PASE over, and
//! the two radios it can go through.
//!
//! - [`Bluetooth::Proxy`]: somebody else's radio, behind `--ble-proxy`. The server
//!   crate speaks the WebSocket protocol; what crosses to this thread are the plain
//!   [`ProxyRequest`]s below. We are the GATT central's brain: rs-matter's [`Btp`]
//!   makes the segments, and `serve_proxy` carries them.
//! - [`Bluetooth::Adapter`]: a BlueZ adapter of this host, behind
//!   `--bluetooth-adapter`, entirely through rs-matter.
//!
//! Everything is cleaned up by dropping: a scan ends when its receiver goes, a
//! connection when its [`ProxyLink`] or [`Connection`] does. Nothing here does
//! anything until a commissioning asks for it.

use core::cell::Cell;
#[cfg(target_os = "linux")]
use core::cell::RefCell;
use core::future::Future;
use core::pin::pin;

use embassy_futures::select::{select, select3, Either, Either3};
use embassy_time::{Duration, Timer};
use matter_rs_controller::stack_api::BluetoothSupport;
use rs_matter::error::Error;
use rs_matter::transport::network::btp::{AdvData, Btp};
use rs_matter::transport::network::mdns::CommissionableFilter;
use rs_matter::transport::network::{Address, BtAddr, NetworkReceive, NetworkSend};
use tokio::sync::{mpsc, oneshot};

/// Where the radio is.
#[derive(Clone, Default)]
pub enum Bluetooth {
    #[default]
    Off,
    Proxy(mpsc::UnboundedSender<ProxyRequest>),
    /// The `<n>` of `hci<n>`.
    Adapter(u32),
}

impl Bluetooth {
    pub(crate) fn support(&self) -> BluetoothSupport {
        match self {
            Bluetooth::Off => BluetoothSupport::None,
            Bluetooth::Proxy(_) => BluetoothSupport::Proxy,
            Bluetooth::Adapter(_) => BluetoothSupport::Adapter,
        }
    }
}

/// What the stack asks of the BLE proxy.
pub enum ProxyRequest {
    /// Report commissionable devices until `found` is closed. An `Err` says why
    /// there is no scan.
    Scan { found: mpsc::UnboundedSender<Result<Advertisement, String>> },
    /// Connect to a device that a scan reported. If `reply` is closed by the time
    /// there is a connection, it is given up again.
    Connect { address: String, reply: oneshot::Sender<Result<ProxyLink, String>> },
}

#[derive(Debug, Clone)]
pub struct Advertisement {
    /// As the proxy spells it; not necessarily a MAC address.
    pub address: String,
    /// The Matter (`fff6`) service data.
    pub service_data: Vec<u8>,
}

/// A connection to a device through the proxy, up to its C1 and C2
/// characteristics. Dropping it disconnects.
pub struct ProxyLink {
    /// The ATT MTU.
    pub mtu: u16,
    pub out: mpsc::UnboundedSender<LinkWrite>,
    /// The C2 indications. An `Err`, or the end, means the connection is gone.
    pub indications: mpsc::UnboundedReceiver<Result<Vec<u8>, String>>,
}

pub enum LinkWrite {
    /// The first: write this BTP handshake request to C1, then subscribe to C2.
    Handshake(Vec<u8>),
    /// Write a segment to C1.
    Segment(Vec<u8>),
}

/// The answer to a handshake request comes at once or not at all.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

/// Longer than the 60s after which the proxy gives up on a client that does not
/// answer, so that its message is the one reported.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(70);

const DISCONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// The ATT MTU every link supports.
const MIN_MTU: u16 = 23;

/// A device that a scan found.
#[derive(Debug, Clone)]
pub(crate) struct Peripheral {
    pub name: String,
    addr: BtAddr,
}

/// The Bluetooth half of the stack; exists only if it is enabled.
pub(crate) struct Ble {
    radio: Bluetooth,
    btp: Btp,
    /// Whether anybody is taking packets out of `btp`.
    linked: Cell<bool>,
    /// `btp` has room for one session.
    turn: tokio::sync::Mutex<()>,
    last_addr: Cell<u32>,
}

/// A connected device: Matter messages to [`Self::addr`] reach it for as long as
/// this and the future of [`Ble::with_radio`] live.
pub(crate) struct Connection {
    pub addr: Address,
    _keep: oneshot::Sender<()>,
    ended: oneshot::Receiver<String>,
    why: Option<String>,
}

impl Connection {
    /// Wait until the connection is gone, and say why.
    pub async fn ended(&mut self) -> String {
        if self.why.is_none() {
            let why = (&mut self.ended).await;
            self.why = Some(why.unwrap_or_else(|_| "the Bluetooth connection ended".into()));
        }
        self.why.clone().unwrap_or_default()
    }
}

/// Hands connections to the future that keeps them going.
pub(crate) struct Radio<'a> {
    ble: &'a Ble,
    jobs: mpsc::UnboundedSender<Job>,
    #[cfg(target_os = "linux")]
    dbus: RefCell<Option<rs_matter::utils::zbus::Connection>>,
}

struct Job {
    link: Link,
    addr: BtAddr,
    dropped: oneshot::Receiver<()>,
    ended: oneshot::Sender<String>,
}

enum Link {
    Proxy(ProxyLink),
    #[cfg(target_os = "linux")]
    BlueZ { dbus: rs_matter::utils::zbus::Connection, adapter: String },
}

impl Ble {
    pub fn new(radio: Bluetooth) -> Option<Self> {
        (radio.support() != BluetoothSupport::None).then(|| Self {
            radio,
            btp: Btp::new(),
            linked: Cell::new(false),
            turn: tokio::sync::Mutex::new(()),
            last_addr: Cell::new(0),
        })
    }

    /// Run `f` with the radio to itself, and keep the connections it makes going.
    pub async fn with_radio<T>(&self, f: impl AsyncFnOnce(&Radio<'_>) -> T) -> T {
        let _turn = self.turn.lock().await;
        let (jobs, mut rx) = mpsc::unbounded_channel();
        let radio = Radio {
            ble: self,
            jobs,
            #[cfg(target_os = "linux")]
            dbus: RefCell::new(None),
        };
        let mut serve = pin!(async {
            while let Some(job) = rx.recv().await {
                self.serve(job).await;
            }
        });
        let result = match select(f(&radio), serve.as_mut()).await {
            Either::First(result) => result,
            Either::Second(()) => unreachable!("`radio` still has the other end of the queue"),
        };
        // Whatever `f` connected to is dropped by now; let it hang up.
        drop(radio);
        within(DISCONNECT_TIMEOUT, serve).await;
        result
    }

    /// Carry the packets of one connection until it ends or is dropped.
    async fn serve(&self, mut job: Job) {
        struct Unlink<'a>(&'a Ble);
        impl Drop for Unlink<'_> {
            fn drop(&mut self) {
                self.0.linked.set(false);
                // Also releases a send that is waiting for room: there is one send
                // loop for all of rs-matter, so that would hold up every node.
                self.0.btp.reset();
            }
        }

        self.btp.reset();
        self.btp.set_initiator(true);
        self.linked.set(true);
        let unlink = Unlink(self);

        let link = async {
            match &mut job.link {
                Link::Proxy(link) => self.serve_proxy(link, job.addr).await,
                #[cfg(target_os = "linux")]
                Link::BlueZ { dbus, adapter } => {
                    use rs_matter::transport::network::btp::bluez;
                    match bluez::run_central(dbus, Some(adapter), job.addr, &self.btp).await {
                        Ok(()) => "the device disconnected".to_string(),
                        Err(e) => format!("the Bluetooth connection failed: Error::{e}"),
                    }
                }
            }
        };
        if let Either::First(reason) = select(link, job.dropped).await {
            tracing::debug!("BLE connection ended: {reason}");
            let _ = job.ended.send(reason);
        }
        drop(unlink);

        // rs-matter leaves the device connected, and so unable to advertise.
        #[cfg(target_os = "linux")]
        if let Link::BlueZ { dbus, adapter } = &job.link {
            if let Some(Err(e)) = within(DISCONNECT_TIMEOUT, disconnect(dbus, adapter, job.addr)).await {
                tracing::debug!("cannot disconnect {}: {e}", job.addr);
            }
        }
    }

    /// The GATT central for a device behind the proxy. Returns why it ended.
    async fn serve_proxy(&self, link: &mut ProxyLink, addr: BtAddr) -> String {
        let mtu = Some(link.mtu.max(MIN_MTU));
        let mut packet = [0; 512];
        let mut handshake_sent = false;
        loop {
            loop {
                let data = match self.btp.process_outgoing(mtu, &mut packet) {
                    Ok(0) => break,
                    Ok(len) => packet[..len].to_vec(),
                    Err(e) => return format!("BTP failed: Error::{e}"),
                };
                let write = if handshake_sent {
                    LinkWrite::Segment(data)
                } else {
                    handshake_sent = true;
                    LinkWrite::Handshake(data)
                };
                if link.out.send(write).is_err() {
                    return "the BLE proxy dropped the connection".into();
                }
            }

            if self.btp.timeout() {
                return "the device stopped answering over Bluetooth".into();
            }
            // `wait_outgoing` returns after a second at the latest.
            match select(link.indications.recv(), self.btp.wait_outgoing()).await {
                Either::First(Some(Ok(data))) => {
                    if let Err(e) = self.btp.process_incoming(mtu, addr, &data) {
                        return format!("the device broke the BTP protocol: Error::{e}");
                    }
                }
                Either::First(Some(Err(reason))) => return reason,
                Either::First(None) => return "the BLE proxy dropped the connection".into(),
                Either::Second(()) => {}
            }
        }
    }
}

impl Radio<'_> {
    /// Scan until a device turns up that matches `filter` and is not in `exclude`.
    /// `Err` if there can be no scan.
    pub async fn find(
        &self,
        filter: &CommissionableFilter,
        exclude: &[String],
    ) -> Result<Peripheral, String> {
        match &self.ble.radio {
            Bluetooth::Off => Err("Bluetooth is off".into()),
            Bluetooth::Proxy(proxy) => {
                let (tx, mut found) = mpsc::unbounded_channel();
                proxy.send(ProxyRequest::Scan { found: tx }).map_err(|_| "the BLE proxy is gone")?;
                loop {
                    let ad = found.recv().await.ok_or("the BLE proxy stopped scanning")??;
                    let matches = AdvData::parse_service_data(&ad.service_data)
                        .is_some_and(|data| data.matches(filter));
                    if matches && !exclude.contains(&ad.address) {
                        return Ok(Peripheral { name: ad.address, addr: self.ble.next_addr() });
                    }
                }
            }
            #[cfg(target_os = "linux")]
            Bluetooth::Adapter(id) => {
                use rs_matter::transport::network::btp::bluez;
                let dbus = self.dbus().await?;
                let adapter = hci(*id);
                // The caller gives up sooner than this.
                let timeout = Some(3600);
                bluez::scan(&dbus, Some(&adapter), filter, timeout, |addr, _| {
                    let name = addr.to_string();
                    (!exclude.contains(&name)).then_some(Peripheral { name, addr })
                })
                .await
                .map_err(|e| format!("cannot scan with {adapter}: Error::{e}"))
            }
            #[cfg(not(target_os = "linux"))]
            Bluetooth::Adapter(_) => Err("a Bluetooth adapter can only be used on Linux".into()),
        }
    }

    /// Connect to `device` and set up a BTP session with it.
    pub async fn connect(&self, device: &Peripheral) -> Result<Connection, String> {
        let link = match &self.ble.radio {
            Bluetooth::Proxy(proxy) => {
                let (reply, link) = oneshot::channel();
                proxy
                    .send(ProxyRequest::Connect { address: device.name.clone(), reply })
                    .map_err(|_| "the BLE proxy is gone")?;
                let link = within(CONNECT_TIMEOUT, link).await.ok_or("connecting took too long")?;
                Link::Proxy(link.map_err(|_| "the BLE proxy is gone")??)
            }
            #[cfg(target_os = "linux")]
            Bluetooth::Adapter(id) => Link::BlueZ { dbus: self.dbus().await?, adapter: hci(*id) },
            _ => return Err("Bluetooth is off".into()),
        };
        // rs-matter connects first and shakes hands then, all of it out of sight.
        let budget = match link {
            Link::Proxy(_) => HANDSHAKE_TIMEOUT,
            #[cfg(target_os = "linux")]
            Link::BlueZ { .. } => CONNECT_TIMEOUT,
        };

        let (keep, dropped) = oneshot::channel();
        let (ended_tx, ended) = oneshot::channel();
        let job = Job { link, addr: device.addr, dropped, ended: ended_tx };
        self.jobs.send(job).map_err(|_| "Bluetooth is off")?;
        let mut connection =
            Connection { addr: Address::Btp(device.addr), _keep: keep, ended, why: None };

        let established = async {
            while !self.ble.btp.is_session_established(device.addr) {
                Timer::after(Duration::from_millis(50)).await;
            }
        };
        let outcome = select3(established, connection.ended(), Timer::after(budget)).await;
        match outcome {
            Either3::First(()) => Ok(connection),
            Either3::Second(reason) => Err(reason),
            Either3::Third(()) => Err("the device did not answer the BTP handshake".into()),
        }
    }

    /// The system bus, connected on first use. BlueZ stops a scan of ours when this
    /// connection goes, which is what ends one that was dropped halfway.
    #[cfg(target_os = "linux")]
    async fn dbus(&self) -> Result<rs_matter::utils::zbus::Connection, String> {
        if let Some(dbus) = &*self.dbus.borrow() {
            return Ok(dbus.clone());
        }
        let dbus = rs_matter::utils::zbus::Connection::system()
            .await
            .map_err(|e| format!("cannot reach BlueZ over D-Bus: {e}"))?;
        *self.dbus.borrow_mut() = Some(dbus.clone());
        Ok(dbus)
    }
}

#[cfg(target_os = "linux")]
async fn disconnect(
    dbus: &rs_matter::utils::zbus::Connection,
    adapter: &str,
    addr: BtAddr,
) -> rs_matter::utils::zbus::Result<()> {
    use rs_matter::utils::zbus_proxies::bluez::device::DeviceProxy;
    let [a, b, c, d, e, f] = addr.0;
    let path = format!("/org/bluez/{adapter}/dev_{a:02X}_{b:02X}_{c:02X}_{d:02X}_{e:02X}_{f:02X}");
    let device = DeviceProxy::builder(dbus).destination("org.bluez")?.path(path)?.build().await?;
    device.disconnect().await
}

#[cfg(target_os = "linux")]
fn hci(id: u32) -> String {
    format!("hci{id}")
}

impl Ble {
    /// An address for a device behind the proxy, whose own need not be a MAC
    /// address. A new one each time, so that no old session is taken for it.
    fn next_addr(&self) -> BtAddr {
        let n = self.last_addr.get().wrapping_add(1);
        self.last_addr.set(n);
        let [a, b, c, d] = n.to_be_bytes();
        // 0x02: locally administered, so never an address of real hardware.
        BtAddr([0x02, 0, a, b, c, d])
    }
}

/// `fut`, or `None` after `budget`.
pub(crate) async fn within<T>(budget: Duration, fut: impl Future<Output = T>) -> Option<T> {
    match select(fut, Timer::after(budget)).await {
        Either::First(value) => Some(value),
        Either::Second(()) => None,
    }
}

/// As the transport for Bluetooth addresses.
impl NetworkSend for &Ble {
    async fn send_to(&mut self, data: &[u8], addr: Address) -> Result<(), Error> {
        if !self.linked.get() {
            // A late message to a device that is gone. `btp` would keep it for the
            // next one, and make the send after it wait for 30s.
            tracing::debug!("dropping a message for {addr}: not connected");
            return Ok(());
        }
        (&self.btp).send_to(data, addr).await
    }
}

impl NetworkReceive for &Ble {
    async fn wait_available(&mut self) -> Result<(), Error> {
        self.btp.wait_available().await
    }

    async fn recv_from(&mut self, buffer: &mut [u8]) -> Result<(usize, Address), Error> {
        (&self.btp).recv_from(buffer).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use embassy_futures::block_on;

    const LOCAL: BtAddr = BtAddr([2; 6]);

    /// The other end: a proxy with one device, that answers each message with the
    /// same message. `hang_up` ends the connection after the first message.
    async fn device(mut requests: mpsc::UnboundedReceiver<ProxyRequest>, hang_up: bool) {
        let mut scan = None;
        while let Some(request) = requests.recv().await {
            let reply = match request {
                ProxyRequest::Scan { found } => {
                    for (address, discriminator) in [("other", 0x01), ("wanted", 0x00)] {
                        let service_data = vec![0, discriminator, 0x0f, 0xf1, 0xff, 0, 0x80, 0];
                        let _ = found.send(Ok(Advertisement { address: address.into(), service_data }));
                    }
                    scan = Some(found);
                    continue;
                }
                ProxyRequest::Connect { address, reply } => {
                    assert!(scan.take().is_some_and(|found| found.is_closed()));
                    assert_eq!(address, "wanted");
                    reply
                }
            };
            let (out, mut writes) = mpsc::unbounded_channel();
            let (tx, indications) = mpsc::unbounded_channel();
            assert!(reply.send(Ok(ProxyLink { mtu: 247, out, indications })).is_ok());

            let btp = Btp::new();
            let mut segment = [0; 512];
            let mut message = [0; 1280];
            loop {
                while let Ok(len @ 1..) = btp.process_outgoing(Some(247), &mut segment) {
                    let _ = tx.send(Ok(segment[..len].to_vec()));
                }
                let received = async {
                    btp.wait_available().await.unwrap();
                };
                match select3(writes.recv(), received, btp.wait_outgoing()).await {
                    Either3::First(None) => break,
                    Either3::First(Some(LinkWrite::Handshake(data) | LinkWrite::Segment(data))) => {
                        btp.process_incoming(Some(247), LOCAL, &data).unwrap();
                    }
                    Either3::Second(()) => {
                        let (len, addr) = (&btp).recv_from(&mut message).await.unwrap();
                        if hang_up {
                            let _ = tx.send(Err("hung up".into()));
                            break;
                        }
                        (&btp).send_to(&message[..len], addr).await.unwrap();
                    }
                    Either3::Third(()) => {}
                }
            }
        }
    }

    fn with_device<T>(hang_up: bool, f: impl AsyncFnOnce(&Ble, &Radio<'_>) -> T) -> T {
        let (tx, rx) = mpsc::unbounded_channel();
        let ble = Ble::new(Bluetooth::Proxy(tx)).unwrap();
        block_on(async {
            let run = ble.with_radio(async |radio: &Radio<'_>| f(&ble, radio).await);
            match select(run, device(rx, hang_up)).await {
                Either::First(result) => result,
                Either::Second(()) => panic!("the proxy ended"),
            }
        })
    }

    fn wanted() -> CommissionableFilter {
        CommissionableFilter { discriminator: Some(0xf00), ..Default::default() }
    }

    async fn echo(mut ble: &Ble, addr: Address, message: &[u8]) -> Option<Vec<u8>> {
        ble.send_to(message, addr).await.unwrap();
        let mut answer = [0; 1280];
        let (len, from) = within(Duration::from_secs(20), ble.recv_from(&mut answer)).await?.unwrap();
        assert_eq!(from, addr);
        Some(answer[..len].to_vec())
    }

    #[test]
    fn messages_cross_a_connection_through_the_proxy() {
        with_device(false, async |ble, radio| {
            let message: Vec<u8> = (0..1000).map(|i| i as u8).collect();
            // The second connection starts from scratch.
            for _ in 0..2 {
                let device = radio.find(&wanted(), &[]).await.unwrap();
                assert_eq!(device.name, "wanted");
                let connection = radio.connect(&device).await.unwrap();
                assert_eq!(echo(ble, connection.addr, &message).await.unwrap(), message);
                assert_eq!(echo(ble, connection.addr, b"again").await.unwrap(), b"again");
            }
        });
    }

    #[test]
    fn a_lost_connection_is_noticed_and_swallows_what_is_sent_to_it() {
        with_device(true, async |mut ble, radio| {
            let device = radio.find(&wanted(), &[]).await.unwrap();
            let mut connection = radio.connect(&device).await.unwrap();
            ble.send_to(b"hello", connection.addr).await.unwrap();
            for _ in 0..2 {
                assert_eq!(connection.ended().await, "hung up");
            }
            // One that waited for room here would hold up every other node.
            for _ in 0..3 {
                let sent = within(Duration::from_secs(1), ble.send_to(b"hello", connection.addr));
                assert!(sent.await.is_some());
            }
        });
    }

    #[test]
    fn a_device_can_be_left_out_of_the_search() {
        with_device(false, async |_, radio| {
            let exclude = ["wanted".to_string()];
            let filter = wanted();
            let search = radio.find(&filter, &exclude);
            assert!(within(Duration::from_millis(100), search).await.is_none());
        });
    }
}
