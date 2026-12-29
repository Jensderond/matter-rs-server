// A matter.js light that can only be paired over Bluetooth, together with a
// `--ble-proxy` client that "sees" it. There is no radio: the two talk through a
// GATT service made of function calls. All of the above it is real: the /ble
// protocol, BTP (matter.js' peripheral side), PASE, NetworkCommissioning, and then
// mDNS and CASE over the network.
//
//   npm install --prefix /tmp/matterjs @matter/main@0.18.2
//   NODE_PATH=/tmp/matterjs/node_modules MATTER_STORAGE_PATH=/tmp/ble-device \
//     node scripts/virtual-ble-device.cjs ws://127.0.0.1:5580/ble
//
// Environment:
//   NETWORK           wifi (default) or thread
//   NETWORK_PASSWORD  what the Wi-Fi password has to be, else joining fails
//   MATTER_PORT       the UDP port for Matter, 5540 by default
//   ONE_RADIO         set for a device that loses Bluetooth when it joins
const { networkInterfaces } = require("node:os");
const { Bytes, Environment, ServerNode, VendorId } = require("@matter/main");
const { NetworkCommissioningServer } = require("@matter/main/behaviors/network-commissioning");
const { NetworkCommissioning } = require("@matter/main/clusters/network-commissioning");
const { OnOffLightDevice } = require("@matter/main/devices/on-off-light");
const { Ble, BleChannel, BtpSessionHandler } = require("@matter/main/protocol");

const url = process.argv[2];
const THREAD = process.env.NETWORK === "thread";
const MTU = 247;
const PORT = Number(process.env.MATTER_PORT ?? 5540);
const ADDRESS = "C0:FF:EE:00:00:01";
const SERVICE = "0000fff6-0000-1000-8000-00805f9b34fb";
const C1 = "18ee2ef5-263d-4559-959f-4f9c429f9d11";
const C2 = "18ee2ef5-263d-4559-959f-4f9c429f9d12";

// Without it, matterjs-without-ipv6.cjs makes the IPv6 socket serve IPv4.
const HAS_IPV6 = Object.values(networkInterfaces()).flat().some(a => a.family === "IPv6");

const log = text => console.log(`virtual device: ${text}`);

// --- the device's side of the Bluetooth link ---------------------------------

/** One GATT connection, as matter.js wants to see it. */
class Link extends BleChannel {
    #session;
    #handshake;
    #messages = [];
    #waiter;
    #listeners = new Set();

    constructor(radio, notify, hangUp) {
        super();
        Object.assign(this, { radio, notify, hangUp, name: `ble://${ADDRESS}`, ended: false });
    }

    write(data) {
        if (data.length === 9 && data[0] === 0x65 && data[1] === 0x6c) {
            this.#handshake = data;
        } else {
            this.#session?.handleIncomingBleData(data).catch(e => log(`bad BTP packet: ${e}`));
        }
    }

    async subscribe() {
        const session = await BtpSessionHandler.createFromHandshakeRequest(
            MTU - 3,
            this.#handshake,
            async data => this.notify(data),
            async () => this.end(true),
            async data => {
                this.#messages.push(data);
                this.#waiter?.();
                this.radio.onMessage?.(this, data);
            },
        );
        this.#session = session;
    }

    async send(data) {
        await this.#session?.sendMatterMessage(data);
    }

    async close() {
        await this.end(true);
    }

    async end(byDevice) {
        if (this.ended) return;
        this.ended = true;
        this.#waiter?.();
        await this.#session?.close();
        this.#listeners.forEach(listener => listener());
        this.emitClosed();
        if (byDevice) this.hangUp();
    }

    onClose(listener) {
        this.#listeners.add(listener);
        return { close: async () => void this.#listeners.delete(listener) };
    }

    async *[Symbol.asyncIterator]() {
        while (!this.ended) {
            if (this.#messages.length) yield this.#messages.shift();
            else await new Promise(resolve => (this.#waiter = resolve));
        }
    }
}

const radio = {
    advertisement: undefined,
    link: undefined,
    onMessage: undefined,
    changed: () => {},

    onData(listener) {
        this.onMessage = listener;
        return { close: async () => (this.onMessage = undefined) };
    },
    openChannel() {
        throw new Error("peripheral only");
    },
    supports: type => type === "ble",
    async close() {
        await this.link?.close();
    },
    async advertise(data) {
        // Flags, then the service data: length, type, 0xfff6, 8 bytes.
        this.advertisement = Bytes.of(data).slice(7, 15);
        this.changed();
    },
    async stopAdvertising() {
        this.advertisement = undefined;
    },
};

class VirtualBle extends Ble {
    peripheralInterface = radio;
    get centralInterface() {
        throw new Error("peripheral only");
    }
    get scanner() {
        throw new Error("peripheral only");
    }
}

// --- the proxy client --------------------------------------------------------

function runProxyClient() {
    const socket = new WebSocket(url);
    socket.binaryType = "arraybuffer";
    const send = message => socket.readyState === WebSocket.OPEN && socket.send(JSON.stringify(message));
    let scanning = false;
    let handle = 0;

    const base64 = data => Buffer.from(data).toString("base64");
    const report = () => {
        if (!scanning || !radio.advertisement || radio.link) return;
        send({
            event: "device_discovered",
            data: {
                address: ADDRESS,
                name: "virtual",
                rssi: -50,
                connectable: true,
                service_data: { [SERVICE]: base64(radio.advertisement) },
            },
        });
    };
    radio.changed = report;
    // Like a real one, which is heard more than once. (Home Assistant's client
    // does report it only once, unless the scan is restarted.)
    setInterval(report, 1000).unref();

    const commands = {
        start_scan() {
            scanning = true;
            setTimeout(report);
        },
        stop_scan() {
            scanning = false;
        },
        connect() {
            if (radio.link) throw new Error("already_connected");
            const mine = ++handle;
            radio.link = new Link(
                radio,
                data => {
                    const frame = Buffer.alloc(3 + data.length);
                    frame[0] = 2;
                    frame.writeUInt16BE(mine, 1);
                    frame.set(Bytes.of(data), 3);
                    socket.send(frame);
                },
                () => {
                    radio.link = undefined;
                    log("hung up");
                    send({ event: "disconnected", data: { connection_handle: mine, reason: "remote" } });
                },
            );
            log("connected");
            return { connection_handle: mine, mtu: MTU };
        },
        disconnect() {
            const { link } = radio;
            radio.link = undefined;
            log("disconnected");
            return void link?.end(false);
        },
        discover_services: () => ({ services: [{ uuid: "1800" }, { uuid: SERVICE }] }),
        discover_characteristics: () => ({
            characteristics: [
                { uuid: C1, properties: ["write"] },
                { uuid: C2, properties: ["indicate"] },
            ],
        }),
        async write_and_subscribe({ write_value }) {
            radio.link.write(new Uint8Array(Buffer.from(write_value, "base64")));
            await radio.link.subscribe();
        },
    };

    socket.onopen = () => send({ type: "hello", version: 1 });
    socket.onerror = () => log("no connection to the server");
    socket.onclose = () => process.exit(0);
    socket.onmessage = async ({ data }) => {
        if (typeof data !== "string") {
            radio.link?.write(new Uint8Array(data).slice(3));
            return;
        }
        const { id, command, args, type } = JSON.parse(data);
        if (type) return log(`proxy client: ${data}`);
        try {
            send({ id, success: true, result: (await commands[command](args)) ?? {} });
        } catch (e) {
            send({ id, success: false, error: "failed", message: String(e) });
        }
    };
}

// --- the device --------------------------------------------------------------

const { NetworkCommissioningStatus } = NetworkCommissioning;
const NETWORK_ID = { wifi: args => args.ssid, thread: args => args.operationalDataset.slice(0, 8) };

class NetworkServer extends NetworkCommissioningServer.with(
    THREAD ? "ThreadNetworkInterface" : "WiFiNetworkInterface",
) {
    #add(networkId) {
        this.state.networks = [{ networkId, connected: false }];
        return { networkingStatus: NetworkCommissioningStatus.Success, networkIndex: 0 };
    }

    addOrUpdateWiFiNetwork(args) {
        const { NETWORK_PASSWORD: wanted } = process.env;
        radio.rejected = wanted !== undefined && Buffer.from(Bytes.of(args.credentials)).toString() !== wanted;
        return this.#add(NETWORK_ID.wifi(args));
    }

    addOrUpdateThreadNetwork(args) {
        log(`got a Thread dataset of ${args.operationalDataset.byteLength} bytes`);
        return this.#add(NETWORK_ID.thread(args));
    }

    async connectNetwork({ networkId }) {
        if (radio.rejected) {
            return { networkingStatus: NetworkCommissioningStatus.AuthFailure, errorValue: null };
        }
        this.state.networks = [{ networkId, connected: true }];
        log(`joined a network with id ${Buffer.from(Bytes.of(networkId)).toString("hex")}`);
        if (process.env.ONE_RADIO) await radio.link?.close();
        return { networkingStatus: NetworkCommissioningStatus.Success, errorValue: null };
    }
}

async function main() {
    Environment.default.set(Ble, new VirtualBle());
    const networkState = THREAD
        ? { supportedThreadFeatures: {}, threadVersion: 4 }
        : { supportedWiFiBands: [NetworkCommissioning.WiFiBand["2G4"]] };
    const node = await ServerNode.create(ServerNode.RootEndpoint.with(NetworkServer), {
        id: "virtual-ble-device",
        network: { ble: true, discoveryCapabilities: { ble: true, onIpNetwork: false }, ipv4: HAS_IPV6, port: PORT },
        commissioning: { passcode: 20202021, discriminator: 3840 },
        basicInformation: { vendorName: "virtual", productName: "virtual", vendorId: VendorId(0xfff1), productId: 0x8000 },
        networkCommissioning: {
            maxNetworks: 1,
            networks: [],
            interfaceEnabled: true,
            lastNetworkingStatus: null,
            lastNetworkId: null,
            lastConnectErrorValue: null,
            scanMaxTimeSeconds: 10,
            connectMaxTimeSeconds: 20,
            ...networkState,
        },
    });
    await node.add(OnOffLightDevice, { id: "light" });
    runProxyClient();
    // Prints the pairing codes.
    await node.run();
}

main().catch(e => {
    console.error(e);
    process.exit(1);
});
