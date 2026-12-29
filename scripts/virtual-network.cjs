// A home network for crates/server/tests/e2e_network.rs, without any radio: a matter.js
// device that says it is on Wi-Fi, two that say they are on Thread, and a border router
// for that Thread network. The border router is only its mDNS announcement and the REST
// API of OpenThread from before 2024.
//
//   npx -y -p @matter/examples node scripts/virtual-network.cjs eth0
//
// The last line it prints is `ready <REST port> <pairing code>...`. Switching the Wi-Fi
// device on weakens its signal.
const { createRequire } = require("node:module");
const dgram = require("node:dgram");
const http = require("node:http");
const os = require("node:os");
const path = require("node:path");

const bin = process.env.PATH.split(path.delimiter).find(dir => dir.endsWith("node_modules/.bin"));
const load = createRequire(path.join(bin, "..", "network.cjs"));
const { Endpoint, ServerNode } = load("@matter/main");
const { OnOffLightDevice } = load("@matter/main/devices/on-off-light");
const { NetworkCommissioningServer } = load("@matter/main/behaviors/network-commissioning");
const { ThreadNetworkDiagnosticsServer } = load("@matter/main/behaviors/thread-network-diagnostics");
const { WiFiNetworkDiagnosticsServer } = load("@matter/main/behaviors/wi-fi-network-diagnostics");
const { ARecord, DnsCodec, DnsMessageType, PtrRecord, SrvRecord, TxtRecord } = load("@matter/general");

const EXT_PAN_ID = 0x1122334455667788n;
const LEADER = 0x0101010101010101n;
const ROUTER = 0x0202020202020202n;
const BORDER_ROUTER = 0x0303030303030303n;
const hex = id => id.toString(16).padStart(16, "0").toUpperCase();
const bytes = id => Uint8Array.from(Buffer.from(hex(id), "hex"));

async function device(index, network, Diagnostics, state) {
    const server = await ServerNode.create(
        ServerNode.RootEndpoint.with(NetworkCommissioningServer.with(network), Diagnostics),
        {
            id: `device-${index}`,
            network: { port: 5550 + index },
            commissioning: { passcode: 20202021, discriminator: 3000 + 300 * index },
            basicInformation: { uniqueId: `device-${index}`, serialNumber: `device-${index}` },
            ...state,
        },
    );
    const light = new Endpoint(OnOffLightDevice, { id: "onoff" });
    await server.add(light);
    await server.start();
    return { server, light, code: server.state.commissioning.pairingCodes.qrPairingCode };
}

const networkCommissioning = (id, extra) => ({
    maxNetworks: 1, interfaceEnabled: true, lastNetworkingStatus: 0, lastNetworkId: id, lastConnectErrorValue: null,
    networks: [{ networkId: id, connected: true }],
    scanMaxTimeSeconds: 10, connectMaxTimeSeconds: 10, ...extra,
});

async function wifi(index) {
    const node = await device(index, "WiFiNetworkInterface", WiFiNetworkDiagnosticsServer, {
        networkCommissioning: networkCommissioning(Buffer.from("Home Wi-Fi"), { supportedWiFiBands: [0] }),
        wiFiNetworkDiagnostics: {
            bssid: Uint8Array.of(0x10, 0x22, 0x33, 0x44, 0x55, 0x66), securityType: 4, wiFiVersion: 4,
            channelNumber: 6, rssi: -50,
        },
    });
    node.light.events.onOff.onOff$Changed.on(() => node.server.set({ wiFiNetworkDiagnostics: { rssi: -90 } }));
    return node.code;
}

async function thread(index, { extAddress, rloc16, routingRole, neighbors }) {
    const node = await device(index, "ThreadNetworkInterface", ThreadNetworkDiagnosticsServer, {
        networkCommissioning: networkCommissioning(bytes(EXT_PAN_ID), {
            supportedThreadFeatures: { isFullThreadDevice: true }, threadVersion: 4,
        }),
        threadNetworkDiagnostics: {
            channel: 15, routingRole, networkName: "Virtual", panId: 0x1234, extendedPanId: EXT_PAN_ID,
            meshLocalPrefix: null, partitionId: 1, weighting: 64, dataVersion: 1, stableDataVersion: 1,
            leaderRouterId: 1, securityPolicy: null, channelPage0Mask: null, operationalDatasetComponents: null,
            activeNetworkFaultsList: [], routeTable: [], extAddress, rloc16,
            neighborTable: neighbors.map(([address, rloc16, lqi, rssi]) => ({
                extAddress: address, rloc16, lqi, averageRssi: rssi, lastRssi: rssi, age: 1, linkFrameCounter: 1,
                mleFrameCounter: 1, frameErrorRate: 0, messageErrorRate: 0, rxOnWhenIdle: true,
                fullThreadDevice: true, fullNetworkData: true, isChild: false,
            })),
        },
    });
    // It fills this in by itself, with the interfaces of the machine.
    await node.server.set({
        generalDiagnostics: {
            networkInterfaces: [{
                name: "wpan0", isOperational: true, offPremiseServicesReachableIPv4: null,
                offPremiseServicesReachableIPv6: null, hardwareAddress: bytes(extAddress), iPv4Addresses: [],
                iPv6Addresses: [], type: 4,
            }],
        },
    });
    return node.code;
}

/** Answers questions about the border router, like any mDNS responder. */
function announce(address) {
    const service = "_meshcop._udp.local";
    const instance = `Virtual border router.${service}`;
    const host = "virtual-border-router.local";
    // Encoded here, because the codec takes text only.
    const binary = id => Buffer.from(bytes(id)).toString("latin1");
    const txt = Buffer.concat(["rv=1", "nn=Virtual", "vn=Acme", "mn=Pretender", `xa=${binary(BORDER_ROUTER)}`, `xp=${binary(EXT_PAN_ID)}`]
        .map(entry => Buffer.concat([Buffer.of(entry.length), Buffer.from(entry, "latin1")])));
    const txtRecord = Buffer.from(DnsCodec.encodeRecord(TxtRecord(instance, [], undefined, 120, true)));
    txtRecord.writeUInt16BE(txt.length, txtRecord.length - 2);
    const reply = DnsCodec.encode({
        messageType: DnsMessageType.Response,
        answers: [PtrRecord(service, instance)],
        additionalRecords: [
            Uint8Array.from(Buffer.concat([txtRecord, txt])),
            SrvRecord(instance, { priority: 0, weight: 0, port: 49154, target: host }, undefined, 120, true),
            ARecord(host, address, 120, true),
        ],
    });
    const socket = dgram.createSocket({ type: "udp4", reuseAddr: true });
    socket.on("message", packet => {
        const message = DnsCodec.decode(packet);
        if (message && DnsMessageType.isQuery(message.messageType) && message.queries.some(q => q.name === service)) {
            socket.send(reply, 5353, "224.0.0.251");
        }
    });
    socket.bind(5353, "224.0.0.251", () => {
        socket.setMulticastInterface(address);
        socket.addMembership("224.0.0.251", address);
    });
}

function rest(address) {
    const answers = {
        "/node": { NetworkName: "Virtual", ExtPanId: hex(EXT_PAN_ID), Rloc16: 0xc00 },
        "/diagnostics": [
            { ExtAddress: hex(BORDER_ROUTER), Rloc16: 0xc00 },
            { ExtAddress: hex(LEADER), Rloc16: 0x400 },
        ],
    };
    const server = http.createServer((request, response) => {
        const answer = answers[request.url];
        response.writeHead(answer ? 200 : 404, { "content-type": "application/json" });
        response.end(JSON.stringify(answer ?? {}));
    });
    return new Promise(resolve => server.listen(0, address, () => resolve(server.address().port)));
}

async function main() {
    const interfaceName = process.argv[2];
    const { address } = os.networkInterfaces()[interfaceName].find(a => a.family === "IPv4");
    const port = await rest(address);
    announce(address);
    const codes = [
        await wifi(1),
        await thread(2, {
            extAddress: LEADER, rloc16: 0x400, routingRole: 6,
            neighbors: [[ROUTER, 0x800, 3, -40], [BORDER_ROUTER, 0xc00, 2, -70]],
        }),
        await thread(3, { extAddress: ROUTER, rloc16: 0x800, routingRole: 5, neighbors: [[LEADER, 0x400, 3, -45]] }),
    ];
    console.log(`ready ${port} ${codes.join(" ")}`);
}

main().catch(e => {
    console.error(e);
    process.exit(1);
});
