// A virtual plug with vendor clusters, to test those without the hardware:
//
//   MATTER_STORAGE_PATH=/tmp/mrs-vendor npx -y -p @matter/examples node scripts/matterjs-vendor-device.cjs
//
// Endpoint 1 is a plug with, besides OnOff:
// - Eve's cluster, like the first Eve Energy: the power goes up by 1 W every 5 s, and
//   no subscription ever reports it. Only a server that polls sees it change.
// - Heiman's cluster: `sirenActivate` puts its `sirenType` in `sirenActive`, and
//   prints all it received.
// - Aqara's presence cluster: `sirenActivate` also sends its `visitCountDelta` event,
//   with `duration` as `countDelta`.
//
// The ids and types are those of matterjs-server's `packages/custom-clusters`. Says
// it is from Eve (vendor 4874), because only Eve's plugs are polled.
const { createRequire } = require("node:module");
const path = require("node:path");

// npx puts the packages in a directory of its own, which it only adds to PATH.
const bin = process.env.PATH.split(path.delimiter).find(dir => dir.includes("_npx"));
const load = bin ? createRequire(path.join(bin, "..", "index.js")) : require;
const { ClusterBehavior, Endpoint, ServerNode, VendorId } = load("@matter/main");
const { OnOffPlugInUnitDevice } = load("@matter/main/devices");
const { ClusterModel } = load("@matter/main/model");
const {
    Attribute, Command, Event, EventPriority, MutableCluster, TlvField, TlvFloat, TlvNoResponse, TlvObject,
    TlvUInt16, TlvUInt32, TlvUInt8, WritableAttribute,
} = load("@matter/main/types");

const EVE = 4874;
const TLV = { single: TlvFloat, uint8: TlvUInt8, uint16: TlvUInt16, uint32: TlvUInt32 };

/** matter.js wants every cluster twice, as TLV types and as a model. This makes both. */
function vendorCluster(name, id, { attributes = {}, commands = {}, events = {} }) {
    const map = (of, make) => Object.fromEntries(Object.entries(of).map(([name, def]) => [name, make(def)]));
    const fields = def => TlvObject(map(def, ([id, type]) => TlvField(id, TLV[type])));
    const model = (tag, of, make) =>
        Object.entries(of).map(([name, [id, ...def]]) => ({ tag, name, id, conformance: "M", ...make(...def) }));
    const fieldModels = def => model("field", def, type => ({ type }));

    const cluster = MutableCluster({
        id,
        name,
        revision: 1,
        attributes: map(attributes, ([id, type, { writable, unreported } = {}]) =>
            (writable ? WritableAttribute : Attribute)(id, TLV[type], { omitChanges: unreported })),
        commands: map(commands, ([id, args]) => Command(id, fields(args), id, TlvNoResponse)),
        events: map(events, ([id, data]) => Event(id, EventPriority.Info, fields(data))),
    });
    const schema = new ClusterModel({
        name,
        id,
        classification: "application",
        children: [
            { tag: "attribute", name: "ClusterRevision", id: 0xfffd, type: "ClusterRevision", default: 1 },
            ...model("attribute", attributes, (type, { writable, unreported } = {}) =>
                ({ type, access: writable ? "RW VO" : "R V", quality: unreported ? "C" : undefined })),
            ...model("command", commands, args =>
                ({ access: "O", direction: "request", response: "status", children: fieldModels(args) })),
            ...model("event", events, data => ({ access: "V", priority: "info", children: fieldModels(data) })),
        ],
    });
    return ClusterBehavior.for(cluster, schema);
}

const EveServer = vendorCluster("EveCluster", 0x130afc01, {
    attributes: {
        voltage: [0x130a0008, "single", { unreported: true }],
        current: [0x130a0009, "single", { unreported: true }],
        watt: [0x130a000a, "single", { unreported: true }],
        wattAccumulated: [0x130a000b, "single", { unreported: true }],
    },
});

const AqaraServer = vendorCluster("AqaraAmbientSensingUnionCluster", 0x115ffc0b, {
    events: { visitCountDelta: [1, { countDelta: [0, "uint16"], observationDuration: [1, "uint32"] }] },
});

const Heiman = vendorCluster("HeimanCluster", 0x120bfc01, {
    attributes: { sirenActive: [0x14, "uint8", { writable: true }] },
    commands: { sirenActivate: [1, { sirenType: [0, "uint8"], volume: [1, "uint8"], duration: [2, "uint16"] }] },
});

class HeimanServer extends Heiman {
    sirenActivate(request) {
        console.log("sirenActivate", JSON.stringify(request));
        this.state.sirenActive = request.sirenType;
        this.endpoint.eventsOf(AqaraServer).visitCountDelta.emit(
            { countDelta: request.duration, observationDuration: 60 },
            this.context,
        );
    }
}

async function main() {
    const server = await ServerNode.create({
        id: "vendor-device",
        network: { port: Number(process.env.MATTER_DEVICE_PORT ?? 5540) },
        commissioning: { passcode: 20202021, discriminator: 3841 },
        basicInformation: {
            vendorId: VendorId(EVE),
            vendorName: "matter-node.js",
            productName: "Plug with vendor clusters",
        },
    });
    const plug = new Endpoint(OnOffPlugInUnitDevice.with(EveServer, HeimanServer, AqaraServer), {
        id: "plug",
        eveCluster: { voltage: 230.5, current: 0, watt: 10, wattAccumulated: 1.25 },
        heimanCluster: { sirenActive: 0 },
    });
    await server.add(plug);

    setInterval(async () => {
        const { watt } = plug.state.eveCluster;
        await plug.set({ eveCluster: { watt: watt + 1 } });
    }, 5_000);
    await server.run();
}

main().catch(error => {
    console.error(error);
    process.exit(1);
});
