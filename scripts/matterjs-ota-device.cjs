// A virtual on/off light that updates its firmware over Matter, for tests.
// Run it from a directory where `npm install @matter/main@0.18.2` was done:
//
//   MATTER_STORAGE_PATH=/tmp/lamp node /path/to/scripts/matterjs-ota-device.cjs
//
// It is vendor 0xFFF1, product 0x8000 and starts at software version 1. Installing
// an image does nothing but take over the image's version and restart, which is all
// a controller can see of an update.
const { fork } = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");

const storage = process.env.MATTER_STORAGE_PATH;
if (!storage) throw new Error("set MATTER_STORAGE_PATH");
const versionFile = path.join(storage, "software-version");
const RESTART = 42;

// matter.js does not restart a process for us, so the device is a child of this one.
if (!process.send) {
    const boot = () => fork(__filename).on("exit", code => (code === RESTART ? boot() : process.exit(code ?? 1)));
    boot();
} else {
    process.on("disconnect", () => process.exit(0));
    run().catch(error => {
        console.error(error);
        process.exit(1);
    });
}

async function run() {
    const load = require("node:module").createRequire(path.join(process.cwd(), "index.js"));
    const { ServerNode, Endpoint, Seconds, VendorId } = load("@matter/main");
    const { OnOffLightDevice } = load("@matter/main/devices/on-off-light");
    const { OtaRequestorEndpoint } = load("@matter/main/endpoints/ota-requestor");
    const { OtaSoftwareUpdateRequestorServer } = load("@matter/main/behaviors/ota-software-update-requestor");

    const version = fs.existsSync(versionFile) ? Number(fs.readFileSync(versionFile, "utf8")) : 1;
    console.log(`software version ${version}`);

    class Requestor extends OtaSoftwareUpdateRequestorServer {
        applyUpdate(newVersion) {
            fs.writeFileSync(versionFile, String(newVersion));
            console.log(`installed version ${newVersion}, restarting`);
            setTimeout(() => process.exit(RESTART), 500);
            return new Promise(() => {});
        }
    }

    const node = await ServerNode.create({
        id: "ota-device",
        commissioning: { passcode: 20202021, discriminator: 3841 },
        basicInformation: {
            vendorName: "matter-node.js",
            vendorId: VendorId(0xfff1),
            productName: "OTA test light",
            productId: 0x8000,
            softwareVersion: version,
            softwareVersionString: `${version}.0`,
        },
    });
    await node.add(new Endpoint(OnOffLightDevice, { id: "light" }));
    await node.add(
        new Endpoint(OtaRequestorEndpoint.with(Requestor), {
            id: "ota",
            otaSoftwareUpdateRequestor: {
                updatePossible: true,
                canConsent: false,
                // A real device waits up to ten minutes after an announcement.
                announcedUpdateQueryDelay: Seconds(1),
            },
        }),
    );
    await node.start();
    if (!node.lifecycle.isCommissioned) {
        console.log(`pairing code: ${node.state.commissioning.pairingCodes.qrPairingCode}`);
    }
}
