// A virtual battery device (ICD) on matter.js, to test Check-Ins with. The examples of
// matter.js have none. crates/server/tests/e2e_icd.rs uses it.
//
//   npx -y -p @matter/main@0.18.2 node scripts/matterjs-icd-device.cjs [sit|lit|dynamic] [idle seconds]
//
// "sit" only sends Check-Ins, "lit" turns LIT as soon as a controller registers with it,
// and "dynamic" is LIT from the start. The storage is MATTER_STORAGE_PATH, and the port
// MATTER_PORT.
//
// It does not sleep by itself, but is told to with a line on stdin:
//
//   idle    sleep: from here on it hears nothing that is sent to its Matter port
//   active  wake up, and send a Check-In if there is no subscription
//   reboot  drop every subscription and session, as after a change of the batteries
//   toggle  switch the light, which is reported to a subscriber
//   state   print the operating mode and the number of registrations
const dgram = require("node:dgram");
const path = require("node:path");
const readline = require("node:readline");

// npx only puts the commands of a package on the PATH. The package itself is next to them.
module.paths.push(...process.env.PATH.split(path.delimiter).filter(p => p.endsWith(".bin")).map(p => path.dirname(p)));

const MATTER_PORT = Number(process.env.MATTER_PORT ?? 5540);
let asleep = false;

// matter.js has no radio to turn off, so a sleeping device would still answer.
const createSocket = dgram.createSocket;
dgram.createSocket = function (...args) {
    const socket = createSocket.apply(this, args);
    const emit = socket.emit;
    let port;
    socket.on("listening", () => (port = socket.address().port));
    socket.emit = function (event, ...rest) {
        if (event === "message" && asleep && port === MATTER_PORT) return true;
        return emit.call(this, event, ...rest);
    };
    return socket;
};

const { ServerNode } = require("@matter/main");
const { IcdManagementServer } = require("@matter/main/behaviors/icd-management");
const { OnOffLightDevice } = require("@matter/main/devices/on-off-light");
const { IcdManagement } = require("@matter/main/clusters/icd-management");
const { SessionManager } = require("@matter/main/protocol");

async function main() {
    const kind = process.argv[2] ?? "lit";
    const lit = kind !== "sit";
    const idleModeDuration = Number(process.argv[3] ?? 30);

    const features = [IcdManagement.Feature.CheckInProtocolSupport];
    if (lit) features.push(IcdManagement.Feature.LongIdleTimeSupport, IcdManagement.Feature.UserActiveModeTrigger);
    if (kind === "dynamic") features.push(IcdManagement.Feature.DynamicSitLitSupport);
    class Icd extends IcdManagementServer.with(...features) {
        // Later, as the end of the call that this is part of counts as activity and wakes it.
        enterIdleMode() {
            const { modeState } = this.internal;
            setTimeout(() => modeState.enterIdle(), 10);
        }
    }

    const icdManagement = {
        idleModeDuration,
        activeModeDuration: 1000,
        activeModeThreshold: 5000,
        maximumCheckInBackoff: idleModeDuration,
    };
    if (lit) {
        icdManagement.operatingMode = IcdManagement.OperatingMode.Sit;
        icdManagement.userActiveModeTriggerHint = { powerCycle: true };
    }

    const node = await ServerNode.create(ServerNode.RootEndpoint.with(Icd), {
        id: "icd",
        network: { port: MATTER_PORT },
        icdManagement,
    });
    const light = await node.add(OnOffLightDevice, { id: "light" });
    await node.start();
    if (kind === "dynamic") await node.act(agent => agent.get(Icd).setOperatingMode(IcdManagement.OperatingMode.Lit));
    console.log(`pairing code ${node.state.commissioning.pairingCodes.qrPairingCode}`);

    const commands = {
        idle: async () => {
            await node.act(agent => agent.get(Icd).enterIdleMode());
            await new Promise(resolve => setTimeout(resolve, 50));
            asleep = true;
        },
        active: async () => {
            asleep = false;
            await node.act(agent => agent.get(Icd).triggerUserActiveMode());
        },
        reboot: async () => {
            for (const session of [...node.env.get(SessionManager).sessions]) await session.initiateForceClose({ cause: new Error("reboot") });
        },
        toggle: () => light.act(agent => agent.onOff.toggle()),
        state: () => {
            const { operatingMode, registeredClients } = node.state.icdManagement;
            console.log(`mode ${operatingMode === 1 ? "LIT" : "SIT"}, registered ${registeredClients.length}`);
        },
    };
    for await (const line of readline.createInterface({ input: process.stdin })) {
        const command = commands[line.trim()];
        if (command === undefined) {
            console.log(`unknown command ${line}`);
            continue;
        }
        await command();
        console.log(`done ${line.trim()}`);
    }
    await node.close();
    process.exit(0);
}

main().catch(e => {
    console.error(e);
    process.exit(1);
});
