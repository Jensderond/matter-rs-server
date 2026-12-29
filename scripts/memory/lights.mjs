// Virtual on/off lights, each a Matter node of its own: node lights.mjs <count>
// Prints one pairing code a line, then "ready".
import { ServerNode } from "@matter/main";
import { OnOffLightDevice } from "@matter/main/devices/on-off-light";

const codes = [];
for (let i = 0; i < Number(process.argv[2]); i++) {
    const node = await ServerNode.create({
        id: `light-${i}`,
        network: { port: 5700 + i },
        commissioning: { passcode: 20202021 + i, discriminator: 100 + i },
        productDescription: { name: `Light ${i}`, deviceType: OnOffLightDevice.deviceType },
        basicInformation: { vendorId: 0xfff1, productId: 0x8000, uniqueId: `light-${i}` },
    });
    await node.add(OnOffLightDevice, { id: "light" });
    await node.start();
    codes.push(node.state.commissioning.pairingCodes.qrPairingCode);
}
for (const code of codes) console.log(`code ${code}`);
console.log("ready");
