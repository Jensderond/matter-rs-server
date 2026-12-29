// Pairs a server with the devices whose codes are given, waits until all of them
// are available, and prints the memory of its process. Linux only.
//
//   node measure.mjs <ws port> <pid of the server> [seconds to settle] [codes...]
import { readFileSync } from "node:fs";

const [port, pid, settle = "30", ...codes] = process.argv.slice(2);
const memory = label => {
    const status = readFileSync(`/proc/${pid}/status`, "utf8");
    const mib = key => (Number(status.match(new RegExp(`${key}:\\s+(\\d+)`))[1]) / 1024).toFixed(1);
    console.log(`${label}: ${mib("VmRSS")} MiB resident, ${mib("RssAnon")} MiB of it private`);
};

const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
const replies = new Map();
const available = new Set();
const seen = node => node.available && available.add(node.node_id);
ws.onmessage = ({ data }) => {
    const message = JSON.parse(data);
    if (message.event === "node_updated" || message.event === "node_added") seen(message.data);
    replies.get(message.message_id)?.(message);
};
const send = (command, args = {}) =>
    new Promise((resolve, reject) => {
        const message_id = String(replies.size + 1);
        replies.set(message_id, m => ("error_code" in m ? reject(new Error(`${command}: ${m.details}`)) : resolve(m.result)));
        ws.send(JSON.stringify({ message_id, command, args }));
    });
const sleep = seconds => new Promise(resolve => setTimeout(resolve, seconds * 1000));

await new Promise(resolve => (ws.onopen = resolve));
await send("start_listening");
for (const code of codes) await send("commission_with_code", { code, network_only: true });
for (let i = 0; available.size < codes.length; i++) {
    if (i === 60) throw new Error(`only ${available.size} of ${codes.length} devices became available`);
    await sleep(1);
}
await sleep(Number(settle));
memory(`${codes.length} devices`);
process.exit(0);
