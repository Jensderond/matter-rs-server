// Lets a matter.js device run on a kernel without IPv6 (some containers and cloud
// sandboxes), where it stops at `bind EAFNOSUPPORT :::5353`. For tests only:
//
//   NODE_OPTIONS="--require $PWD/scripts/matterjs-without-ipv6.cjs" npx -y -p @matter/examples matter-device
//
// Every IPv6 socket is replaced with an IPv4 one. For the Matter port that is all
// it takes, as matter.js serves IPv4 on that socket too. For mDNS it has an IPv4
// socket already, so the IPv6 one becomes a dummy on a port of its own. Newer
// versions have a second one for the Matter port as well, and say so by asking for a
// socket that is IPv6 only. Does nothing where IPv6 exists.
const dgram = require("node:dgram");
const os = require("node:os");

const MDNS_PORT = 5353;
const hasIpv6 = Object.values(os.networkInterfaces()).flat().some(a => a.family === "IPv6");
if (!hasIpv6) {
    const createSocket = dgram.createSocket;
    dgram.createSocket = function (options, ...rest) {
        const type = typeof options === "string" ? options : options.type;
        if (type !== "udp6") return createSocket.call(this, options, ...rest);

        const base = typeof options === "string" ? {} : options;
        const socket = createSocket.call(this, { ...base, type: "udp4", ipv6Only: undefined }, ...rest);
        const bind = socket.bind;
        socket.addMembership = socket.dropMembership = socket.setMulticastInterface = () => {};
        const callback = args => args.find(a => typeof a === "function");
        let dummy = false;
        socket.bind = (...args) => {
            const wanted = typeof args[0] === "object" ? args[0].port : args[0];
            dummy = wanted === MDNS_PORT || base.ipv6Only === true;
            // The IPv4 socket is opened on the port of this one.
            if (dummy && wanted) socket.address = () => ({ address: "::", family: "IPv6", port: wanted });
            return bind.call(socket, dummy ? 0 : wanted, "0.0.0.0", callback(args));
        };
        const send = socket.send;
        socket.send = (...args) => (dummy ? callback(args)?.(null, 0) : send.apply(socket, args));
        return socket;
    };
}
