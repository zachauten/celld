import dgram from "node:dgram";
import { connectHandler } from "cloudflare:node";

const messages = [];

// Create a Node.js dgram UDP socket
const server = dgram.createSocket("udp4");

server.on("message", (msg, rinfo) => {
  const text = msg.toString();
  messages.push({
    text,
    sender: `${rinfo.address}:${rinfo.port}`,
    family: rinfo.family,
    size: rinfo.size,
    receivedAt: new Date().toISOString(),
  });
  if (messages.length > 50) messages.shift();

  // Send a response datagram back to sender
  const reply = Buffer.from(`ack: ${text}`);
  server.send(reply, rinfo.port, rinfo.address, (err) => {
    if (err) console.error("Failed to send reply:", err);
  });
});

server.on("listening", () => {
  const address = server.address();
  console.log(`dgram server listening on ${address.address}:${address.port}`);
});

// Bind to the port declared in triggers.udp (9001)
server.bind(9001, "127.0.0.1");

export default {
  // connectHandler bridges inbound UDP connect() flows into the bound dgram.Socket
  connect: connectHandler,

  async fetch(request, env) {
    return Response.json({
      service: "node:dgram-listener",
      address: server.address(),
      recentMessages: messages,
    });
  },
};
