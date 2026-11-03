import { connect } from "cloudflare:sockets";

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const target = url.searchParams.get("target") || "127.0.0.1:9000";
    const message = url.searchParams.get("msg") || "Hello from UDP client!";

    // Connect to target via outbound UDP
    const socket = connect(target, { protocol: "udp" });
    const info = await socket.opened;

    const writer = socket.writable.getWriter();
    const reader = socket.readable.getReader();

    // Send a datagram as a raw Uint8Array chunk
    const payload = new TextEncoder().encode(message);
    await writer.write(payload);

    // Read the reply datagram (or race with timeout)
    let reply = null;
    const timeout = new Promise((resolve) => setTimeout(() => resolve(null), 1000));
    const result = await Promise.race([reader.read(), timeout]);

    if (result && !result.done) {
      reply = new TextDecoder().decode(result.value);
    }

    // Gracefully close the socket and wait for drain
    await socket.close();
    await socket.closed;

    return Response.json({
      status: "ok",
      sent: message,
      reply,
      remoteAddress: info.remoteAddress,
      localAddress: info.localAddress,
      protocol: socket.protocol,
    });
  },
};
