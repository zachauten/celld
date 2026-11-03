let totalPackets = 0;
let lastMessage = null;

export default {
  // connect() is invoked per peer flow arriving at the bound triggers.udp listener.
  // socket.readable provides incoming datagrams as Uint8Array chunks from the peer.
  // socket.writable routes outgoing datagrams directly back to the originating peer.
  async connect(socket, env, ctx) {
    const info = await socket.opened;
    const reader = socket.readable.getReader();
    const writer = socket.writable.getWriter();

    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;

        totalPackets++;
        const text = new TextDecoder().decode(value);
        lastMessage = { text, peer: info.remoteAddress, at: new Date().toISOString() };

        // Echo the datagram back to the peer with a prefix
        const reply = new TextEncoder().encode(`echo: ${text}`);
        await writer.write(reply);
      }
    } finally {
      await socket.close();
    }
  },

  async fetch(request, env) {
    return Response.json({
      service: "udp-inbound-echo",
      totalPackets,
      lastMessage,
    });
  },
};
