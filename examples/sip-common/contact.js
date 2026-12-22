/**
 * Our `Contact` for the peer that sent `request`: where it sends its next
 * requests in the call. A peer on TCP or TLS has to be told so, because it would
 * use UDP otherwise.
 */
export function contactFor(request, user, host = request.peer.localAddress) {
  return contact(user, host, request.peer.transport);
}

export function contact(user, host, transport = "udp") {
  const suffix = transport === "udp" ? "" : `;transport=${transport}`;
  return `<sip:${user}@${host}${suffix}>`;
}
