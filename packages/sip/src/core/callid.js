// The Call Durable Object key, and the limit on keys that the caller chooses.

// `ctx.id.name` is undefined past 1024 UTF-8 bytes, so keys stay well short.
export const MAX_KEY_BYTES = 255;

const encoder = new TextEncoder();

/** The length of `text` in UTF-8 bytes. */
export const utf8Length = (text) => encoder.encode(text).length;

// B-leg Call-IDs are `b2b-<attempt>-<aCallId>`. Strip only when the To tag shows the
// request belongs to our B leg, so a call that loops back into celld stays separate.
/** The key of the Call object for a request with this Call-ID and To tag. */
export function callKey(callId, toTag) {
  const m = toTag?.startsWith("bleg-") && /^b2b-\d+-(.+)$/.exec(callId);
  return m ? m[1] : callId;
}
