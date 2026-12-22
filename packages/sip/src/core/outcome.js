// What to do after one attempt to reach a target.

// The message that celld's send() rejects with when no final response arrives.
const TRANSACTION_TIMEOUT = /SIP client transaction \d+ timed out/;

/**
 * Sort a final status, or the error that send() threw, into "answered",
 * "failover" (try the next gateway), "next-target", "timeout" (do not dial
 * again) or "rejected". A "TimeoutError" is also a "timeout".
 */
export function classify(result) {
  if (typeof result !== "number") {
    const timedOut = result?.name === "TimeoutError" ||
      TRANSACTION_TIMEOUT.test(result?.message);
    return timedOut ? "timeout" : "failover";
  }
  if (result >= 200 && result < 300) return "answered";
  if (result === 503) return "failover";
  if (result === 404 || result === 480 || result === 486) return "next-target";
  return "rejected";
}
