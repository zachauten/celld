// One alarm per Durable Object: deadlines is { name: epochMs }.

/** The time to set the alarm for, or null if nothing is pending. */
export const nextDue = (d) => Object.values(d).length ? Math.min(...Object.values(d)) : null;

/** The names of the deadlines that are due at `now`. */
export const dueNames = (d, now) => Object.keys(d).filter((k) => d[k] <= now);

/** `d` with exactly the deadlines in `names`, where a missing one is due at `now`. */
export const reconcile = (d, names, now) =>
  Object.fromEntries(names.map((name) => [name, d[name] ?? now]));

/**
 * The result of `promise`, or a "TimeoutError" after `ms`. send() cannot be
 * cancelled: the race stays subscribed, so its later result is dropped and a
 * later rejection is not unhandled.
 */
export async function within(promise, ms) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new DOMException("timed out", "TimeoutError")), ms);
  });
  try {
    return await Promise.race([promise, timeout]);
  } finally {
    clearTimeout(timer);
  }
}
