// One alarm per Durable Object: deadlines is { name: epochMs }.

/** The time to set the alarm for, or null if nothing is pending. */
export const nextDue = (d) => Object.values(d).length ? Math.min(...Object.values(d)) : null;

/** The names of the deadlines that are due at `now`. */
export const dueNames = (d, now) => Object.keys(d).filter((k) => d[k] <= now);
