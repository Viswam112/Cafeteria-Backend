/**
 * MQTT topic / topic-filter helpers (MQTT 3.1.1 & 5 rules).
 */

export const MAX_TOPIC_BYTES = 65_535;

/** Returns an error message if the topic filter is invalid, otherwise null. */
export function validateTopicFilter(filter: string): string | null {
  if (typeof filter !== 'string' || filter.length === 0) return 'topic filter must not be empty';
  if (Buffer.byteLength(filter, 'utf8') > MAX_TOPIC_BYTES) return 'topic filter is too long';
  if (filter.includes('\u0000')) return 'topic filter must not contain NUL characters';
  const levels = filter.split('/');
  for (let i = 0; i < levels.length; i++) {
    const level = levels[i]!;
    if (level.includes('#') && (level !== '#' || i !== levels.length - 1)) {
      return "'#' must occupy an entire level and be the last level";
    }
    if (level.includes('+') && level !== '+') return "'+' must occupy an entire level";
  }
  return null;
}

/** Validates a concrete topic name (as published). */
export function validateTopicName(topic: string): string | null {
  if (typeof topic !== 'string' || topic.length === 0) return 'topic must not be empty';
  if (Buffer.byteLength(topic, 'utf8') > MAX_TOPIC_BYTES) return 'topic is too long';
  if (topic.includes('\u0000')) return 'topic must not contain NUL characters';
  if (topic.includes('+') || topic.includes('#')) return 'topic must not contain wildcards';
  return null;
}

/** MQTT filter matching, including the rule that wildcards at the first level do not match $-topics. */
export function topicMatches(filter: string, topic: string): boolean {
  if (filter === topic) return true;
  const f = filter.split('/');
  const t = topic.split('/');
  if (topic.startsWith('$') && (f[0] === '+' || f[0] === '#')) return false;
  for (let i = 0; i < f.length; i++) {
    const fl = f[i]!;
    if (fl === '#') return true;
    if (i >= t.length) return false;
    if (fl !== '+' && fl !== t[i]) return false;
  }
  return f.length === t.length;
}

/** Compiled device-id pattern such as "schoolkit/transport/{deviceId}/location". */
export interface DeviceIdPattern {
  source: string;
  filter: string;
  index: number;
}

export function compileDeviceIdPattern(pattern: string): DeviceIdPattern {
  const levels = pattern.split('/');
  const index = levels.indexOf('{deviceId}');
  if (index === -1) throw new Error(`Device id pattern "${pattern}" must contain a {deviceId} level`);
  const filter = levels.map((l) => (l === '{deviceId}' ? '+' : l)).join('/');
  const err = validateTopicFilter(filter);
  if (err) throw new Error(`Device id pattern "${pattern}" is invalid: ${err}`);
  return { source: pattern, filter, index };
}

/**
 * Extracts the value at the first single-level wildcard of a matching filter
 * (devices/+/telemetry + devices/BUS001/telemetry => BUS001).
 */
export function extractWildcardLevel(filter: string, topic: string): string | null {
  if (!topicMatches(filter, topic)) return null;
  const index = filter.split('/').indexOf('+');
  if (index === -1) return null;
  return topic.split('/')[index] ?? null;
}

export function lastTopicLevel(topic: string): string {
  const parts = topic.split('/');
  return parts[parts.length - 1] ?? topic;
}
