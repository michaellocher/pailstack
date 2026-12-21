/** Just enough XML reading for S3 responses (ListObjectsV2, errors). */

const ENTITIES: Record<string, string> = { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'" };

export const unescapeXml = (s: string): string =>
  s.replaceAll(/&(#x[0-9a-f]+|#\d+|[a-z]+);/gi, (match, e: string) =>
    e.startsWith('#x') || e.startsWith('#X')
      ? String.fromCodePoint(Number.parseInt(e.slice(2), 16))
      : e.startsWith('#')
        ? String.fromCodePoint(Number.parseInt(e.slice(1), 10))
        : (ENTITIES[e] ?? match),
  );

const patterns = new Map<string, RegExp>();
/** One global RegExp per element name: `text` resets lastIndex before exec, and matchAll works on a clone. */
const pattern = (name: string): RegExp => {
  let re = patterns.get(name);
  if (!re) {
    re = new RegExp(`<${RegExp.escape(name)}>([\\s\\S]*?)</${RegExp.escape(name)}>`, 'g');
    patterns.set(name, re);
  }
  return re;
};

/** Copy of `s` that does not pin its parent: a V8 substring is a slice, so one cached key would keep the whole LIST response alive. */
const detach = (s: string): string => (s.length < 13 ? s : `x${s}`.slice(1));

/** Text of the first `<name>` element, entity-decoded, independent of `xml`'s memory. */
export const text = (xml: string, name: string): string | undefined => {
  const re = pattern(name);
  re.lastIndex = 0;
  const m = re.exec(xml);
  return m ? detach(unescapeXml(m[1]!)) : undefined;
};

/** Raw inner XML of every `<name>` element. */
export const elements = (xml: string, name: string): string[] =>
  xml
    .matchAll(pattern(name))
    .map((m) => m[1]!)
    .toArray();

export const escapeXml = (s: string): string => s.replaceAll(/[&<>"']/g, (c) => `&${Object.entries(ENTITIES).find(([, v]) => v === c)![0]};`);
