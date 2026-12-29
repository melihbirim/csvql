// The sample dataset: generated on the device, so there is nothing to
// download. The same seed gives the same file every time.

const COUNTRIES = ["US", "DE", "TR", "GB", "FR", "JP", "BR", "IN", "CA", "AU", "NL", "ES"];
const CATEGORIES = ["books", "games", "tools", "toys", "grocery", "music", "garden", "sports"];
const HEADER = "order_id,customer_id,country,category,amount,quantity,order_date\n";

export const SAMPLE_NAME = "orders.csv";
export const SAMPLE_ROWS = 1_000_000;

/** `rows` orders as CSV bytes. */
export function generateSample(rows = SAMPLE_ROWS) {
  const enc = new TextEncoder();
  const countries = COUNTRIES.map((s) => enc.encode(s));
  const categories = CATEGORIES.map((s) => enc.encode(s));
  let buf = new Uint8Array(HEADER.length + rows * 56), at = 0;

  let seed = 0x9e3779b9; // mulberry32
  const rand = () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  const digits = new Uint8Array(12);
  const int = (n) => {
    let i = 12;
    do { digits[--i] = 48 + (n % 10); n = (n / 10) | 0; } while (n > 0);
    while (i < 12) buf[at++] = digits[i++];
  };
  const two = (n) => { buf[at++] = 48 + ((n / 10) | 0); buf[at++] = 48 + (n % 10); };
  const bytes = (b) => { buf.set(b, at); at += b.length; };

  bytes(enc.encode(HEADER));
  for (let id = 1; id <= rows; id++) {
    if (buf.length - at < 80) { const next = new Uint8Array(buf.length * 2); next.set(buf.subarray(0, at)); buf = next; }
    int(id); buf[at++] = 44;
    int(1 + ((rand() * rand() * 60000) | 0)); buf[at++] = 44; // a few customers order a lot
    bytes(countries[(rand() * rand() * countries.length) | 0]); buf[at++] = 44;
    bytes(categories[(rand() * categories.length) | 0]); buf[at++] = 44;
    const cents = 100 + ((rand() * rand() * 99900) | 0);
    int((cents / 100) | 0); buf[at++] = 46; two(cents % 100); buf[at++] = 44;
    int(1 + ((rand() * 12) | 0)); buf[at++] = 44;
    int(2023 + ((rand() * 3) | 0)); buf[at++] = 45; two(1 + ((rand() * 12) | 0)); buf[at++] = 45; two(1 + ((rand() * 28) | 0));
    buf[at++] = 10;
  }
  return buf.subarray(0, at);
}
