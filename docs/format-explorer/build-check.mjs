#!/usr/bin/env node
// Checks the explorer's build mode headless, with the page's own code: that
// its encoder writes what the codecs wrote. Every message in the embedded
// scenarios (and in the catalog files given) is read into the form's model,
// encoded by the form, and compared byte for byte with the codec's bytes.
// A difference is listed by message and field: field order (the form writes
// declaration order), packing, a field the form left out, or a value's bytes.
// A difference inside a nested message is listed at that message, not again
// at its parents.
//
// It also checks that every message's default form encodes, reads back to the
// same bytes and decodes without drift; that random examples of every message
// (RANDOM_SEEDS seeds each) do too, decode in the panes with no quirk, hold
// gzip that unzips to JSON, stamps as many as an encoding keeps and committed
// blocks the page reads, and come again from their seed; that every #build= link in the README
// reads into the form with no note and encodes back to its bytes (and the
// first one as the README says), and the README's ref buckets.
//
// Usage (from fileio-catalog/):
//   node docs/format-explorer/build-check.mjs                 # the embedded scenarios
//   node docs/format-explorer/build-check.mjs <file|dir>...   # catalog files too
//
// Exits 1 if any message differs or any check fails.
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';
import { gunzipSync } from 'node:zlib';

const here = dirname(fileURLToPath(import.meta.url));
const html = readFileSync(join(here, 'index.html'), 'utf8');
const readme = readFileSync(join(here, 'README.md'), 'utf8');
const fixtures = JSON.parse(
  html.match(/<script id="fixtures-data"[^>]*>([\s\S]*?)<\/script>/)[1]);
const code = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((m) => m[1]).join('\n');

const window = {};
vm.runInNewContext(code, {
  window,
  document: { addEventListener() {}, getElementById() { return null; } },
  BigInt, TextDecoder, Uint8Array, Number, String, JSON, Math, Error, Date, Promise,
});
const explorer = window.formatExplorer;
explorer.load(fixtures);
const schema = fixtures.schema;

const hex = (bytes) => Buffer.from(bytes).toString('hex');
const equal = (a, b) => a.length === b.length && a.every((v, i) => v === b[i]);
const failures = [];

// A message's top-level fields: number, wire type, where the field starts,
// where its value (after any length) starts, and where it ends.
function entries(bytes) {
  const out = [];
  let off = 0;
  const varint = () => {
    let v = 0n;
    let shift = 0n;
    for (;;) {
      const b = bytes[off++];
      v |= BigInt(b & 0x7f) << shift;
      if ((b & 0x80) === 0) return v;
      shift += 7n;
    }
  };
  while (off < bytes.length) {
    const start = off;
    const tag = varint();
    const number = Number(tag >> 3n);
    const wire = Number(tag & 7n);
    let payload = off;
    if (wire === 0) varint();
    else if (wire === 1) off += 8;
    else if (wire === 5) off += 4;
    else if (wire === 2) {
      const len = Number(varint());
      payload = off;
      off += len;
    } else throw new Error(`wire type ${wire}`);
    out.push({ number, wire, start, payload, end: off });
  }
  return out;
}

const WIRE = ['varint', 'fixed64', 'length-delimited', '', '', 'fixed32'];
function framing(list) {
  const counts = {};
  for (const e of list) counts[WIRE[e.wire]] = (counts[WIRE[e.wire]] || 0) + 1;
  return Object.entries(counts).map(([w, n]) => `${n} ${w}`).join(' + ');
}

// What differs between the codec's bytes of a message of `type` and the form's.
function compare(type, orig, again) {
  if (equal(orig, again)) return [];
  const def = schema.messages[type];
  const field = (n) => def.fields.find((f) => f.number === n);
  const name = (n) => (field(n) ? field(n).name : `#${n}`);
  const a = entries(orig);
  const b = entries(again);
  const found = [];
  let nestedOnly = false;
  const numbersA = new Set(a.map((e) => e.number));
  const numbersB = new Set(b.map((e) => e.number));
  for (const n of numbersA) {
    if (!numbersB.has(n)) found.push({ field: name(n), kind: 'left out', detail: 'on the wire; the form leaves it out' });
  }
  for (const n of numbersB) {
    if (!numbersA.has(n)) found.push({ field: name(n), kind: 'added', detail: 'the form writes it; not on the wire' });
  }
  // Order: the sequence of fields both write, a repeated field's run as one.
  const runs = (list, other) => list.map((e) => e.number)
    .filter((n, i, s) => other.has(n) && (i === 0 || s[i - 1] !== n));
  const orderA = runs(a, numbersB);
  const orderB = runs(b, numbersA);
  if (orderA.join() !== orderB.join()) {
    found.push({
      field: '(order)', kind: 'order',
      detail: `written ${orderA.map(name).join(', ')}; the form writes ${orderB.map(name).join(', ')}`,
    });
  }
  for (const n of numbersA) {
    if (!numbersB.has(n)) continue;
    const ea = a.filter((e) => e.number === n);
    const eb = b.filter((e) => e.number === n);
    if (ea.length !== eb.length || ea.some((e, i) => e.wire !== eb[i].wire)) {
      found.push({ field: name(n), kind: 'framing', detail: `written as ${framing(ea)}; the form writes ${framing(eb)}` });
      continue;
    }
    const f = field(n);
    for (let i = 0; i < ea.length; i++) {
      const x = orig.subarray(ea[i].start, ea[i].end);
      const y = again.subarray(eb[i].start, eb[i].end);
      if (equal(x, y)) continue;
      if (f && schema.messages[f.type] && ea[i].wire === 2) {
        // A nested message's own differences are listed at it.
        const nested = orig.subarray(ea[i].payload, ea[i].end);
        const encoded = explorer.encodeForm(f.type, explorer.formFromBytes(f.type, nested).model);
        if (equal(encoded, again.subarray(eb[i].payload, eb[i].end))) {
          nestedOnly = true;
          continue;
        }
      }
      found.push({ field: name(n), kind: 'value', detail: `written ${hex(x)}; the form writes ${hex(y)}` });
    }
  }
  if (found.length === 0 && !nestedOnly) {
    found.push({ field: '(bytes)', kind: 'bytes', detail: `written ${hex(orig)}; the form writes ${hex(again)}` });
  }
  return found;
}

const mismatches = new Map();
let messages = 0;
let identical = 0;
let nestedOnly = 0;
const typesSeen = new Set();

function check(where, bytes) {
  let decoded;
  try {
    decoded = explorer.decode(bytes);
  } catch (e) {
    failures.push(`${where}: decode error: ${e.message}`);
    return;
  }
  const nodes = decoded.nodes.filter((n) => n.kind === 'msg' && schema.messages[n.messageType])
    .map((n) => ({ type: n.messageType, start: n.byteStart, end: n.byteEnd }));
  for (const { type, start, end } of nodes) {
    messages++;
    typesSeen.add(type);
    const orig = bytes.subarray(start, end);
    const { model, notes } = explorer.formFromBytes(type, orig);
    let again;
    try {
      again = explorer.encodeForm(type, model);
    } catch (e) {
      failures.push(`${where} @${start}: ${type} read from its bytes does not encode: ${e.message}`);
      continue;
    }
    const found = compare(type, orig, again);
    if (found.length === 0) {
      if (equal(orig, again)) identical++;
      else nestedOnly++;
      continue;
    }
    for (const m of found) {
      const key = `${type}|${m.field}|${m.kind}`;
      if (!mismatches.has(key)) {
        mismatches.set(key, { type, field: m.field, kind: m.kind, count: 0, details: new Map(), notes: new Set() });
      }
      const entry = mismatches.get(key);
      entry.count++;
      if (!entry.details.has(m.detail)) entry.details.set(m.detail, `${where} @${start}`);
      // the form's notes on this message itself, not on the messages in it
      for (const note of notes) {
        if (note.startsWith(`${type}: `)) entry.notes.add(note.slice(type.length + 2));
      }
    }
  }
}

function* files(paths) {
  for (const path of paths) {
    if (statSync(path).isDirectory()) {
      yield* files(readdirSync(path).sort().map((name) => join(path, name)));
    } else {
      yield path;
    }
  }
}

let fileCount = 0;
for (const s of fixtures.scenarios) {
  fileCount++;
  check(`scenario ${s.name}`, Uint8Array.from(Buffer.from(s.hex, 'hex')));
}
for (const path of files(process.argv.slice(2))) {
  fileCount++;
  check(path, new Uint8Array(readFileSync(path)));
}

// Every message's default form: encodes, reads back to the same bytes with no
// note, and decodes in the panes without drift.
for (const type of Object.keys(schema.messages)) {
  const bytes = explorer.encodeForm(type, explorer.defaultForm(type));
  const { model, notes } = explorer.formFromBytes(type, bytes);
  const again = explorer.encodeForm(type, model);
  const drift = explorer.decodeMessage(type, bytes).nodes.filter((n) => n.drift || n.quirkNote?.startsWith('SCHEMA DRIFT'));
  if (!equal(bytes, again) || notes.length || drift.length) {
    failures.push(`${type}: the default form ${hex(bytes)} reads back as ${hex(again)}`
      + `${notes.length ? `; notes: ${notes.join('; ')}` : ''}${drift.length ? '; drift in the panes' : ''}`);
  }
  explorer.formHtml(type, model);
}

// Random examples of every message: each encodes, reads back to the same bytes
// with no note, decodes in the panes with no quirk or drift and nothing
// malformed, holds gzip that unzips to JSON and stamps as many as an
// encoding's layout keeps, renders its form, and is drawn again from its seed.
const RANDOM_SEEDS = 40;
const STAMP_COUNTS = new Set(['lamport-minus-properties', 'concern-vector', 'blind-append',
  'partition-vector'].map((e) => explorer.stamps(new Uint8Array(), e).count));
let randomCount = 0;
let randomBytes = 0;
let randomMax = 0;
for (const type of Object.keys(schema.messages)) {
  for (let seed = 1; seed <= RANDOM_SEEDS; seed++) {
    const where = `${type} random seed ${seed}`;
    let bytes;
    try {
      bytes = explorer.encodeForm(type, explorer.randomForm(type, seed));
    } catch (e) {
      failures.push(`${where}: does not encode: ${e.message}`);
      continue;
    }
    randomCount++;
    randomBytes += bytes.length;
    randomMax = Math.max(randomMax, bytes.length);
    if (!equal(bytes, explorer.encodeForm(type, explorer.randomForm(type, seed)))) {
      failures.push(`${where}: another draw from the seed encodes otherwise`);
    }
    const { model, notes } = explorer.formFromBytes(type, bytes);
    const again = explorer.encodeForm(type, model);
    if (!equal(bytes, again) || notes.length) {
      failures.push(`${where}: ${hex(bytes)} reads back as ${hex(again)}`
        + `${notes.length ? `; notes: ${notes.join('; ')}` : ''}`);
    }
    explorer.formHtml(type, model);
    for (const n of explorer.decodeMessage(type, bytes).nodes) {
      const at = `${where}: ${n.schemaPath || n.label}`;
      if (n.quirk || n.drift) failures.push(`${at}: ${n.quirkNote || 'drift'} (${hex(bytes)})`);
      if (typeof n.decodedValue === 'string' && n.decodedValue.includes('<malformed')) {
        failures.push(`${at}: ${n.decodedValue}`);
      }
      if (n.kind !== 'bytes' || n.byteEnd <= n.byteStart) continue;
      const value = bytes.slice(n.byteStart, n.byteEnd);
      if (value.length > 1 && value[0] === 0x1f && value[1] === 0x8b) {
        try {
          JSON.parse(gunzipSync(value).toString('utf8'));
        } catch (e) {
          failures.push(`${at}: gzip that is not gzipped JSON: ${e.message}`);
        }
      }
      if (/\.conflict_state$/.test(n.schemaPath || '')) {
        const s = explorer.stamps(value, null);
        if (s.error || s.other.length || !STAMP_COUNTS.has(s.stamps.length)) {
          failures.push(`${at}: ${s.stamps.length} stamps${s.error ? `, ${s.error}` : ''}`);
        }
      }
    }
  }
}
console.log(`${randomCount} random examples of ${Object.keys(schema.messages).length} message `
  + `types (${RANDOM_SEEDS} seeds each): ${Math.round(randomBytes / Math.max(1, randomCount))} `
  + `bytes on average, ${randomMax} at most`);

// Every link in the README: the form holds its bytes as they are.
for (const [hash] of readme.matchAll(/#build=[A-Za-z]+:[0-9a-f]*/g)) {
  const link = explorer.parseLink(hash);
  const { model, notes } = explorer.formFromBytes(link.type, link.bytes);
  if (link.error || notes.length || hex(explorer.encodeForm(link.type, model)) !== hex(link.bytes)) {
    failures.push(`the README's link ${hash.slice(0, 60)}: ${link.error || notes.join('; ') || 'encodes otherwise'}`);
  }
}

// The README's ref buckets, of 16, and the table spec's Murmur3 example (Appendix B).
for (const [ref, bucket] of [['iceberg', 9], ['main', 0], ['b', 3], ['wap', 3], ['audit', 13]]) {
  if (explorer.refBucket(ref, 16) !== bucket) {
    failures.push(`${ref} is in bucket ${explorer.refBucket(ref, 16)}, not ${bucket}`);
  }
}
if (explorer.murmur3(Array.from(Buffer.from('iceberg', 'utf8'))) !== 1210000089) {
  failures.push(`murmur3("iceberg") is not the spec's 1210000089`);
}

// The conflict encoding a scenario names, with its buckets, as the stamps pane reads it.
{
  const s = fixtures.scenarios.find((x) => x.name === 'concurrent-appends-merged');
  const e = explorer.encoding(Uint8Array.from(Buffer.from(s.hex, 'hex')));
  const got = e && `${e.name} ${e.hash} ${e.refBuckets} ${e.partitionBuckets}`;
  if (got !== 'manifest-window MURMUR3_X86_32 16 0') {
    failures.push(`concurrent-appends-merged names the encoding ${got} (${e && e.source})`);
  }
}

// The README's conflict_state link: concern-vector's 54 stamps, named by its layout.
{
  const link = explorer.parseLink(readme.match(/#build=Table:[0-9a-f]*/)[0]);
  const state = link.bytes.slice(link.bytes.length - 0x38);
  const named = explorer.stamps(state, 'concern-vector').stamps.filter((s) => s.value)
    .map((s) => `${s.name}=${s.value}`).join(', ');
  if (named !== 'schema=3, the table=2, ref ADVANCE, bucket 0=5, ref RESET, bucket 0=4') {
    failures.push(`the README's Table link's stamps read as ${named}`);
  }
}

// The README's first link: an Action whose read_table is {id 3, version 7, refs [main]}.
{
  const link = explorer.parseLink('#build=Action:420a080310071a046d61696e');
  const { model, notes } = explorer.formFromBytes(link.type, link.bytes);
  const action = model.fields.action;
  const table = action.value && action.value.fields;
  if (link.error || notes.length || action.choice !== 'read_table' || table.id.value !== '3'
      || table.version.value !== '7' || table.refs.items.join() !== 'main'
      || hex(explorer.encodeForm('Action', model)) !== '420a080310071a046d61696e') {
    failures.push(`the README's link reads as ${JSON.stringify(model)}`);
  }
}

console.log(`${messages} messages in ${fileCount} files: ${identical} byte-identical, `
  + `${nestedOnly} differ only inside a message they hold, ${messages - identical - nestedOnly} `
  + `differ themselves; ${typesSeen.size} of ${Object.keys(schema.messages).length} message types seen`);
if (mismatches.size > 0) {
  console.log('\nWhere the form writes other bytes than the codec (message, field, kind: '
    + 'messages that differ so):');
  for (const m of mismatches.values()) {
    console.log(`  ${m.type}.${m.field} (${m.kind}): ${m.count}`);
    let shown = 0;
    for (const [detail, where] of m.details) {
      if (shown++ === 3) {
        console.log(`      ... ${m.details.size - 3} more`);
        break;
      }
      console.log(`      ${detail.length > 300 ? `${detail.slice(0, 297)}...` : detail}   [${where}]`);
    }
    for (const note of [...m.notes].slice(0, 3)) console.log(`      form: ${note}`);
  }
}
for (const f of failures) console.log(`FAILED: ${f}`);
process.exit(mismatches.size > 0 || failures.length > 0 ? 1 : 0);
