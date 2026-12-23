// Fails unless the extension's line coverage meets the gate (Phase 2 exit: at least 75%), and,
// with a floor, unless each file's does too: so a new file with no tests cannot ship while the
// total stays above the gate (LP-el1).
//   node scripts/check_coverage.mjs coverage/coverage-summary.json 75 40
import fs from 'node:fs';

const [file, threshold, floor] = process.argv.slice(2);
const summary = JSON.parse(fs.readFileSync(file, 'utf8'));
const { lines, branches, functions } = summary.total;
console.log(`coverage: lines ${lines.pct}%, branches ${branches.pct}%, functions ${functions.pct}%`);
const below = [];
for (const [name, entry] of Object.entries(summary)) {
  if (name === 'total') {
    continue;
  }
  const pct = entry.lines.pct;
  console.log(`  ${typeof pct === 'number' ? pct.toFixed(1).padStart(5) : '    ?'}%  ${name}`);
  // A file with no lines to cover says "Unknown", or 100: it has nothing to test
  if (floor !== undefined && entry.lines.total > 0 && !(typeof pct === 'number' && pct >= Number(floor))) {
    below.push(`${name}: ${pct}%`);
  }
}
let failed = false;
// An empty report gives "Unknown", which must fail, not compare as false
if (typeof lines.pct !== 'number' || lines.pct < Number(threshold)) {
  console.error(`line coverage ${lines.pct}% is below the ${threshold}% gate`);
  failed = true;
}
if (below.length) {
  console.error(`line coverage of ${below.length} file(s) is below the ${floor}% floor:\n  ${below.join('\n  ')}`);
  failed = true;
}
if (failed) {
  process.exit(1);
}
