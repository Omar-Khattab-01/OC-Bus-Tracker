'use strict';

const fs = require('node:fs');
const { downloadOfficial } = require('../lib/gtfs_static_control');

async function main() {
  const [zipFile, metadataFile] = process.argv.slice(2);
  if (!zipFile || !metadataFile) throw new Error('Usage: node tools/download_gtfs_static.js output.zip metadata.json');
  const result = await downloadOfficial();
  // The live official export is authoritative, even if its version or coverage decreases.
  const metadata = { feed: result.feed, remote: { ...result.remote, downloadedAt: new Date().toISOString() } };
  fs.writeFileSync(zipFile, result.buffer);
  fs.writeFileSync(metadataFile, JSON.stringify(metadata));
  console.log(JSON.stringify({ downloaded: metadata.feed, source: metadata.remote }, null, 2));
}

main().catch((error) => { console.error(error.message); process.exitCode = 1; });
