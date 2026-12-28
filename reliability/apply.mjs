// Registers rust-indexer in a checkout of the benchmark, and changes two things
// about its generated chain. Usage: node apply.mjs <checkout>
import fs from "node:fs";
import path from "node:path";

const root = process.argv[2];
function edit(file, pairs) {
  let text = fs.readFileSync(path.join(root, file), "utf8");
  for (const [from, to] of pairs) {
    if (text.split(from).length !== 2) throw new Error(`${file}: expected once: ${from}`);
    text = text.replace(from, () => to);
  }
  fs.writeFileSync(path.join(root, file), text);
}

edit("cases/lib/drivers/index.ts", [
  ['import { sqdDriver } from "./sqd.ts";\n', 'import { rustIndexerDriver } from "./rust-indexer.ts";\nimport { sqdDriver } from "./sqd.ts";\n'],
  ["  subgraph: subgraphDriver,\n", '  "rust-indexer": rustIndexerDriver,\n  subgraph: subgraphDriver,\n'],
  [
    '  rindexer: {\n    name: "Rindexer",\n',
    '  "rust-indexer": {\n    name: "rust-indexer",\n    toolUrl: "https://github.com/kyunghoon02/rust-indexer",\n' +
      '    source: "RPC",\n    sourceUrl: HYPERRPC_URL,\n    storage: "Postgres",\n  },\n  rindexer: {\n    name: "Rindexer",\n',
  ],
]);
edit("reliability/lib/tools.ts", [
  ['  "rindexer",\n  "sqd-rpc",\n', '  "rindexer",\n  "rust-indexer",\n  "sqd-rpc",\n'],
  ['  rindexer: "rindexer",\n', '  rindexer: "rindexer",\n  "rust-indexer": "rust-indexer",\n'],
]);
edit("reliability/lib/chain-mock.ts", [
  // The specification requires this field, and alloy does not read a header
  // without it.
  [
    '      nonce: "0x0000000000000000",\n',
    '      nonce: "0x0000000000000000",\n      mixHash: hex32("mix", block.number, block.epoch),\n',
  ],
  // Receipts can also be asked for by the hash of the block, which rust-indexer
  // does so that they cannot come from another fork.
  [
    '      case "eth_getBlockReceipts": {\n        const height = blockRef(params[0]);\n        const block = height === null ? null : blockAt(height);\n',
    '      case "eth_getBlockReceipts": {\n        const hash = (params[0] as { blockHash?: string })?.blockHash ?? String(params[0]);\n' +
      '        const height = blockRef(params[0]);\n        const block = hash.length === 66 ? blockByHash(hash) : height === null ? null : blockAt(height);\n',
  ],
  // Finalizes blocks 64 behind the head, as Ethereum does. The chain calls its
  // head final and then replaces it, and rust-indexer never rolls back what the
  // node called final.
  [
    '    if (["latest", "pending", "safe", "finalized"].includes(ref)) {\n',
    '    if (["safe", "finalized"].includes(ref)) return Math.max(spec.startBlock, servedHead() - 64);\n' +
      '    if (["latest", "pending", "safe", "finalized"].includes(ref)) {\n',
  ],
]);
