// VS Code's TypeScript resolver cannot see Bun's global cache on its own.
import "@opencode-ai/plugin";
import "typescript@5.8.2";
import { mkdir, symlink, unlink } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";

const root = resolve(import.meta.dir, "../../..");
// Populate Bun's cache at runtime; declarations are loaded through typeRoots.
const bunTypesPackage = "@types/bun@1.4.2";
await import(`${bunTypesPackage}/package.json`);
const types = join(root, ".haas", "types");
await mkdir(types, { recursive: true });

const bunWrapper = dirname(Bun.resolveSync(`${bunTypesPackage}/package.json`, root));
const bunTypes = dirname(Bun.resolveSync("bun-types/package.json", bunWrapper));
const nodeTypes = dirname(Bun.resolveSync("@types/node/package.json", bunTypes));
const sdk = Bun.resolveSync("@opencode-ai/plugin", root);
const sdkDir = dirname(sdk);
await mkdir(join(types, "@opencode-ai"), { recursive: true });
for (const [name, source] of [
  ["bun", bunTypes],
  ["node", nodeTypes],
  ["@opencode-ai/plugin", sdkDir],
  ["@opencode-ai/sdk", dirname(Bun.resolveSync("@opencode-ai/sdk", sdkDir))],
  ["zod", dirname(Bun.resolveSync("zod", sdkDir))],
  ["typescript@5.8.2", dirname(dirname(Bun.resolveSync("typescript@5.8.2", root)))],
  ["undici-types", dirname(Bun.resolveSync("undici-types/index.d.ts", nodeTypes))],
]) {
  const target = join(types, name);
  await unlink(target).catch((error: NodeJS.ErrnoException) => {
    if (error.code !== "ENOENT") throw error;
  });
  await symlink(source, target, "dir");
}
// Test imports execute the built JS while TypeScript follows the source types.
await Bun.write(
  join(root, ".haas", "build", "plugin.d.ts"),
  'export { HaasPlugin } from "../../third_party/opencode/plugin.ts";\n',
);
