import { mkdir, copyFile } from "node:fs/promises";
import { join, resolve } from "node:path";

export const root = resolve(import.meta.dir, "../../..");
export const dependencies = join(root, ".haas", "dependencies");

await mkdir(dependencies, { recursive: true });
// Keep the root manifest and lockfile authoritative, without root node_modules.
await copyFile(join(root, "package.json"), join(dependencies, "package.json"));
await copyFile(join(root, "bun.lock"), join(dependencies, "bun.lock"));

const installed = Bun.spawnSync(
  [process.execPath, "install", "--frozen-lockfile", "--ignore-scripts"],
  { cwd: dependencies, stdout: "inherit", stderr: "inherit" },
);
if (installed.exitCode !== 0) process.exit(installed.exitCode);

// Tests execute the bundle while TypeScript follows the plugin's source types.
await Bun.write(
  join(root, ".haas", "build", "plugin.d.ts"),
  'export { HaasPlugin } from "../../third_party/opencode/plugin.ts";\n',
);
