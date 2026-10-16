import { mkdir, copyFile } from "node:fs/promises";
import { join, resolve } from "node:path";

export const root = resolve(import.meta.dir, "../../..");
/** This checkout's own build output for the thread plugin, which no other checkout shares. */
export const output = join(root, "target", "opencode");
export const dependencies = join(output, "dependencies");

await mkdir(dependencies, { recursive: true });
// Keep the root manifest and lockfile authoritative, without root node_modules.
await copyFile(join(root, "package.json"), join(dependencies, "package.json"));
await copyFile(join(root, "bun.lock"), join(dependencies, "bun.lock"));

const installed = Bun.spawnSync(
  [process.execPath, "install", "--frozen-lockfile", "--ignore-scripts"],
  { cwd: dependencies, stdout: "inherit", stderr: "inherit" },
);
if (installed.exitCode !== 0) process.exit(installed.exitCode);
