import { resolve } from "node:path";

const args = process.argv.slice(2);
if (args.some((arg) => arg !== "--check")) {
  console.error("Usage: bun run format [--check]");
  process.exit(1);
}

const result = Bun.spawnSync(
  [
    "bun",
    "x",
    "--bun",
    "prettier@3.6.2",
    args.includes("--check") ? "--check" : "--write",
    "--ignore-path",
    ".gitignore",
    "--cache-location",
    "target/opencode/prettier",
    "third_party/opencode/**/*.{ts,json,md}",
    "package.json",
    "tsconfig.json",
    ".prettierrc.json",
  ],
  {
    cwd: resolve(import.meta.dir, "../../.."),
    stdin: "inherit",
    stdout: "inherit",
    stderr: "inherit",
  },
);
process.exit(result.exitCode);
