// Import once to populate Bun's shared cache without creating node_modules.
import "@opencode-ai/plugin";
import "./editor.ts";
import { resolve } from "node:path";

const root = resolve(import.meta.dir, "../../..");

const result = await Bun.build({
  entrypoints: [resolve(root, "third_party/opencode/plugin.ts")],
  outdir: resolve(root, ".haas/build"),
  target: "bun",
  format: "esm",
  plugins: [
    {
      name: "shared-cache",
      setup(build) {
        // Bun's runtime supports cache resolution; its bundler needs this adapter.
        build.onResolve({ filter: /^[^./]/ }, (args) => ({
          path: Bun.resolveSync(args.path, args.resolveDir),
        }));
      },
    },
  ],
});
if (!result.success) {
  for (const log of result.logs) console.error(log);
  process.exit(1);
}
console.log("Built .haas/build/plugin.js");
