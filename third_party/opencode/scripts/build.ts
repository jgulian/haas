import { dependencies, root } from "./dependencies.ts";
import { resolve } from "node:path";

const result = await Bun.build({
  entrypoints: [resolve(root, "third_party/opencode/thread.ts")],
  outdir: resolve(root, ".haas/build"),
  target: "bun",
  format: "esm",
  plugins: [
    {
      name: "local-dependencies",
      setup(build) {
        // Resolve from the locked dependency tree under .haas.
        build.onResolve({ filter: /^[^./]/ }, (args) => ({
          path: Bun.resolveSync(args.path, dependencies),
        }));
      },
    },
  ],
});
if (!result.success) {
  for (const log of result.logs) console.error(log);
  process.exit(1);
}
console.log("Built .haas/build/thread.js");
