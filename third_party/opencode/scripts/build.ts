import { dependencies, output, root } from "./dependencies.ts";
import { join, relative, resolve } from "node:path";

const result = await Bun.build({
  entrypoints: [resolve(root, "third_party/opencode/thread.ts")],
  outdir: output,
  target: "bun",
  format: "esm",
  plugins: [
    {
      name: "local-dependencies",
      setup(build) {
        // Resolve from the locked dependency tree under this checkout's build output.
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
console.log(`Built ${relative(root, join(output, "thread.js"))}`);
