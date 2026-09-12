// Import once to populate Bun's shared cache without creating node_modules.
import "@opencode-ai/plugin";
import "./editor.ts";

const result = await Bun.build({
  entrypoints: ["./third_party/opencode/plugin.ts"],
  outdir: "./.haas/build",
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
