import { tool } from "@opencode-ai/plugin";
import type { PatchedHooks, PatchedInput } from "./hooks.ts";
import { environmentBlock, replaceEnvironment } from "./bridge.ts";

// The OpenCode harness writes this record into each session's metadata; the plugin keeps no
// state of its own, so a session replayed on another server behaves the same.
const s = tool.schema;
const threadSchema = s
  .object({
    tools: s.array(
      s
        .object({
          name: s.string().min(1),
          description: s.string(),
          parameters: s.record(s.string(), s.unknown()),
        })
        .strict(),
    ),
    environment: s
      .object({
        directory: s.string().min(1),
        worktree: s.string().min(1),
        is_git_repo: s.boolean(),
        platform: s.string().min(1),
        date: s.string().min(1),
      })
      .strict()
      .optional(),
  })
  .strict();

// Built-in tools that stay available. `invalid` and `todowrite` run here, since they need nothing
// outside OpenCode; the workspace tools and questions to the user are answered through HaaS.
// `task` is off: subagents are not offered to OpenCode threads.
const builtins = [
  "bash",
  "read",
  "write",
  "edit",
  "apply_patch",
  "glob",
  "grep",
  "question",
  "invalid",
  "todowrite",
];
const local = ["invalid", "todowrite"];

/** Routes every model call to HaaS and defers every tool call, so a session can freeze. */
export const HaasThreadPlugin = async (input: PatchedInput): Promise<PatchedHooks> => {
  if (!input.experimental_toolExecutionOverride)
    throw new Error("HaaS requires the patched OpenCode runtime. Run bun run setup.");
  const { client } = input;

  async function thread(sessionID: string) {
    const response = await client.session.get({ path: { id: sessionID }, throwOnError: true });
    const metadata = s
      .object({ metadata: s.object({ haas_thread: threadSchema }).passthrough() })
      .parse(response.data).metadata;
    return metadata.haas_thread;
  }

  return {
    "chat.headers": async (input, output) => {
      output.headers["X-HaaS-Session"] = input.sessionID;
    },
    "experimental.session.tools": async (input, output) => {
      output.builtins = builtins;
      for (const { name, description, parameters } of (await thread(input.sessionID)).tools)
        output.tools.push({ id: name, description, parameters });
    },
    "tool.execute.override": async (input, output) => {
      if (input.origin.type === "local" && local.includes(input.tool)) return;
      output.deferred = {};
    },
    "experimental.chat.system.transform": async (input, output) => {
      const block = environmentBlock(output.system);
      // Auxiliary calls such as title generation have no environment block.
      if (!block) return;
      if (!input.sessionID) throw new Error("OpenCode did not provide a session ID");
      const { environment } = await thread(input.sessionID);
      if (!environment) throw new Error("The session has no workspace metadata");
      // The date comes from the workspace metadata, never from this host's clock.
      replaceEnvironment(output.system, block, environment);
    },
  };
};
