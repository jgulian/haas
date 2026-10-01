import type { Hooks, PluginInput } from "@opencode-ai/plugin";

export type ToolOrigin =
  | { type: "local" }
  | { type: "client" }
  | { type: "mcp"; server: string; tool: string }
  | {
      type: "mcp_resource";
      operation: "resources/list" | "resources/templates/list" | "resources/read";
      server?: string;
    };

// Additions supplied by patches/0001-tool-execution-override.patch.
export type OverrideInput = {
  tool: string;
  origin: ToolOrigin;
  sessionID: string;
  messageID: string;
  callID: string;
  args: unknown;
  abort: AbortSignal;
};
export type OverrideOutput = {
  result?: {
    output: string;
    title?: string;
    metadata?: Record<string, unknown>;
  };
  /** Leave the call running after its step; the record is kept in the part's state metadata. */
  deferred?: Record<string, unknown>;
};
export type PatchedInput = PluginInput & { experimental_toolExecutionOverride?: true };
export type SessionTool = { id: string; description: string; parameters: Record<string, unknown> };
export type PatchedHooks = Hooks & {
  "tool.execute.override": (input: OverrideInput, output: OverrideOutput) => Promise<void>;
  "experimental.session.tools": (
    input: { sessionID: string },
    output: { tools: SessionTool[]; builtins?: string[] },
  ) => Promise<void>;
};
