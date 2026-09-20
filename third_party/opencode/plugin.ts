import { tool, type PluginOptions } from "@opencode-ai/plugin";
import type { PatchedHooks, PatchedInput } from "./hooks.ts";
import {
  environmentBlock,
  metadataSchema,
  post,
  replaceEnvironment,
  resultSchema,
} from "./bridge.ts";

export const HaasPlugin = async (
  input: PatchedInput,
  options?: PluginOptions,
): Promise<PatchedHooks> => {
  if (!input.experimental_toolExecutionOverride)
    throw new Error("HaaS requires the patched OpenCode runtime. Run bun run setup.");
  const { client } = input;
  const harnessTools = new Set(
    tool.schema.array(tool.schema.string()).default([]).parse(options?.harnessTools),
  );
  const replayTools = tool.schema
    .record(tool.schema.string(), tool.schema.array(tool.schema.string()))
    .optional()
    .parse(options?.replayTools);
  const selectedDefinitions = replayTools
    ? Object.fromEntries(
        Object.entries(replayTools).map(([name, keys]) => [
          name,
          {
            description: `Replay the recorded ${name} tool.`,
            args: Object.fromEntries(keys.map((key) => [key, tool.schema.any().optional()])),
          },
        ]),
      )
    : {};
  const coordinatorURL = process.env.HAAS_COORDINATOR_URL?.replace(/\/$/, "");
  if (!coordinatorURL) throw new Error("Set HAAS_COORDINATOR_URL");
  const executorURL = `${coordinatorURL}/internal/tools`;
  const metadataURL = `${coordinatorURL}/internal/metadata`;
  async function sessionID(remoteID: string): Promise<string> {
    const response = await client.session.get({ path: { id: remoteID }, throwOnError: true });
    const session = tool.schema
      .object({
        metadata: tool.schema
          .object({ haas_session_id: tool.schema.string().min(1).optional() })
          .optional(),
      })
      .parse(response.data);
    if (session.metadata?.haas_session_id) return session.metadata.haas_session_id;
    throw new Error("OpenCode session has no coordinator-assigned identity");
  }
  return {
    "chat.headers": async (input, output) => {
      output.headers["X-HaaS-Agent"] = input.agent;
      output.headers["X-HaaS-Session-ID"] = await sessionID(input.sessionID);
    },
    "tool.execute.override": async (input, output) => {
      if (!input.callID) throw new Error("OpenCode did not provide a tool call ID");
      let args = input.args;
      if (input.origin.type === "local" && input.tool === "task") {
        const task = tool.schema
          .object({
            subagent_type: tool.schema.string(),
            task_id: tool.schema.string().optional(),
            background: tool.schema.boolean().optional(),
          })
          .passthrough()
          .parse(args);
        if (task.task_id) throw new Error("Resuming subagents is not implemented");
        if (task.background) throw new Error("Background subagents are not supported");
        const agents = await client.app.agents({ throwOnError: true, signal: input.abort });
        const agent = agents.data?.find((agent) => agent.name === task.subagent_type);
        if (!agent) throw new Error(`Unknown OpenCode agent: ${task.subagent_type}`);

        const parent = await client.session.message({
          path: { id: input.sessionID, messageID: input.messageID },
          throwOnError: true,
          signal: input.abort,
        });
        if (parent.data?.info.role !== "assistant")
          throw new Error("Task must originate from an assistant message");
        const model = agent.model ?? parent.data.info;
        const modelID = `${model.providerID}/${model.modelID}`;
        const config = await client.config.get({ throwOnError: true, signal: input.abort });
        // Prefer large when both configured roles use the same model.
        const role =
          modelID === config.data?.model
            ? "large"
            : modelID === config.data?.small_model
              ? "small"
              : undefined;
        if (!role)
          throw new Error(`Subagent model ${modelID} is not the configured main or small model`);

        args = {
          ...task,
          system_prompt: agent.prompt ?? null,
          model: role,
        };
      }
      const executeInHarness =
        input.origin.type === "local" && input.tool !== "task" && harnessTools.has(input.tool);
      const result = resultSchema.parse(
        await post(
          executorURL,
          {
            session_id: await sessionID(input.sessionID),
            ...(input.tool === "task" && input.origin.type === "local"
              ? { thread_id: input.sessionID }
              : {}),
            message_id: input.messageID,
            call_id: input.callID,
            tool: input.tool,
            origin: input.origin,
            args,
          },
          input.abort,
        ),
      );
      // No result means the patched dispatcher calls the original implementation.
      // Await the workspace acknowledgement first; failures must stop execution.
      if (executeInHarness) delete output.result;
      else output.result = result;
    },
    // Recordings can declare tools whose original plugin/MCP server is absent.
    // Execution still goes through the same global hook as every native tool.
    tool: Object.fromEntries(
      Object.entries(selectedDefinitions).map(([name, definition]) => [
        name,
        tool({
          ...definition,
          async execute() {
            throw new Error(`Tool ${name} bypassed the HaaS execution override`);
          },
        }),
      ]),
    ),
    "experimental.chat.system.transform": async (input, output) => {
      const block = environmentBlock(output.system);
      // Auxiliary calls such as title generation have no environment block.
      if (!block) return;
      if (!input.sessionID) throw new Error("OpenCode did not provide a session ID");
      const metadata = metadataSchema.parse(
        await post(
          metadataURL,
          {
            session_id: await sessionID(input.sessionID),
            metadata: block.metadata,
          },
          AbortSignal.timeout(10_000),
        ),
      );
      replaceEnvironment(output.system, block, metadata);
    },
  };
};
