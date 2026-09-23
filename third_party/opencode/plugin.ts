import { tool, type PluginOptions } from "@opencode-ai/plugin";
import type { PatchedHooks, PatchedInput } from "./hooks.ts";
import {
  environmentBlock,
  executionResultSchema,
  metadataSchema,
  post,
  replaceEnvironment,
} from "./bridge.ts";

export const HaasPlugin = async (
  input: PatchedInput,
  options?: PluginOptions,
): Promise<PatchedHooks> => {
  if (!input.experimental_toolExecutionOverride)
    throw new Error("HaaS requires the patched OpenCode runtime. Run bun run setup.");
  const { client } = input;
  let allowedModels = new Set<string>();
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
  const eventURL = `${coordinatorURL}/internal/events`;
  let eventDelivery: Promise<unknown> = Promise.resolve();
  const boundSessions = new Map<string, string>();
  async function boundSessionID(remoteID: string): Promise<string | undefined> {
    const cached = boundSessions.get(remoteID);
    if (cached) return cached;
    const response = await client.session.get({ path: { id: remoteID }, throwOnError: true });
    const session = tool.schema
      .object({
        metadata: tool.schema
          .object({ haas_session_id: tool.schema.string().min(1).optional() })
          .optional(),
      })
      .parse(response.data);
    if (session.metadata?.haas_session_id) {
      boundSessions.set(remoteID, session.metadata.haas_session_id);
      return session.metadata.haas_session_id;
    }
    return undefined;
  }
  async function sessionID(remoteID: string): Promise<string> {
    const id = await boundSessionID(remoteID);
    if (id) return id;
    throw new Error("OpenCode session has no coordinator-assigned identity");
  }
  return {
    event: async ({ event }) => {
      const properties = event.properties as
        | {
            sessionID?: string;
            part?: { sessionID?: string };
            info?: { sessionID?: string; id?: string };
          }
        | undefined;
      const nativeID =
        properties?.sessionID ??
        properties?.part?.sessionID ??
        properties?.info?.sessionID ??
        properties?.info?.id;
      if (!nativeID) return;
      const delivery = eventDelivery.then(async () => {
        const haasID = await boundSessionID(nativeID);
        if (haasID)
          await post(eventURL, {
            session_id: haasID,
            thread_id: nativeID,
            event,
          });
      });
      eventDelivery = delivery.catch(() => {});
      await delivery;
    },
    config: async (config) => {
      // OpenCode supplies its resolved configuration during plugin initialization.
      allowedModels = new Set(
        [config.model, config.small_model].filter(
          (model): model is string => typeof model === "string",
        ),
      );
    },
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
        if (!allowedModels.has(modelID))
          throw new Error(`Subagent model ${modelID} is not the configured main or small model`);

        args = {
          ...task,
          system_prompt: agent.prompt ?? null,
          model: modelID,
        };
      }
      const execution = executionResultSchema.parse(
        await post(
          executorURL,
          {
            session_id: await sessionID(input.sessionID),
            thread_id: input.sessionID,
            ...(args !== input.args ? { original_args: input.args } : {}),
            message_id: input.messageID,
            call_id: input.callID,
            tool: input.tool,
            origin: input.origin,
            args,
          },
          input.abort,
        ),
      );
      // Passthrough leaves the patched dispatcher responsible for native execution.
      // Await the coordinator decision first; callback failures must stop execution.
      if (execution.disposition === "passthrough") delete output.result;
      else output.result = execution.result;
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
          },
          AbortSignal.timeout(10_000),
        ),
      );
      replaceEnvironment(output.system, block, metadata);
    },
  };
};
