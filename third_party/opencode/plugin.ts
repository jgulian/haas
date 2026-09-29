import { tool } from "@opencode-ai/plugin";
import type { PatchedHooks, PatchedInput, SessionTool } from "./hooks.ts";
import {
  environmentBlock,
  executionResultSchema,
  metadataSchema,
  post,
  replaceEnvironment,
} from "./bridge.ts";

export const HaasPlugin = async (input: PatchedInput): Promise<PatchedHooks> => {
  if (!input.experimental_toolExecutionOverride)
    throw new Error("HaaS requires the patched OpenCode runtime. Run bun run setup.");
  const { client } = input;
  let allowedModels = new Set<string>();
  const coordinatorURL = process.env.HAAS_COORDINATOR_URL?.replace(/\/$/, "");
  if (!coordinatorURL) throw new Error("Set HAAS_COORDINATOR_URL");
  const executorURL = `${coordinatorURL}/internal/tools`;
  const metadataURL = `${coordinatorURL}/internal/metadata`;
  const eventURL = `${coordinatorURL}/internal/events`;
  // Client tools are fixed when a coordinator session starts, so one fetch per thread suffices.
  const clientTools = new Map<string, Promise<SessionTool[]>>();
  async function metadata(nativeID: string) {
    return metadataSchema.parse(
      await post(
        metadataURL,
        { session_id: await sessionID(nativeID), thread_id: nativeID },
        AbortSignal.timeout(10_000),
      ),
    );
  }
  let eventDelivery: Promise<unknown> = Promise.resolve();
  const boundSessions = new Map<string, string>();
  // Events published before the coordinator binds a session, such as session.created, are
  // held until it does: replaying a session needs its durable log gap-free from sequence 0.
  const unboundEvents = new Map<string, unknown[]>();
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
        if (!haasID) {
          if (event.type === "session.deleted") unboundEvents.delete(nativeID);
          else unboundEvents.set(nativeID, [...(unboundEvents.get(nativeID) ?? []), event]);
          return;
        }
        const held = unboundEvents.get(nativeID) ?? [];
        while (held.length > 0) {
          await post(eventURL, { session_id: haasID, thread_id: nativeID, event: held[0] });
          held.shift();
        }
        unboundEvents.delete(nativeID);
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
    "experimental.session.tools": async (input, output) => {
      let tools = clientTools.get(input.sessionID);
      if (!tools) {
        // HaaS validated each schema string as a JSON object when the session started.
        tools = metadata(input.sessionID).then(({ tools }) =>
          tools.map(({ name, description, parameters }) => ({
            id: name,
            description,
            parameters: JSON.parse(parameters),
          })),
        );
        clientTools.set(input.sessionID, tools);
        tools.catch(() => clientTools.delete(input.sessionID));
      }
      output.tools.push(...(await tools));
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
          // Tool calls, including client tools awaiting an answer, run until they finish
          // or OpenCode aborts them.
          { idleTimeout: false },
        ),
      );
      // Passthrough leaves the patched dispatcher responsible for native execution.
      // Await the coordinator decision first; callback failures must stop execution.
      if (execution.disposition === "passthrough") delete output.result;
      else output.result = execution.result;
    },
    "experimental.chat.system.transform": async (input, output) => {
      const block = environmentBlock(output.system);
      // Auxiliary calls such as title generation have no environment block.
      if (!block) return;
      if (!input.sessionID) throw new Error("OpenCode did not provide a session ID");
      replaceEnvironment(output.system, block, (await metadata(input.sessionID)).environment);
    },
  };
};
