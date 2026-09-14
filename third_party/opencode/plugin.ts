import { tool, type Plugin, type ToolContext } from "@opencode-ai/plugin";
import { definitions } from "./tools.ts";
import {
  environmentBlock,
  metadataSchema,
  post,
  replaceEnvironment,
  resultSchema,
} from "./bridge.ts";

export const HaasPlugin: Plugin = async ({ client }) => {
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
    tool: Object.fromEntries(
      Object.entries(definitions).map(([name, definition]) => [
        name,
        tool({
          ...definition,
          async execute(args, context) {
            // 1.18.30 forwards callID at runtime but omits it from the public SDK type.
            const { callID } = context as ToolContext & { callID?: string };
            if (!callID) throw new Error("OpenCode did not provide a tool call ID");
            return resultSchema.parse(
              await post(
                executorURL,
                {
                  session_id: await sessionID(context.sessionID),
                  message_id: context.messageID,
                  call_id: callID,
                  tool: name,
                  args,
                },
                context.abort,
              ),
            );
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
