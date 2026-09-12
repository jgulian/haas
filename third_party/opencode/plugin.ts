import { tool, type Plugin, type ToolContext } from "@opencode-ai/plugin";
import { definitions } from "./tools.ts";
import {
  environmentBlock,
  metadataSchema,
  post,
  replaceEnvironment,
  resultSchema,
} from "./bridge.ts";

export const HaasPlugin: Plugin = async () => {
  const executorURL = process.env.HAAS_EXECUTOR_URL;
  const metadataURL = process.env.HAAS_METADATA_URL;
  if (!executorURL || !metadataURL) throw new Error("Set HAAS_EXECUTOR_URL and HAAS_METADATA_URL");
  const enabled = process.env.HAAS_TOOLS?.split(",");
  return {
    tool: Object.fromEntries(
      Object.entries(definitions)
        .filter(([name]) => !enabled || enabled.includes(name))
        .map(([name, definition]) => [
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
                    session_id: context.sessionID,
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
            session_id: input.sessionID,
            metadata: block.metadata,
          },
          AbortSignal.timeout(10_000),
        ),
      );
      replaceEnvironment(output.system, block, metadata);
    },
  };
};
