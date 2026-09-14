import { tool, type ToolDefinition } from "@opencode-ai/plugin";

// Remote executors own behavior; these are the model-facing argument schemas.
const s = tool.schema;
export const definitions: Record<string, Omit<ToolDefinition, "execute">> = {
  bash: {
    description: "Run a shell command in the execution workspace.",
    args: {
      command: s.string(),
      description: s.string().optional(),
      workdir: s.string().optional(),
      timeout: s.number().positive().optional().describe("Timeout in milliseconds"),
    },
  },
  read: {
    description: "Read a file or list a directory in the execution workspace.",
    args: {
      filePath: s.string(),
      offset: s.number().int().positive().optional().describe("First line, starting at 1"),
      limit: s.number().int().positive().optional(),
    },
  },
  write: {
    description: "Write content to a file in the execution workspace.",
    args: { filePath: s.string(), content: s.string() },
  },
  edit: {
    description: "Replace an exact string in a file in the execution workspace.",
    args: {
      filePath: s.string(),
      oldString: s.string(),
      newString: s.string(),
      replaceAll: s.boolean().optional(),
    },
  },
  apply_patch: {
    description:
      "Apply a patch to the execution workspace. Wrap it in *** Begin Patch and *** End Patch. Use *** Add File: path with + lines, *** Delete File: path, or *** Update File: path with @@ hunks and space/-/+ prefixed lines.",
    args: { patchText: s.string() },
  },
  glob: {
    description: "Find files by glob pattern in the execution workspace.",
    args: { pattern: s.string(), path: s.string().optional() },
  },
  grep: {
    description: "Search file contents by regular expression in the execution workspace.",
    args: { pattern: s.string(), path: s.string().optional(), include: s.string().optional() },
  },
};
