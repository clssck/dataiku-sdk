import { comparisonDefinitions, } from "../helpers/comparison.js";
import { withUsage, } from "../syntax.js";
import type { CommandMeta, } from "../types.js";

export const modelComparisonCommands: Record<string, CommandMeta> = withUsage(
	"model-comparison",
	comparisonDefinitions("model-comparison",),
);
