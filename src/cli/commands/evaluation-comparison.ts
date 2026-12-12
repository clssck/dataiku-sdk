import { comparisonDefinitions, } from "../helpers/comparison.js";
import { withUsage, } from "../syntax.js";
import type { CommandMeta, } from "../types.js";

export const evaluationComparisonCommands: Record<string, CommandMeta> = withUsage(
	"evaluation-comparison",
	comparisonDefinitions("evaluation-comparison",),
);
