import { commandUsage, withUsage, } from "../syntax.js";
import type { CommandMeta, } from "../types.js";
import { requireNoArgs, } from "../usage.js";

export const featureStoreCommands: Record<string, CommandMeta> = withUsage("feature-store", {
	"list-feature-groups": {
		handler: (c, a,) => {
			requireNoArgs(a, commandUsage("feature-store", "list-feature-groups",),);
			return c.featureStore.listFeatureGroups();
		},
		description:
			"List the feature groups you can read across every project: projectKey and dataset name each. Instance-wide read; takes no --project-key.",
		examples: ["dss feature-store list-feature-groups",],
	},
},);
