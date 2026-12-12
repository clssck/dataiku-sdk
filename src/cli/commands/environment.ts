import { withUsage, } from "../syntax.js";
import type { CommandMeta, } from "../types.js";

export const environmentCommands: Record<string, CommandMeta> = withUsage("environment", {
	report: {
		handler: (client, _args, flags,) =>
			client.environment.report(flags["project-key"] as string | undefined,),
		description:
			"Report DSS version, observed read permissions, connections, execution settings, code environments and license metadata. GET-only; no project or administrator access required. Unavailable sections retain their source and next action.",
		examples: ["dss environment report", "dss environment report --project-key MYPROJECT",],
	},
},);
