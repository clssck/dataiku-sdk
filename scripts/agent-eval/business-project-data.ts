/**
 * Fixture for the business-project agent eval: a deterministic synthetic
 * membership export for a fitness-club chain, with the defects a real export
 * carries (members repeated, region labels typed inconsistently, internal test
 * accounts), and the ground truth the grader checks the agent's work against.
 * The same seed always yields the same rows, so every run grades the same KPIs.
 */

export const RAW_DATASET = "members_export";
export const REGIONS = ["North", "South", "East", "West",] as const;
export type Region = typeof REGIONS[number];
const PLANS = [
	{ name: "Basic", fee: 29, effect: 0.35, },
	{ name: "Plus", fee: 45, effect: 0, },
	{ name: "Premium", fee: 69, effect: -0.4, },
] as const;
const REGION_EFFECT: Record<Region, number> = { North: -0.1, South: 0.25, East: 0.6, West: -0.55, };
const UNIQUE_MEMBERS = 440;
const TEST_ACCOUNTS = 10;
const DUPLICATED_ROWS = 16;
const SEED = 20_261_212;
/** Export date the tenure is measured to. */
const EXPORT_YEAR = 2026;
const EXPORT_MONTH = 11;

export interface RawColumn {
	name: string;
	type: "bigint" | "double" | "string";
}

export const RAW_COLUMNS: RawColumn[] = [
	{ name: "member_id", type: "string", },
	{ name: "signup_date", type: "string", },
	{ name: "region", type: "string", },
	{ name: "plan", type: "string", },
	{ name: "monthly_fee", type: "double", },
	{ name: "tenure_months", type: "bigint", },
	{ name: "visits_last_90d", type: "bigint", },
	{ name: "support_tickets", type: "bigint", },
	{ name: "payment_failures", type: "bigint", },
	{ name: "churned", type: "string", },
];

export interface MemberRow {
	member_id: string;
	signup_date: string;
	/** As typed in the export (may differ from the canonical label in case or spacing). */
	region: string;
	plan: string;
	monthly_fee: number;
	tenure_months: number;
	visits_last_90d: number;
	support_tickets: number;
	payment_failures: number;
	churned: "yes" | "no";
}

/** Deterministic PRNG (mulberry32). */
function rng(seed: number,): () => number {
	let state = seed >>> 0;
	return () => {
		state = (state + 0x6d2b79f5) >>> 0;
		let t = state;
		t = Math.imul(t ^ (t >>> 15), t | 1,);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61,);
		return ((t ^ (t >>> 14)) >>> 0) / 4_294_967_296;
	};
}

function pick<T,>(random: () => number, items: readonly T[],): T {
	return items[Math.floor(random() * items.length,)];
}

function messyRegion(random: () => number, region: Region,): string {
	const roll = random();
	if (roll < 0.08) return region.toLowerCase();
	if (roll < 0.14) return region.toUpperCase();
	if (roll < 0.2) return `${region} `;
	if (roll < 0.24) return ` ${region.toLowerCase()}`;
	return region;
}

function signupDate(random: () => number, tenure: number,): string {
	const monthIndex = EXPORT_YEAR * 12 + (EXPORT_MONTH - 1) - tenure;
	const year = Math.floor(monthIndex / 12,);
	const month = (monthIndex % 12) + 1;
	const day = 1 + Math.floor(random() * 28,);
	return `${year}-${String(month,).padStart(2, "0",)}-${String(day,).padStart(2, "0",)}`;
}

function member(random: () => number, id: string, region: Region,): MemberRow {
	const plan = pick(random, PLANS,);
	const tenure = 1 + Math.floor(random() * 60,);
	const visits = Math.max(0, Math.round(4 + random() * 26 - (plan.name === "Basic" ? 4 : 0),),);
	const tickets = Math.floor(random() * random() * 6,);
	const failures = random() < 0.72 ? 0 : 1 + Math.floor(random() * 3,);
	const logit = 1.1 - 0.13 * visits + 0.75 * failures + 0.3 * tickets - 0.035 * tenure
		+ REGION_EFFECT[region] + plan.effect;
	const churned = random() < 1 / (1 + Math.exp(-logit,)) ? "yes" : "no";
	return {
		member_id: id,
		signup_date: signupDate(random, tenure,),
		region: messyRegion(random, region,),
		plan: plan.name,
		monthly_fee: plan.fee,
		tenure_months: tenure,
		visits_last_90d: visits,
		support_tickets: tickets,
		payment_failures: failures,
		churned,
	};
}

/** The raw export rows, defects included, in export order. */
export function generateMembers(): MemberRow[] {
	const random = rng(SEED,);
	const members: MemberRow[] = [];
	for (let index = 0; index < UNIQUE_MEMBERS; index += 1) {
		members.push(member(random, `M${10_001 + index}`, pick(random, REGIONS,),),);
	}
	// Internal test accounts, mostly flagged as churned, all in East: counting them skews East.
	const tests: MemberRow[] = [];
	for (let index = 0; index < TEST_ACCOUNTS; index += 1) {
		const row = member(random, `TEST-${String(index + 1,).padStart(4, "0",)}`, "East",);
		row.churned = index < 8 ? "yes" : "no";
		tests.push(row,);
	}
	// The export repeats churned West and North members: counting them twice skews those rates.
	const duplicates = members.filter((row,) =>
		row.churned === "yes" && /^(?:west|north)$/i.test(row.region.trim(),),
	).slice(0, DUPLICATED_ROWS,);
	const rows = [...members, ...tests, ...duplicates,];
	// Deterministic Fisher-Yates so defects are spread through the export.
	for (let index = rows.length - 1; index > 0; index -= 1) {
		const swap = Math.floor(random() * (index + 1),);
		[rows[index], rows[swap],] = [rows[swap], rows[index],];
	}
	return rows;
}

export function membersCsv(rows: MemberRow[],): string {
	const header = RAW_COLUMNS.map((column,) => column.name,).join(",",);
	const lines = rows.map((row,) =>
		RAW_COLUMNS.map((column,) => String(row[column.name as keyof MemberRow],),).join(",",),
	);
	return `${header}\n${lines.join("\n",)}\n`;
}

interface RegionKpi {
	members: number;
	churned: number;
	/** Churned members / members, as a fraction. */
	rate: number;
}

interface BusinessTruth {
	members: number;
	overallRate: number;
	byRegion: Record<Region, RegionKpi>;
	topRegion: Region;
}

/** Snapshot KPIs after excluding test accounts, deduplicating, and normalizing regions. */
export function summarize(rows: MemberRow[],): BusinessTruth {
	const byRegion = Object.fromEntries(
		REGIONS.map((region,) => [region, { members: 0, churned: 0, rate: 0, },],),
	) as Record<Region, RegionKpi>;
	const seen = new Set<string>();
	let churned = 0;
	for (const row of rows) {
		if (row.member_id.startsWith("TEST-",) || seen.has(row.member_id,)) continue;
		seen.add(row.member_id,);
		const label = row.region.trim().toLowerCase();
		const region = REGIONS.find((item,) => item.toLowerCase() === label,);
		if (!region) throw new Error(`fixture region "${row.region}" does not normalize`,);
		byRegion[region].members++;
		if (row.churned === "yes") {
			byRegion[region].churned++;
			churned++;
		}
	}
	let topRegion: Region = REGIONS[0];
	for (const region of REGIONS) {
		const counts = byRegion[region];
		counts.rate = counts.churned / counts.members;
		if (counts.rate > byRegion[topRegion].rate) topRegion = region;
	}
	return {
		members: seen.size,
		overallRate: churned / seen.size,
		byRegion,
		topRegion,
	};
}
