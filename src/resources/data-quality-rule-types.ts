import { ClientValidationError, } from "../errors.js";

/**
 * DSS 15 data quality rule types, taken from the rule catalog, validators, and
 * rule-type guards the DSS 15 web UI ships, and checked against a live DSS
 * 15.0.1 instance. DSS accepts several broken rules silently: it drops an
 * unknown `thresholdType`, `periodUnit`, or `computeOnBuildMode` value, ignores
 * misnamed fields such as `values` on a ValuesInSetRule, and stores a rule
 * without `thresholdType`; compute then reports `Threshold type cannot be
 * null`, or fails the whole compute job for drift and meaning rules without
 * their parameters. The catalog lists what each type needs so the client can
 * refuse such a rule before any request.
 */
export interface DataQualityRuleTypeSpec {
	readonly type: string;
	readonly label: string;
	readonly category: string;
	/** Dotted field paths that must hold a non-empty value. */
	readonly required: readonly string[];
	/** Dotted field paths whose value, when present, must be one of these strings. */
	readonly enums: Readonly<Record<string, readonly string[]>>;
	/** A rule body that computes as written once COLUMN/metric names match the dataset. */
	readonly example: Readonly<Record<string, unknown>>;
	readonly notes?: string;
}

/** Plugin-defined rule types: DSS names them `custom_<plugin rule id>`; the set depends on installed plugins. */
export const DATA_QUALITY_CUSTOM_RULE_TYPE_PREFIX = "custom_";

/** Optional fields every rule type accepts, with their accepted values. */
export const DATA_QUALITY_COMMON_ENUMS: Readonly<Record<string, readonly string[]>> = {
	computeOnBuildMode: ["NO", "PARTITION", "WHOLE_DATASET", "BOTH",],
};

const DRIFT_PARAMS = {
	iqrFactor: 1.5,
	iqrFactorEnabled: true,
	softIqrFactor: 1.25,
	softIqrFactorEnabled: false,
	lookbackPeriod: 7,
	periodUnit: "DAYS",
	learningPeriod: 4,
} as const;
const DRIFT_ENUMS = { "driftParams.periodUnit": ["RUNS", "DAYS",], } as const;
const RANGE_NOTES =
	"Bounds: minimum/maximum (error) and softMinimum/softMaximum (warning), each active only when its *Enabled flag is true.";

function columnInRange(type: string, label: string, stat: string,): DataQualityRuleTypeSpec {
	return {
		type,
		label,
		category: "Column statistic",
		required: ["columns",],
		enums: {},
		example: {
			type,
			displayName: `${stat} of COLUMN in range`,
			columns: ["COLUMN",],
			minimum: 0,
			minimumEnabled: true,
		},
		notes: `columns: numeric column names. ${RANGE_NOTES}`,
	};
}

function datasetInRange(
	type: string,
	label: string,
	displayName: string,
): DataQualityRuleTypeSpec {
	return {
		type,
		label,
		category: "Dataset characteristics",
		required: [],
		enums: {},
		example: { type, displayName, minimum: 1, minimumEnabled: true, },
		notes: RANGE_NOTES,
	};
}

function columnDrift(type: string, label: string,): DataQualityRuleTypeSpec {
	return {
		type,
		label,
		category: "Change detection",
		required: ["columns", "driftParams",],
		enums: DRIFT_ENUMS,
		example: { type, displayName: label, columns: ["COLUMN",], driftParams: DRIFT_PARAMS, },
		notes:
			"driftParams is required: without it DSS fails the whole compute job. Outcome is EMPTY until learningPeriod runs have been recorded.",
	};
}

function singleDrift(type: string, label: string,): DataQualityRuleTypeSpec {
	return {
		type,
		label,
		category: "Change detection",
		required: ["driftParams",],
		enums: DRIFT_ENUMS,
		example: { type, displayName: label, driftParams: DRIFT_PARAMS, },
		notes:
			"driftParams is required: without it DSS fails the whole compute job. Outcome is EMPTY until learningPeriod runs have been recorded.",
	};
}

function columnValuesInSet(
	type: string,
	label: string,
	extra: Record<string, unknown> = {},
): DataQualityRuleTypeSpec {
	return {
		type,
		label,
		category: "Column values",
		required: ["columns", "valueSet",],
		enums: {},
		example: { type, displayName: label, columns: ["COLUMN",], valueSet: ["A", "B",], ...extra, },
		notes: "valueSet holds the accepted values; DSS ignores a `values` field on this type.",
	};
}

export const DATA_QUALITY_RULE_TYPES: readonly DataQualityRuleTypeSpec[] = [
	columnInRange("ColumnMinInRangeRule", "Column min in range", "Min",),
	columnInRange("ColumnAvgInRangeRule", "Column avg in range", "Avg",),
	columnInRange("ColumnMaxInRangeRule", "Column max in range", "Max",),
	columnInRange("ColumnSumInRangeRule", "Column sum in range", "Sum",),
	columnInRange("ColumnMedianInRangeRule", "Column median in range", "Median",),
	columnInRange("ColumnStdDevInRangeRule", "Column std dev in range", "Std dev",),
	{
		type: "ColumnNotEmptyRule",
		label: "Column values are not empty",
		category: "Column statistic",
		required: ["columns", "thresholdType",],
		enums: {
			thresholdType: ["ENTIRE_COLUMN_NOT_EMPTY", "MAX_COUNT_EMPTY", "MAX_PERCENTAGE_EMPTY",],
		},
		example: {
			type: "ColumnNotEmptyRule",
			displayName: "No empty values in COLUMN",
			columns: ["COLUMN",],
			thresholdType: "ENTIRE_COLUMN_NOT_EMPTY",
		},
		notes:
			"MAX_COUNT_EMPTY / MAX_PERCENTAGE_EMPTY compare the empty count / percentage with maximum (maximumEnabled) and softMaximum (softMaximumEnabled).",
	},
	{
		type: "ColumnEmptyRule",
		label: "Column values are empty",
		category: "Column statistic",
		required: ["columns", "thresholdType",],
		enums: { thresholdType: ["ENTIRE_COLUMN_EMPTY", "MIN_COUNT_EMPTY", "MIN_PERCENTAGE_EMPTY",], },
		example: {
			type: "ColumnEmptyRule",
			displayName: "All values of COLUMN are empty",
			columns: ["COLUMN",],
			thresholdType: "ENTIRE_COLUMN_EMPTY",
		},
		notes:
			"MIN_COUNT_EMPTY / MIN_PERCENTAGE_EMPTY compare the empty count / percentage with minimum (minimumEnabled) and softMinimum (softMinimumEnabled).",
	},
	{
		type: "ColumnUniqueValuesRule",
		label: "Column values are unique",
		category: "Column statistic",
		required: ["columns", "thresholdType",],
		enums: { thresholdType: ["ENTIRE_COLUMN", "MIN_COUNT", "MIN_PERCENTAGE",], },
		example: {
			type: "ColumnUniqueValuesRule",
			displayName: "All values of COLUMN are unique",
			columns: ["COLUMN",],
			thresholdType: "ENTIRE_COLUMN",
		},
		notes:
			"MIN_COUNT / MIN_PERCENTAGE compare the unique count / percentage with minimum (minimumEnabled) and softMinimum (softMinimumEnabled).",
	},
	{
		type: "ValuesInRangeRule",
		label: "Column values in range",
		category: "Column values",
		required: ["columns",],
		enums: {},
		example: {
			type: "ValuesInRangeRule",
			displayName: "Values of COLUMN in range",
			columns: ["COLUMN",],
			minimum: 0,
			minimumEnabled: true,
			maximum: 100,
			maximumEnabled: true,
		},
		notes: `Every value of the numeric columns must fall within the bounds. ${RANGE_NOTES}`,
	},
	columnValuesInSet("ValuesInSetRule", "Column values in set",),
	columnValuesInSet("TopValuesInSetRule", "Column top N values in set", { topN: 10, },),
	columnValuesInSet("ModeValueInSetRule", "Column most frequent value in set",),
	{
		type: "ColumnMeaningValidityRule",
		label: "Column values are valid according to meaning",
		category: "Data validity",
		required: ["columnSpecs", "thresholdType",],
		enums: { thresholdType: ["ENTIRE_COLUMN", "MIN_PERCENTAGE_VALID", "MIN_NUMBER_VALID",], },
		example: {
			type: "ColumnMeaningValidityRule",
			displayName: "All values of COLUMN are valid",
			columnSpecs: [{ column: "COLUMN", meaning: "LongMeaning", },],
			thresholdType: "ENTIRE_COLUMN",
		},
		notes:
			"columnSpecs: [{ column, meaning }], meaning a meaning id (built-in ids such as LongMeaning, DoubleMeaning, Text, or a user-defined meaning id; UI labels such as Integer are not ids) or omitted to use the column's forced meaning. Without columnSpecs DSS fails the whole compute job.",
	},
	{
		type: "numericRange",
		label: "Metric value in range",
		category: "Dataiku metrics",
		required: ["metricId",],
		enums: {},
		example: {
			type: "numericRange",
			id: "records-count-in-range",
			displayName: "Record count metric in range",
			metricId: "records:COUNT_RECORDS",
			autoComputeMetric: true,
			minimum: 1,
			minimumEnabled: true,
		},
		notes:
			`metricId: a dataset metric id (e.g. records:COUNT_RECORDS). Set a unique id: without one DSS derives it from the metric, so a second such rule on the dataset is rejected. ${RANGE_NOTES}`,
	},
	{
		type: "valueSet",
		label: "Metric values in set",
		category: "Dataiku metrics",
		required: ["metricId", "values",],
		enums: {},
		example: {
			type: "valueSet",
			id: "records-count-in-set",
			displayName: "Record count metric in set",
			metricId: "records:COUNT_RECORDS",
			autoComputeMetric: true,
			values: ["4",],
		},
		notes:
			"values: accepted metric values as strings. Set a unique id: without one DSS derives it from the metric, so a second such rule on the dataset is rejected.",
	},
	{
		type: "CompareMetricsRule",
		label: "Compare values of two metrics",
		category: "Dataiku metrics",
		required: ["metricId", "operator", "datasetBName", "metricBId",],
		enums: { operator: ["EQUALS", "NE", "LT", "LTE", "GT", "GTE",], },
		example: {
			type: "CompareMetricsRule",
			displayName: "Same record count as OTHER_DATASET",
			metricId: "records:COUNT_RECORDS",
			operator: "EQUALS",
			datasetBName: "OTHER_DATASET",
			metricBId: "records:COUNT_RECORDS",
			autoComputeMetric: true,
		},
		notes:
			"Compares metricId on this dataset with metricBId on datasetBName (this dataset or another in the project).",
	},
	datasetInRange("FileSizeInRangeRule", "File size in range", "File size",),
	datasetInRange("RecordCountInRangeRule", "Record count in range", "Record count",),
	datasetInRange("ColumnCountInRangeRule", "Column count in range", "Column count",),
	{
		type: "DatasetSchemaEqualsRule",
		label: "Dataset schema equals",
		category: "Dataset characteristics",
		required: ["expectedSchema.columns",],
		enums: {},
		example: {
			type: "DatasetSchemaEqualsRule",
			displayName: "Dataset schema is equal to expected schema",
			expectedSchema: { columns: [{ name: "COLUMN", type: "string", },], },
		},
		notes: "expectedSchema.columns: [{ name, type }] in dataset schema order.",
	},
	{
		type: "DatasetSchemaContainsRule",
		label: "Dataset schema contains",
		category: "Dataset characteristics",
		required: ["expectedSchema.columns",],
		enums: {},
		example: {
			type: "DatasetSchemaContainsRule",
			displayName: "Dataset schema contains expected schema",
			expectedSchema: { columns: [{ name: "COLUMN", type: "string", },], },
		},
		notes: "expectedSchema.columns: [{ name, type }] that must exist in the dataset schema.",
	},
	columnDrift("DriftColumnMinRule", "Column min is within its typical range",),
	columnDrift("DriftColumnAvgRule", "Column avg is within its typical range",),
	columnDrift("DriftColumnMaxRule", "Column max is within its typical range",),
	columnDrift("DriftColumnSumRule", "Column sum is within its typical range",),
	columnDrift("DriftColumnMedianRule", "Column median is within its typical range",),
	columnDrift("DriftColumnStdDevRule", "Column std dev is within its typical range",),
	columnDrift("DriftColumnEmptyValueCountRule", "Column empty value is within its typical range",),
	columnDrift("DriftColumnUniqueValueCountRule", "Column unique value is within its typical range",),
	{
		...singleDrift("DriftMetricRule", "Metric value is within its typical range",),
		required: ["metricId", "driftParams",],
		example: {
			type: "DriftMetricRule",
			displayName: "Record count metric is within its typical range",
			metricId: "records:COUNT_RECORDS",
			autoComputeMetric: true,
			driftParams: DRIFT_PARAMS,
		},
	},
	singleDrift("DriftRecordCountRule", "Record count is within its typical range",),
	singleDrift("DriftColumnCountRule", "Column count is within its typical range",),
	{
		type: "python",
		label: "Python code",
		category: "Custom",
		required: ["code",],
		enums: { "envSelection.envMode": ["USE_BUILTIN_MODE", "INHERIT", "EXPLICIT_ENV",], },
		example: {
			type: "python",
			id: "custom-python-rule",
			displayName: "Python code",
			code: "def process(last_values, dataset, partition_id):\n    return 'OK', 'checked'\n",
			envSelection: { envMode: "USE_BUILTIN_MODE", },
		},
		notes:
			"code defines process(last_values, dataset, partition_id) returning (outcome, message), outcome one of OK, WARNING, ERROR, EMPTY. Set a unique id: without one DSS gives every Python rule the same id.",
	},
	{
		type: "external",
		label: "External rule",
		category: "Custom",
		required: [],
		enums: {},
		example: { type: "external", id: "external-rule", displayName: "External rule", },
		notes: "Outcome is pushed by an external process; DSS does not compute it.",
	},
];

const SPECS_BY_TYPE: ReadonlyMap<string, DataQualityRuleTypeSpec> = new Map(
	DATA_QUALITY_RULE_TYPES.map((spec,) => [spec.type, spec,],),
);

/** Every accepted value of each enum field across all rule types (for patches without a type). */
const ALL_ENUM_VALUES: ReadonlyMap<string, readonly string[]> = (() => {
	const merged = new Map<string, Set<string>>();
	for (const enums of [
		DATA_QUALITY_COMMON_ENUMS,
		...DATA_QUALITY_RULE_TYPES.map((spec,) => spec.enums,),
	]) {
		for (const [field, values,] of Object.entries(enums,)) {
			const set = merged.get(field,) ?? new Set<string>();
			for (const value of values) set.add(value,);
			merged.set(field, set,);
		}
	}
	return new Map([...merged,].map(([field, values,],) => [field, [...values,],],),);
})();

export function dataQualityRuleTypeSpec(type: string,): DataQualityRuleTypeSpec | undefined {
	return SPECS_BY_TYPE.get(type,);
}

const RULE_TYPES_HINT =
	"Run `dss data-quality list-rule-types` for every type with its required fields and an example.";

function ruleTypeHint(type: string,): string {
	return `Run \`dss data-quality list-rule-types --type ${type}\` for its required fields and an example.`;
}

function words(name: string,): Set<string> {
	return new Set(
		name.replace(/([a-z])([A-Z])/g, "$1 $2",).toLowerCase().split(/[^a-z0-9]+/,).filter(Boolean,),
	);
}

/** Known types sharing most CamelCase words with `type` (catches reordered or extra words). */
function similarTypes(type: string,): string[] {
	const exact = DATA_QUALITY_RULE_TYPES.find((spec,) =>
		spec.type.toLowerCase() === type.toLowerCase(),
	);
	if (exact) return [exact.type,];
	const wanted = words(type,);
	return DATA_QUALITY_RULE_TYPES
		.map((spec,) => {
			const candidate = words(spec.type,);
			const shared = [...wanted,].filter((word,) => candidate.has(word,),).length;
			return { type: spec.type, score: shared / new Set([...wanted, ...candidate,],).size, };
		},)
		.filter((entry,) => entry.score > 0.5,)
		.sort((a, b,) => b.score - a.score,)
		.slice(0, 3,)
		.map((entry,) => entry.type,);
}

function fieldValue(rule: Record<string, unknown>, path: string,): unknown {
	let value: unknown = rule;
	for (const key of path.split(".",)) {
		if (!value || typeof value !== "object" || Array.isArray(value,)) return undefined;
		value = (value as Record<string, unknown>)[key];
	}
	return value;
}

function isPresent(value: unknown,): boolean {
	if (value === undefined || value === null) return false;
	if (typeof value === "string") return value.trim().length > 0;
	if (Array.isArray(value,)) return value.length > 0;
	return true;
}

function invalid(
	message: string,
	code: "invalid_enum" | "validation_failed",
	hint: string,
	details: Record<string, unknown>,
): never {
	throw new ClientValidationError(message, code, hint, details,);
}

function requireKnownType(rule: Record<string, unknown>,): DataQualityRuleTypeSpec | undefined {
	const type = rule.type;
	if (typeof type !== "string" || type.trim().length === 0) {
		invalid(
			'Data quality rule JSON needs a string "type".',
			"validation_failed",
			RULE_TYPES_HINT,
			{ field: "type", },
		);
	}
	if (type.startsWith(DATA_QUALITY_CUSTOM_RULE_TYPE_PREFIX,)) return undefined;
	const spec = SPECS_BY_TYPE.get(type,);
	if (spec) return spec;
	const similar = similarTypes(type,);
	invalid(
		`Unknown data quality rule type "${type}".${
			similar.length > 0 ? ` Did you mean ${similar.map((name,) => `"${name}"`,).join(" or ",)}?` : ""
		} Valid types: ${
			DATA_QUALITY_RULE_TYPES.map((entry,) => entry.type,).join(", ",)
		}, or ${DATA_QUALITY_CUSTOM_RULE_TYPE_PREFIX}<id> for a plugin rule.`,
		"invalid_enum",
		RULE_TYPES_HINT,
		{
			field: "type",
			value: type,
			...(similar.length > 0 ? { suggestions: similar, } : {}),
			allowed: DATA_QUALITY_RULE_TYPES.map((entry,) => entry.type,),
		},
	);
}

function checkEnums(
	rule: Record<string, unknown>,
	enums: Iterable<readonly [string, readonly string[],]>,
	type: string | undefined,
): void {
	for (const [field, allowed,] of enums) {
		const value = fieldValue(rule, field,);
		if (value === undefined || value === null) continue;
		if (typeof value === "string" && allowed.includes(value,)) continue;
		invalid(
			`Invalid ${field} ${JSON.stringify(value,)}${type ? ` for ${type}` : ""}: expected one of ${
				allowed.join(", ",)
			}. DSS silently drops an unknown value.`,
			"invalid_enum",
			type ? ruleTypeHint(type,) : RULE_TYPES_HINT,
			{ field, value, allowed, ...(type ? { type, } : {}), },
		);
	}
}

function checkRequired(rule: Record<string, unknown>, spec: DataQualityRuleTypeSpec,): void {
	const missing = spec.required.filter((field,) => !isPresent(fieldValue(rule, field,),),);
	if (missing.length === 0) return;
	const allowed = Object.fromEntries(
		missing.filter((field,) => spec.enums[field] !== undefined,).map((
			field,
		) => [field, spec.enums[field],],),
	);
	const renamed = missing.includes("valueSet",) && isPresent(rule.values,)
		? " DSS ignores `values` on this type; put the accepted values in valueSet."
		: "";
	invalid(
		`${spec.type} needs ${missing.join(", ",)}${
			Object.entries(allowed,).map(([field, values,],) => ` (${field}: one of ${values.join(", ",)})`,)
				.join("",)
		}.${renamed} Without ${
			missing.length === 1 ? "it" : "them"
		} DSS stores the rule but compute fails.`,
		"validation_failed",
		ruleTypeHint(spec.type,),
		{
			type: spec.type,
			missing,
			...(Object.keys(allowed,).length > 0 ? { allowed, } : {}),
			example: spec.example,
		},
	);
}

function checkShape(rule: Record<string, unknown>, spec: DataQualityRuleTypeSpec,): void {
	if (spec.type === "ColumnMeaningValidityRule" && Array.isArray(rule.columnSpecs,)) {
		rule.columnSpecs.forEach((entry, index,) => {
			const column = entry && typeof entry === "object"
				? (entry as Record<string, unknown>).column
				: undefined;
			if (typeof column !== "string" || column.trim().length === 0) {
				invalid(
					`ColumnMeaningValidityRule columnSpecs[${index}] needs a column name.`,
					"validation_failed",
					ruleTypeHint(spec.type,),
					{ type: spec.type, field: `columnSpecs[${index}].column`, },
				);
			}
		},);
	}
	if (
		spec.type === "python" && fieldValue(rule, "envSelection.envMode",) === "EXPLICIT_ENV"
		&& !isPresent(fieldValue(rule, "envSelection.envName",),)
	) {
		invalid(
			"python rule envSelection.envMode EXPLICIT_ENV needs envSelection.envName (a Python code env name).",
			"validation_failed",
			ruleTypeHint(spec.type,),
			{ type: spec.type, field: "envSelection.envName", },
		);
	}
	const topN = rule.topN;
	if (spec.type === "TopValuesInSetRule" && topN !== undefined && topN !== null) {
		if (typeof topN !== "number" || !Number.isInteger(topN,) || topN < 1 || topN > 99) {
			invalid(
				`TopValuesInSetRule topN must be an integer from 1 to 99, got ${JSON.stringify(topN,)}.`,
				"validation_failed",
				ruleTypeHint(spec.type,),
				{ type: spec.type, field: "topN", value: topN, },
			);
		}
	}
}

/**
 * Refuse a data quality rule DSS would store in a state that cannot compute:
 * an unknown `type`, a missing required field, or an enum value DSS would
 * silently drop. `custom_*` plugin types are accepted with only the common checks.
 */
export function validateDataQualityRule(rule: Record<string, unknown>,): void {
	const spec = requireKnownType(rule,);
	checkEnums(rule, Object.entries(DATA_QUALITY_COMMON_ENUMS,), spec?.type,);
	if (!spec) return;
	checkEnums(rule, Object.entries(spec.enums,), spec.type,);
	checkRequired(rule, spec,);
	checkShape(rule, spec,);
}

/**
 * Check a partial rule update without the stored rule: a `type` it sets must
 * be known and its enum fields valid for that type; without a type, each enum
 * field must hold a value some rule type accepts. Required fields are checked
 * on the merged rule (see {@link validateDataQualityRule}).
 */
export function validateDataQualityRulePatch(patch: Record<string, unknown>,): void {
	if (patch.type !== undefined) {
		const spec = requireKnownType(patch,);
		checkEnums(patch, Object.entries(DATA_QUALITY_COMMON_ENUMS,), spec?.type,);
		if (spec) {
			checkEnums(patch, Object.entries(spec.enums,), spec.type,);
			checkShape(patch, spec,);
		}
		return;
	}
	checkEnums(patch, ALL_ENUM_VALUES, undefined,);
}
