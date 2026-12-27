package io.fuseflow.contracts.model;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.json.Json;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Task queue worker versioning rules. The same rules are used by matching for routing and by
 * history to assign build IDs to workflow tasks.
 */
public record WorkerVersioningRules(
        Mode mode,
        List<AssignmentRule> assignmentRules,
        List<RampRule> rampRules,
        List<RedirectRule> redirectRules) {

    public enum Mode {
        NONE,
        PINNED,
        AUTO_UPGRADE
    }

    public record AssignmentRule(String ruleId, String buildId) {
    }

    public record RampRule(String buildId, int percentage) {
    }

    public record RedirectRule(String ruleId, String fromBuildId, String toBuildId) {
    }

    public WorkerVersioningRules {
        mode = mode == null ? Mode.NONE : mode;
        assignmentRules = assignmentRules == null ? List.of() : List.copyOf(assignmentRules);
        rampRules = rampRules == null ? List.of() : List.copyOf(rampRules);
        redirectRules = redirectRules == null ? List.of() : List.copyOf(redirectRules);
    }

    public static WorkerVersioningRules none() {
        return new WorkerVersioningRules(Mode.NONE, List.of(), List.of(), List.of());
    }

    public static WorkerVersioningRules parse(String json) {
        if (json == null || json.isBlank()) {
            return none();
        }
        return fromMap(Json.readMap(json));
    }

    public static WorkerVersioningRules fromMap(Map<String, Object> input) {
        if (input == null || input.isEmpty()) {
            return none();
        }
        Map<String, Object> body = input;
        Object nested = first(input, "versioning", "versioningRules", "versioning_rules");
        if (nested instanceof Map<?, ?> map) {
            Map<String, Object> unwrapped = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (entry.getKey() != null) {
                    unwrapped.put(String.valueOf(entry.getKey()), entry.getValue());
                }
            }
            body = unwrapped;
        }
        Mode mode = parseMode(Json.string(body, "mode"));
        if (mode == null) {
            mode = parseMode(firstString(body, "versioningMode", "versioning_mode"));
        }
        if (mode == null) {
            throw invalid("Unsupported versioning mode; use NONE, PINNED, or AUTO_UPGRADE");
        }
        List<AssignmentRule> assignments = new ArrayList<>();
        Object assignmentValue =
                first(body, "assignmentRules", "assignment_rules", "assignments", "assignment");
        if (assignmentValue != null && !(assignmentValue instanceof List<?>)) {
            throw invalid("assignmentRules must be a list");
        }
        if (assignmentValue instanceof List<?> list) {
            int index = 0;
            for (Object item : list) {
                Map<String, Object> map = asMap(item, "assignmentRules[" + index + "]");
                String ruleId = Json.string(map, "ruleId");
                if (ruleId == null || ruleId.isBlank()) {
                    ruleId = Json.string(map, "rule_id");
                }
                if (ruleId == null || ruleId.isBlank()) {
                    ruleId = "assignment-" + index;
                }
                String buildId = firstString(map, "buildId", "build_id");
                requireBuildId(buildId, "assignment buildId");
                assignments.add(new AssignmentRule(ruleId, buildId));
                index++;
            }
        }
        List<RampRule> ramps = new ArrayList<>();
        Object rampValue = first(body, "rampRules", "ramp_rules", "ramp");
        if (rampValue != null && !(rampValue instanceof List<?>)) {
            throw invalid("rampRules must be a list");
        }
        if (rampValue instanceof List<?> list) {
            int index = 0;
            for (Object item : list) {
                Map<String, Object> map = asMap(item, "rampRules[" + index + "]");
                String buildId = firstString(map, "buildId", "build_id");
                requireBuildId(buildId, "ramp buildId");
                Object percentageValue = first(map, "percentage", "percent", "weight");
                int percentage = percentage(percentageValue, "rampRules[" + index + "]");
                ramps.add(new RampRule(buildId, percentage));
                index++;
            }
        }
        int total = 0;
        for (RampRule rule : ramps) {
            total += rule.percentage();
        }
        if (total > 100) {
            throw invalid("rampRules percentages must sum to at most 100");
        }
        List<RedirectRule> redirects = new ArrayList<>();
        Object redirectValue = first(body, "redirectRules", "redirect_rules", "redirect");
        if (redirectValue != null && !(redirectValue instanceof List<?>)) {
            throw invalid("redirectRules must be a list");
        }
        if (redirectValue instanceof List<?> list) {
            int index = 0;
            for (Object item : list) {
                Map<String, Object> map = asMap(item, "redirectRules[" + index + "]");
                String ruleId = Json.string(map, "ruleId");
                if (ruleId == null || ruleId.isBlank()) {
                    ruleId = Json.string(map, "rule_id");
                }
                if (ruleId == null || ruleId.isBlank()) {
                    ruleId = "redirect-" + index;
                }
                String fromBuildId = firstString(map, "fromBuildId", "from_build_id");
                String toBuildId = firstString(map, "toBuildId", "to_build_id");
                requireBuildId(fromBuildId, "redirect fromBuildId");
                requireBuildId(toBuildId, "redirect toBuildId");
                if (fromBuildId.equals(toBuildId)) {
                    throw invalid("redirect fromBuildId and toBuildId must differ");
                }
                redirects.add(new RedirectRule(ruleId, fromBuildId, toBuildId));
                index++;
            }
        }
        return new WorkerVersioningRules(mode, assignments, ramps, redirects);
    }

    public Map<String, Object> toMap() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("mode", mode.name());
        List<Map<String, Object>> assignments = new ArrayList<>();
        for (AssignmentRule rule : assignmentRules) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("ruleId", rule.ruleId());
            item.put("buildId", rule.buildId());
            assignments.add(item);
        }
        result.put("assignmentRules", assignments);
        List<Map<String, Object>> ramps = new ArrayList<>();
        for (RampRule rule : rampRules) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("buildId", rule.buildId());
            item.put("percentage", rule.percentage());
            ramps.add(item);
        }
        result.put("rampRules", ramps);
        List<Map<String, Object>> redirects = new ArrayList<>();
        for (RedirectRule rule : redirectRules) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("ruleId", rule.ruleId());
            item.put("fromBuildId", rule.fromBuildId());
            item.put("toBuildId", rule.toBuildId());
            redirects.add(item);
        }
        result.put("redirectRules", redirects);
        return result;
    }

    public String toJson() {
        return Json.write(toMap());
    }

    public boolean enabled() {
        return mode != Mode.NONE;
    }

    /**
     * Selects the build ID for the next workflow task. Returns the current build ID when the mode
     * is NONE or when no rule applies.
     */
    public String resolveBuildId(String workflowId, String currentBuildId) {
        if (!enabled()) {
            return currentBuildId;
        }
        String current = blankToNull(currentBuildId);
        if (current != null) {
            for (RedirectRule redirect : redirectRules) {
                if (redirect.fromBuildId().equals(current)) {
                    return redirect.toBuildId();
                }
            }
            if (mode == Mode.AUTO_UPGRADE && !assignmentRules.isEmpty()) {
                return assignmentRules.get(0).buildId();
            }
            return current;
        }
        if (!rampRules.isEmpty()) {
            int bucket = Math.floorMod(workflowId.hashCode(), 100);
            int cumulative = 0;
            for (RampRule ramp : rampRules) {
                cumulative += ramp.percentage();
                if (bucket < cumulative) {
                    return ramp.buildId();
                }
            }
        }
        if (!assignmentRules.isEmpty()) {
            return assignmentRules.get(0).buildId();
        }
        return null;
    }

    private static Mode parseMode(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Mode.valueOf(value.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static Object first(Map<String, Object> map, String... keys) {
        for (String key : keys) {
            if (map.containsKey(key) && map.get(key) != null) {
                return map.get(key);
            }
        }
        return null;
    }

    private static String firstString(Map<String, Object> map, String... keys) {
        Object value = first(map, keys);
        return value == null ? null : String.valueOf(value).trim();
    }

    private static Map<String, Object> asMap(Object value, String field) {
        if (value instanceof Map<?, ?> raw) {
            Map<String, Object> map = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : raw.entrySet()) {
                if (entry.getKey() != null) {
                    map.put(String.valueOf(entry.getKey()), entry.getValue());
                }
            }
            return map;
        }
        throw invalid(field + " must be an object");
    }

    private static int percentage(Object value, String field) {
        if (value == null) {
            throw invalid(field + ".percentage is required");
        }
        if (value instanceof Number number) {
            double percent = number.doubleValue();
            if (percent != Math.rint(percent) || percent < 0 || percent > 100) {
                throw invalid(field + ".percentage must be an integer from 0 to 100");
            }
            return (int) percent;
        }
        try {
            int percent = Integer.parseInt(String.valueOf(value).trim());
            if (percent < 0 || percent > 100) {
                throw invalid(field + ".percentage must be an integer from 0 to 100");
            }
            return percent;
        } catch (NumberFormatException e) {
            throw invalid(field + ".percentage must be an integer from 0 to 100");
        }
    }

    private static void requireBuildId(String buildId, String field) {
        if (buildId == null || buildId.isBlank()) {
            throw invalid(field + " must not be blank");
        }
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static HistoryException invalid(String message) {
        return new HistoryException(Code.INVALID_ARGUMENT, message);
    }
}
