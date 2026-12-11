
import http from "k6/http";
import { check } from "k6";
import exec from "k6/execution";
import { Counter, Rate, Trend } from "k6/metrics";

const BASE_URL = __ENV.BASE_URL || "http://localhost:8000";
const RUN_ID = __ENV.RUN_ID || `loadtest-${Date.now()}`;
const PROFILE = __ENV.PROFILE || "smoke";

// Error tracking
const apiErrors = new Rate("notification_errors");

// Stage-specific latency metrics
const latency100 = new Trend("api_latency_100", true);
const latency500 = new Trend("api_latency_500", true);
const latency1000 = new Trend("api_latency_1000", true);

// Stage-specific successful requests
const accepted100 = new Counter("accepted_100");
const accepted500 = new Counter("accepted_500");
const accepted1000 = new Counter("accepted_1000");

// Stage-specific attempted requests
const attempted100 = new Counter("attempted_100");
const attempted500 = new Counter("attempted_500");
const attempted1000 = new Counter("attempted_1000");

// Overall acceptance count
const totalAccepted = new Counter("notifications_accepted");

// Timing metrics
const lastRequestCompleted = new Trend(
    "request_completed_epoch_ms"
);

const workloadStarted = new Trend(
    "workload_started_epoch_ms"
);

// Full benchmark configuration
const fullScenario = {
    executor: "ramping-arrival-rate",
    startRate: 100,
    timeUnit: "1s",

    preAllocatedVUs: 100,
    maxVUs: 500,

    stages: [
        { duration: "60s", target: 100 },
        { duration: "12s", target: 500 },
        { duration: "60s", target: 500 },
        { duration: "12s", target: 1000 },
        { duration: "60s", target: 1000 },
        { duration: "12s", target: 0 },
    ],

    gracefulStop: "30s",
};

// Small workload for verification
const smokeScenario = {
    executor: "constant-arrival-rate",

    rate: Number(__ENV.LOADTEST_RATE || 20),

    timeUnit: "1s",

    duration: __ENV.LOADTEST_DURATION || "15s",

    preAllocatedVUs: 50,
    maxVUs: 500,

    gracefulStop: "30s",
};

export const options = {
    scenarios: {
        notifications:
            PROFILE === "full"
                ? fullScenario
                : smokeScenario,
    },

    summaryTrendStats: [
        "avg",
        "min",
        "med",
        "p(90)",
        "p(95)",
        "p(99)",
        "max",
    ],

    thresholds: {
        notification_errors: ["rate<0.01"],
        http_req_failed: ["rate<0.01"],
        dropped_iterations: ["count==0"],
    },
};

// Identify the current workload stage
function getStage() {
    if (PROFILE !== "full") {
        return "smoke";
    }

    const elapsed =
        (Date.now() - exec.scenario.startTime) / 1000;

    if (elapsed < 60) return "100";
    if (elapsed < 72) return "ramp";
    if (elapsed < 132) return "500";
    if (elapsed < 144) return "ramp";
    if (elapsed < 204) return "1000";

    return "ramp";
}

// Record metrics for each steady-rate stage
function recordStageMetrics(stage, success, duration) {
    switch (stage) {
        case "100":
            attempted100.add(1);
            accepted100.add(success ? 1 : 0);
            latency100.add(duration);
            break;

        case "500":
            attempted500.add(1);
            accepted500.add(success ? 1 : 0);
            latency500.add(duration);
            break;

        case "1000":
            attempted1000.add(1);
            accepted1000.add(success ? 1 : 0);
            latency1000.add(duration);
            break;
    }
}

// Main workload
export default function () {
    const iteration = exec.scenario.iterationInTest;

    // Record scenario start time for stage alignment
    if (iteration === 0) {
        workloadStarted.add(exec.scenario.startTime);
    }

    const idempotencyKey = `${RUN_ID}-${iteration}`;

    const payload = JSON.stringify({
        user_id: `loadtest-user-${iteration}`,
        channel: "email",
        priority: "normal",

        payload: {
            to: `user${iteration}@example.com`,
            subject: "Herald Load Test",
            body: `Notification ${iteration}`,
        },
    });

    // Identify stage before sending the request
    const stage = getStage();

    const response = http.post(
        `${BASE_URL}/v1/notifications`,
        payload,
        {
            headers: {
                "Content-Type": "application/json",
                "X-Client-Id": RUN_ID,
                "Idempotency-Key": idempotencyKey,
            },

            tags: {
                stage: stage,
                endpoint: "create_notification",
            },

            timeout: "30s",
        }
    );

    // Record HTTP request completion time
    lastRequestCompleted.add(Date.now());

    // Validate API response
    const success = check(response, {
        "notification accepted": (r) =>
            r.status === 202,

        "response contains notification id": (r) => {
            try {
                return Boolean(r.json("id"));
            } catch {
                return false;
            }
        },
    });

    // Record overall metrics
    apiErrors.add(!success, { stage: stage });
    totalAccepted.add(success ? 1 : 0);

    // Record stage-specific metrics
    recordStageMetrics(
        stage,
        success,
        response.timings.duration
    );
}

// Save raw benchmark evidence
export function handleSummary(data) {
    return {
        [`loadtest/results/${RUN_ID}-summary.json`]:
            JSON.stringify(data, null, 2),

        stdout:
            JSON.stringify(data.metrics, null, 2) + "\n",
    };
}
