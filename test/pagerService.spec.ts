import { PagerService } from "../src/domain/pagerService";
import {
  Clock,
  EscalationPolicyPort,
  IdGenerator,
  NotificationPort,
  OptimisticConcurrencyError,
  PersistencePort,
  TimerPort,
} from "../src/domain/ports";
import {
  EscalationPolicy,
  MonitoredServiceAggregate,
  Target,
} from "../src/domain/types";

const policy: EscalationPolicy = {
  serviceId: "svc-1",
  levels: [
    {
      targets: [
        { type: "email", address: "l1@x" },
        { type: "sms", address: "+1000" },
      ],
    },
    {
      targets: [
        { type: "email", address: "l2@x" },
        { type: "sms", address: "+2000" },
      ],
    },
  ],
};

class StubEP implements EscalationPolicyPort {
  getPolicy = async () => policy;
}
class StubClock implements Clock {
  now() {
    return 1_000_000;
  }
}
class StubIds implements IdGenerator {
  newIncidentId() {
    return "inc-1";
  }
}

class SpyNotify implements NotificationPort {
  sent: { t: Target; msg: string }[] = [];
  async notify(t: Target, msg: string) {
    this.sent.push({ t, msg });
  }
}

class SpyTimer implements TimerPort {
  timers: any[] = [];
  async setAckTimeout(input: any) {
    this.timers.push(input);
  }
}

class InMemStore implements PersistencePort {
  // note: store raw JS objects to keep it simple here
  map = new Map<string, any>();

  async load(serviceId: string) {
    const raw = this.map.get(serviceId);
    if (!raw) return null;

    // deep clone to avoid external mutation
    const clone = JSON.parse(JSON.stringify(raw));

    // <-- Rehydrate the Set
    if (clone.incident) {
      const arr = clone.incident.notifiedTargetKeys ?? [];
      clone.incident.notifiedTargetKeys = new Set(arr);
    }

    return clone as MonitoredServiceAggregate;
  }

  async save(agg: MonitoredServiceAggregate, expected: number) {
    const current = this.map.get(agg.serviceId);
    const version = current?.version ?? 0;
    if (version !== expected)
      throw new OptimisticConcurrencyError("version mismatch");

    // bump version on the object we persist
    const toStore: any = {
      ...agg,
      version: version + 1,
      incident: agg.incident
        ? {
            ...agg.incident,
            // store as array; we'll rehydrate in load()
            notifiedTargetKeys: Array.from(
              agg.incident.notifiedTargetKeys ?? []
            ),
          }
        : undefined,
    };

    this.map.set(agg.serviceId, toStore);
  }
}

const make = () => {
  const ep = new StubEP();
  const clock = new StubClock();
  const ids = new StubIds();
  const notify = new SpyNotify();
  const timer = new SpyTimer();
  const store = new InMemStore();
  // pre-create empty row to start version=0
  store.map.set("svc-1", { serviceId: "svc-1", health: "Healthy", version: 0 });

  const svc = new PagerService(ep, notify, timer, store, clock, ids);
  return { svc, notify, timer, store };
};

describe("PagerService", () => {
  test("1) Healthy -> Alert: becomes Unhealthy, notifies level 1, sets timer", async () => {
    const { svc, notify, timer, store } = make();
    await svc.onAlert({ alertId: "a1", serviceId: "svc-1", message: "Down" });

    expect(store.map.get("svc-1")!.health).toBe("Unhealthy");
    expect(notify.sent.map((s) => s.t.address)).toEqual(["l1@x", "+1000"]);
    expect(timer.timers).toHaveLength(1);
    expect(timer.timers[0].levelIndex).toBe(0);
  });

  test("2) Unhealthy + no ack + not last level -> timeout escalates and sets new timer", async () => {
    const { svc, notify, timer } = make();
    await svc.onAlert({ alertId: "a1", serviceId: "svc-1", message: "Down" });
    await svc.onAckTimeout({
      serviceId: "svc-1",
      incidentId: "inc-1",
      levelIndex: 0,
    });

    // adds level-2 notifications
    expect(notify.sent.map((s) => s.t.address)).toEqual([
      "l1@x",
      "+1000",
      "l2@x",
      "+2000",
    ]);
    expect(timer.timers).toHaveLength(2);
    expect(timer.timers[1].levelIndex).toBe(1);
  });

  test("3) Unhealthy -> Ack -> Timeout arrives: no notifications, no new timer", async () => {
    const { svc, notify, timer } = make();
    await svc.onAlert({ alertId: "a1", serviceId: "svc-1", message: "Down" });
    await svc.onAck({ serviceId: "svc-1" });
    await svc.onAckTimeout({
      serviceId: "svc-1",
      incidentId: "inc-1",
      levelIndex: 0,
    });

    expect(notify.sent.map((s) => s.t.address)).toEqual(["l1@x", "+1000"]); // only first level from initial alert
    expect(timer.timers).toHaveLength(1);
  });

  test("4) Unhealthy -> Alert again: do nothing", async () => {
    const { svc, notify } = make();
    await svc.onAlert({ alertId: "a1", serviceId: "svc-1", message: "Down" });
    await svc.onAlert({
      alertId: "a2",
      serviceId: "svc-1",
      message: "Still down",
    });

    expect(notify.sent.map((s) => s.t.address)).toEqual(["l1@x", "+1000"]);
  });

  test("5) Unhealthy -> Healthy -> later Timeout: mark Healthy and ignore timeout", async () => {
    const { svc, notify, timer, store } = make();
    await svc.onAlert({ alertId: "a1", serviceId: "svc-1", message: "Down" });
    await svc.onHealthy({ serviceId: "svc-1" });
    await svc.onAckTimeout({
      serviceId: "svc-1",
      incidentId: "inc-1",
      levelIndex: 0,
    });

    expect(store.map.get("svc-1")!.health).toBe("Healthy");
    expect(notify.sent.map((s) => s.t.address)).toEqual(["l1@x", "+1000"]);
    expect(timer.timers).toHaveLength(1);
  });

  test("Concurrency: two alerts at once -> only one set of notifications", async () => {
    const { svc, notify } = make();

    // Fire two "simultaneous" alerts; second save will hit OptimisticConcurrencyError and be swallowed.
    await Promise.all([
      svc.onAlert({ alertId: "a1", serviceId: "svc-1", message: "Down" }),
      svc.onAlert({ alertId: "a2", serviceId: "svc-1", message: "Down" }),
    ]);

    expect(notify.sent.map((s) => s.t.address)).toEqual(["l1@x", "+1000"]); // exactly once
  });
});
