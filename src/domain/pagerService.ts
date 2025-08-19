import {
  Clock,
  EscalationPolicyPort,
  IdGenerator,
  NotificationPort,
  OptimisticConcurrencyError,
  PersistencePort,
  TimerPort,
} from "./ports";
import {
  EscalationPolicy,
  MonitoredServiceAggregate,
  targetKey,
  Target,
} from "./types";

const ACK_MS = 15 * 60 * 1000;

export class PagerService {
  constructor(
    private readonly ep: EscalationPolicyPort,
    private readonly notifyPort: NotificationPort,
    private readonly timer: TimerPort,
    private readonly store: PersistencePort,
    private readonly clock: Clock,
    private readonly ids: IdGenerator
  ) {}

  /** Alert arrives from Alerting Service */
  async onAlert(input: {
    alertId: string;
    serviceId: string;
    message: string;
  }): Promise<void> {
    let agg = await this.ensureAggregate(input.serviceId);
    const expected = agg.version;

    // If already Unhealthy (incident exists), do nothing
    if (agg.health === "Unhealthy" && agg.incident) return;

    // Create new incident
    const incidentId = this.ids.newIncidentId();
    agg.health = "Unhealthy";
    agg.incident = {
      incidentId,
      message: input.message,
      createdAt: this.clock.now(),
      currentLevelIndex: 0,
      acknowledged: false,
      notifiedTargetKeys: new Set<string>(),
    };

    // --- persist FIRST (wins the race) ---
    try {
      await this.store.save(agg, expected);
    } catch (e) {
      if (e instanceof OptimisticConcurrencyError) {
        // another worker already created the incident; do nothing (no duplicate notifications)
        return;
      }
      throw e;
    }

    // --- side effects AFTER a successful save ---
    const policy = await this.ep.getPolicy(input.serviceId);
    await this.notifyLevel(agg, policy, 0);
    await this.scheduleAck(agg);

    // (Optional) If you want to persist notifiedTargetKeys, you'd need another save with a fresh
    // expectedVersion, or re-load to get the new version. For this exercise it's not required.
  }
  /** Any target acknowledges */
  async onAck(input: { serviceId: string }): Promise<void> {
    const agg = await this.ensureAggregate(input.serviceId);
    if (
      agg.health === "Unhealthy" &&
      agg.incident &&
      !agg.incident.acknowledged
    ) {
      const expected = agg.version;
      agg.incident.acknowledged = true;
      await this.store.save(agg, expected);
    }
  }

  /** Service declared healthy from console */
  async onHealthy(input: { serviceId: string }): Promise<void> {
    const agg = await this.ensureAggregate(input.serviceId);
    if (agg.health === "Unhealthy" || agg.incident) {
      const expected = agg.version;
      agg.health = "Healthy";
      agg.incident = undefined;
      await this.store.save(agg, expected);
    }
  }

  /** External 15-min timer fired */
  async onAckTimeout(input: {
    serviceId: string;
    incidentId: string;
    levelIndex: number;
  }): Promise<void> {
    const agg = await this.ensureAggregate(input.serviceId);

    // Ignore stale or irrelevant timers
    if (agg.health !== "Unhealthy" || !agg.incident) return;
    if (agg.incident.acknowledged) return;
    if (agg.incident.incidentId !== input.incidentId) return;
    if (agg.incident.currentLevelIndex !== input.levelIndex) return;

    const policy = await this.ep.getPolicy(input.serviceId);
    const nextLevel = agg.incident.currentLevelIndex + 1;
    if (nextLevel >= policy.levels.length) {
      // last level already notified; nothing more to do
      return;
    }

    const expected = agg.version;
    // Move to next level, notify, and schedule next timer
    agg.incident.currentLevelIndex = nextLevel;
    await this.notifyLevel(agg, policy, nextLevel);
    await this.scheduleAck(agg);

    await this.store.save(agg, expected);
  }

  // ---- helpers ----
  private async ensureAggregate(
    serviceId: string
  ): Promise<MonitoredServiceAggregate> {
    const loaded = await this.store.load(serviceId);
    if (loaded) return loaded;
    // brand new service defaults to Healthy
    return { serviceId, health: "Healthy", version: 0 };
  }

  private async notifyLevel(
    agg: MonitoredServiceAggregate,
    policy: EscalationPolicy,
    levelIndex: number
  ) {
    const level = policy.levels[levelIndex];
    const message = `[${agg.serviceId}] ${agg.incident?.message ?? ""}`.trim();

    // de-dup per incident
    for (const t of level.targets) {
      const key = targetKey(t);
      if (agg.incident && !agg.incident.notifiedTargetKeys.has(key)) {
        await this.notifyPort.notify(t, message);
        agg.incident.notifiedTargetKeys.add(key);
      }
    }
  }

  private async scheduleAck(agg: MonitoredServiceAggregate) {
    if (!agg.incident) return;
    await this.timer.setAckTimeout({
      incidentId: agg.incident.incidentId,
      serviceId: agg.serviceId,
      levelIndex: agg.incident.currentLevelIndex,
      dueAt: this.clock.now() + ACK_MS,
    });
  }
}
