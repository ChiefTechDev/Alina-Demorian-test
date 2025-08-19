import { EscalationPolicy, MonitoredServiceAggregate, Target } from "./types";

export interface EscalationPolicyPort {
  getPolicy(serviceId: string): Promise<EscalationPolicy>;
}

export interface NotificationPort {
  notify(target: Target, message: string): Promise<void>;
}

export interface TimerPort {
  setAckTimeout(input: {
    incidentId: string;
    serviceId: string;
    levelIndex: number;
    dueAt: number;
  }): Promise<void>;
}

export class OptimisticConcurrencyError extends Error {}

export interface PersistencePort {
  load(serviceId: string): Promise<MonitoredServiceAggregate | null>;
  save(agg: MonitoredServiceAggregate, expectedVersion: number): Promise<void>; // throws OptimisticConcurrencyError
}

export interface Clock {
  now(): number;
}
export interface IdGenerator {
  newIncidentId(): string;
}
