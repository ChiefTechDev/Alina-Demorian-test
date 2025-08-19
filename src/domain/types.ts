export type Target = { type: "email" | "sms"; address: string }; // email addr or phone
export type Level = { targets: Target[] };
export type EscalationPolicy = { serviceId: string; levels: Level[] };

export type Health = "Healthy" | "Unhealthy";

export interface Incident {
  incidentId: string;
  message: string;
  createdAt: number;
  currentLevelIndex: number; // 0-based
  acknowledged: boolean;
  notifiedTargetKeys: Set<string>; // 'email:alice@x' | 'sms:+1555...'
}

export interface MonitoredServiceAggregate {
  serviceId: string;
  health: Health;
  incident?: Incident;
  version: number; // optimistic concurrency
}

export const targetKey = (t: Target) => `${t.type}:${t.address}`;
