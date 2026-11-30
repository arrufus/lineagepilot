// The settings each language server is started with (src/server.ts, serverSettings). They are sent
// once, as initializationOptions, so a change to any of them restarts the servers (LP-wn6).
export const SERVER_SECTIONS = [
  'lineagePilot.python',
  'lineagePilot.index',
  'lineagePilot.airflow',
  'lineagePilot.dagster',
  'lineagePilot.looker',
  'lineagePilot.lightdash',
  'lineagePilot.powerbi',
];

/** Whether a change to the configuration, as `affects` tells it, needs the servers restarted. */
export function restartsServers(affects: (section: string) => boolean): boolean {
  return SERVER_SECTIONS.some((section) => affects(section));
}
