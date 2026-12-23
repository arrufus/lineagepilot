// The settings each language server is started with, in one table (LP-m5a). They are sent once,
// as initializationOptions, so a change to any of them restarts the servers (LP-wn6). Their
// defaults are package.json's, which VS Code gives for a setting that is not set.
//
// A reader's settings: its paths, under the option its reader declares (`option` in the core's
// readers), and any other it names (`settings`). The core's tests/readers/test_settings.py fails
// when a reader's option is not here, and the unit tests when a row has no setting in package.json.

/** A setting a language server starts with: its option, and the setting, below lineagePilot. */
export interface ServerSetting {
  readonly option: string;
  readonly key: string;
  // A reader's folders to look in, bounded as every reader's are
  readonly paths?: true;
}

export const SERVER_SETTINGS: readonly ServerSetting[] = [
  { option: 'columnLineage', key: 'index.columnLineage' },
  { option: 'maxArtifactMB', key: 'index.maxArtifactMB' },
  { option: 'dagFolders', key: 'airflow.dagFolders', paths: true },
  { option: 'dagsterPaths', key: 'dagster.paths', paths: true },
  { option: 'databricksPaths', key: 'databricks.paths', paths: true },
  { option: 'dltPaths', key: 'dlt.paths', paths: true },
  { option: 'githubActionsPaths', key: 'githubActions.paths', paths: true },
  { option: 'meltanoPaths', key: 'meltano.paths', paths: true },
  { option: 'openlineagePaths', key: 'openlineage.paths', paths: true },
  { option: 'lookerPaths', key: 'looker.paths', paths: true },
  { option: 'lookerSqlDialect', key: 'looker.sqlDialect' },
  { option: 'lightdashPaths', key: 'lightdash.paths', paths: true },
  { option: 'powerbiPaths', key: 'powerbi.paths', paths: true },
];

// The sections a change in restarts the servers: the interpreter they run with, and each of the
// table's settings
export const SERVER_SECTIONS: readonly string[] = [
  'lineagePilot.python',
  ...new Set(SERVER_SETTINGS.map((setting) => `lineagePilot.${setting.key.split('.')[0]}`)),
];

/** The options a server starts with, each read with `get`, as VS Code's configuration does. */
export function serverOptions(get: (key: string) => unknown): Record<string, unknown> {
  return Object.fromEntries(SERVER_SETTINGS.map((setting) => [setting.option, get(setting.key)]));
}

/** Whether a change to the configuration, as `affects` tells it, needs the servers restarted. */
export function restartsServers(affects: (section: string) => boolean): boolean {
  return SERVER_SECTIONS.some((section) => affects(section));
}
