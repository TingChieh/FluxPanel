// Pure builder for the 3x-ui install command. No React/DOM.

export interface InstallOptions {
  /** A release tag like `v3.4.1`, or empty/`latest` for the latest release. */
  version: string;
}

const REPO_RAW = 'https://raw.githubusercontent.com/TingChieh/FluxPanel/main/install.sh';

function isLatest(version: string): boolean {
  const v = version.trim().toLowerCase();
  return v === '' || v === 'latest';
}

/**
 * The one-line script install command. The master install script reads the
 * version as its first argument: empty = latest stable release, a tag like
 * `v3.4.0` = that release, and `dev-latest` = the rolling per-commit dev build.
 */
export function buildScriptCommand(options: InstallOptions): string {
  if (isLatest(options.version)) {
    return `bash <(curl -Ls ${REPO_RAW})`;
  }
  return `bash <(curl -Ls ${REPO_RAW}) ${options.version.trim()}`;
}
