// What tsc --strict does not check (LP-el1): a promise no one awaits, catches or marks `void`,
// and code nothing uses. Typed, so that a VS Code Thenable counts as a promise.
//   npm run lint
import { defineConfig } from 'eslint/config';
import tseslint from 'typescript-eslint';

const typed = (project) => ({
  parser: tseslint.parser,
  parserOptions: { project, tsconfigRootDir: import.meta.dirname },
});

export default defineConfig(
  {
    // .vscode-test holds the VS Code the integration tests download, whose extensions have
    // ESLint configs of their own: ESLint 10 loads the config nearest each file it walks
    ignores: [
      'out/**', 'dist/**', 'bundled/**', 'coverage/**', 'coverage-webview/**', '.vscode-test/**',
      '**/*.js', '**/*.mjs',
    ],
  },
  { files: ['src/**/*.ts'], languageOptions: typed('./tsconfig.json') },
  { files: ['webview/**/*.{ts,tsx}'], languageOptions: typed('./webview/tsconfig.json') },
  {
    files: ['src/**/*.ts', 'webview/**/*.{ts,tsx}'],
    plugins: { '@typescript-eslint': tseslint.plugin },
    linterOptions: { reportUnusedDisableDirectives: 'error' },
    rules: {
      '@typescript-eslint/no-floating-promises': 'error',
      '@typescript-eslint/no-unused-vars': [
        'error',
        { argsIgnorePattern: '^_', varsIgnorePattern: '^_', caughtErrors: 'none' },
      ],
    },
  },
);
