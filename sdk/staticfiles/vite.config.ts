// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import { defineConfig, searchForWorkspaceRoot, type PluginOption } from 'vite'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'
import { compression, defineAlgorithm } from 'vite-plugin-compression2'
import { visualizer } from 'rollup-plugin-visualizer'
import { spawnSync } from 'child_process'
import { realpathSync } from 'fs'
import { resolve } from 'path'
import { constants as zlibConstants } from 'zlib'

const host = process.env.MAESTRO_FRONTEND_DEV_SERVER_HOST || 'localhost'
const port = parseInt(
    process.env.MAESTRO_FRONTEND_DEV_SERVER_PORT || '5173',
    10
)

// When running via `bazel run`, this module's own dev target sets
// MAESTRO_FRONTEND_SRC_PATH so Vite serves and watches the source tree instead
// of Bazel runfiles symlinks. A workspace that loads this config from a
// dependency leaves it unset and serves the copy beside this file.
const workspaceDir = process.env.BUILD_WORKSPACE_DIRECTORY
const srcPath = process.env.MAESTRO_FRONTEND_SRC_PATH
const srcDir =
    workspaceDir && srcPath
        ? resolve(workspaceDir, srcPath)
        : resolve(__dirname)

// PNPM_BIN is set via env = {"PNPM_BIN": "$(rootpath @pnpm)"} on the
// vite_binary target. rootpath returns a path relative to the workspace root
// inside the runfiles tree ($RUNFILES_DIR/_main/). We resolve against that
// base and then follow symlinks with realpathSync.
function resolvePnpmBin(): string {
    const pnpmBin = process.env.PNPM_BIN
    if (!pnpmBin) {
        throw new Error('PNPM_BIN env var is not set')
    }

    const runfilesDir =
        process.env.RUNFILES_DIR || process.env.JS_BINARY__RUNFILES
    if (!runfilesDir) {
        throw new Error(
            'Cannot resolve pnpm: neither RUNFILES_DIR nor JS_BINARY__RUNFILES is set'
        )
    }

    return realpathSync(resolve(runfilesDir, '_main', pnpmBin))
}

const pnpmEnv = { ...process.env, JS_BINARY__CHDIR: '' }

// tsc emits JS beside the TS inputs in Bazel's output tree. Prefer the sources
// so a previous test compilation cannot shadow a newer component implementation.
const sourceExtensions = ['.mjs', '.mts', '.ts', '.tsx', '.js', '.jsx', '.json']

function runPnpmInstall(pnpmBin: string) {
    // eslint-disable-next-line no-console
    console.log('Running pnpm install...')
    const result = spawnSync(pnpmBin, ['--dir', workspaceDir!, 'install'], {
        stdio: 'inherit',
        env: pnpmEnv,
    })
    if (result.error) throw result.error
    if (result.status !== 0) {
        throw new Error(`pnpm install exited with code ${result.status}`)
    }
}

// Run pnpm install synchronously before Vite initializes.
if (workspaceDir) {
    const pnpmBin = resolvePnpmBin()
    runPnpmInstall(pnpmBin)
}

// Watches pnpm-lock.yaml for changes and re-runs pnpm install + restarts
// the dev server, so merges/rebases with updated deps don't leave it stale.
function pnpmLockWatcher(wsDir: string): PluginOption {
    const pnpmBin = resolvePnpmBin()
    return {
        name: 'pnpm-lock-watcher',
        apply: 'serve',
        configureServer(server) {
            const lockfilePath = resolve(wsDir, 'pnpm-lock.yaml')
            server.watcher.add(lockfilePath)

            let debounceTimer: ReturnType<typeof setTimeout> | null = null
            server.watcher.on('change', (changedPath) => {
                if (changedPath !== lockfilePath) return

                if (debounceTimer) clearTimeout(debounceTimer)
                debounceTimer = setTimeout(() => {
                    runPnpmInstall(pnpmBin)
                    server.restart()
                }, 500)
            })
        },
    }
}

export default defineConfig(({ command, mode }) => ({
    root: srcDir,
    base: command === 'serve' ? '/' : '/static/',
    resolve: workspaceDir
        ? {
              extensions: sourceExtensions,
              // srcDir contains a node_modules symlink into the Bazel output tree.
              // CSS url() references (e.g. @font-face in @nvidia-elements/themes) resolve there,
              // which is outside Vite's serving allow list. Alias to the workspace's
              // pnpm-managed copy so fonts resolve within the workspace.
              // The package's exports map "./*" -> "./dist/*", so we alias directly
              // to dist/ to replicate that mapping.
              alias: {
                  '@nvidia-elements/themes': resolve(
                      workspaceDir,
                      'node_modules/@nvidia-elements/themes/dist'
                  ),
              },
              dedupe: ['chart.js'],
          }
        : { extensions: sourceExtensions, dedupe: ['chart.js'] },
    plugins: [
        react(),
        tailwindcss() as PluginOption,
        ...(workspaceDir ? [pnpmLockWatcher(workspaceDir)] : []),
        compression({
            algorithms: [
                'gzip',
                // Avoid Brotli's expensive default quality 11 on every rebuild.
                defineAlgorithm('brotliCompress', {
                    params: { [zlibConstants.BROTLI_PARAM_QUALITY]: 6 },
                }),
            ],
        }),
        ...(command === 'build' && mode === 'bundle-report'
            ? [
                  visualizer({
                      title: 'Remediation Orchestrator Frontend Bundle Visualizer',
                      filename: 'bundle-report-dist/stats.html',
                      template: 'treemap',
                      gzipSize: true,
                      brotliSize: true,
                  }) as PluginOption,
              ]
            : []),
    ],
    build: {
        manifest: true,
        outDir: mode === 'bundle-report' ? 'bundle-report-dist' : 'dist',
        rollupOptions: {
            // Preserve named exports on entry points so that inline <script type="module">
            // tags in Go HTML templates can import from them (e.g. charts).
            preserveEntrySignatures: 'exports-only',
            input: {
                bundle: resolve(srcDir, 'bundle.js'),
                polyfills: resolve(srcDir, 'polyfills.js'),
                global_web_components: resolve(
                    srcDir,
                    'global_web_components.ts'
                ),
                charts: resolve(srcDir, 'charts/index.ts'),
                maestro_repl: resolve(srcDir, 'maestro_repl.jsx'),
                screen_test_form: resolve(srcDir, 'screen_test_form.jsx'),
                screen_test_metrics: resolve(srcDir, 'screen_test_metrics.tsx'),
                screen_test_metrics_compare: resolve(
                    srcDir,
                    'screen_test_metrics_compare.tsx'
                ),
                screen_test_outliers: resolve(
                    srcDir,
                    'screen_test_outliers.tsx'
                ),
                screen_test_touchless_pipeline: resolve(
                    srcDir,
                    'screen_test_touchless_pipeline.tsx'
                ),
                screen_test_domains_burnup: resolve(
                    srcDir,
                    'screen_test_domains_burnup.tsx'
                ),
                screen_test_nodes_burnup: resolve(
                    srcDir,
                    'screen_test_nodes_burnup.tsx'
                ),
                screen_test_status: resolve(srcDir, 'screen_test_status.tsx'),
                screen_test_v2_report: resolve(
                    srcDir,
                    'screen_test_v2_report.tsx'
                ),
                operator_dashboard_gauges: resolve(
                    srcDir,
                    'operator_dashboard_gauges.tsx'
                ),
                operator_dashboard_charts: resolve(
                    srcDir,
                    'operator_dashboard_charts.tsx'
                ),
                script_workflow_analysis: resolve(
                    srcDir,
                    'script_workflow_analysis.jsx'
                ),
                script_workflow_timeline: resolve(
                    srcDir,
                    'script_workflow_timeline.jsx'
                ),
                script_explorer: resolve(srcDir, 'script_explorer.ts'),
                fragment_target_page: resolve(
                    srcDir,
                    'fragment_target_page.ts'
                ),
                webcomponents: resolve(srcDir, 'webcomponents.ts'),
                tailwind: resolve(srcDir, 'tailwind.css'),
            },
        },
    },
    server: {
        port,
        host,
        strictPort: true,
        allowedHosts: true,
        fs: workspaceDir
            ? { allow: [searchForWorkspaceRoot(srcDir), workspaceDir] }
            : undefined,
        cors: {
            origin: new RegExp(`^https?://(${host}|localhost)(:\\d+)?$`),
        },
    },
}))
