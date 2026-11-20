// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import eslint from '@eslint/js'
import { defineConfig } from 'eslint/config'
import html from '@html-eslint/eslint-plugin'
import eslintPluginBetterTailwindcss from 'eslint-plugin-better-tailwindcss'
import tseslint from 'typescript-eslint'
import { elementsHtmlConfig } from '@nvidia-elements/lint/eslint'
import reactHooks from 'eslint-plugin-react-hooks'
import util from 'util'

// import { fixupPluginRules } from '@eslint/compat'

import globals from 'globals'

const sharedRulesThatGetOverridden = {
    'no-unused-vars': 0,
}

const restrictedBrowserGlobals = [
    {
        name: 'confirm',
        message:
            'Use maestro.displayModal() instead of confirm() for consistent UI dialogs',
    },
    {
        name: 'alert',
        message: 'Use maestro.displayNotification() instead of alert()',
    },
]

export default defineConfig(
    {
        ignores: [
            'sdk/staticfiles/third_party/**/*.js',
            'ui/webcomponents/ampli.ts',
        ],
    },
    {
        files: ['**/*.{js,jsx,ts,tsx,mjs,cjs}'],
        extends: [eslint.configs.recommended],
        linterOptions: {
            reportUnusedDisableDirectives: 'error',
        },
        rules: {
            ...sharedRulesThatGetOverridden,
            'no-case-declarations': 0,
            'no-console': ['error', { allow: ['warn', 'error'] }],
            'no-debugger': 'error',
            'no-var': 'error',
            'prefer-const': 'error',
            'prefer-template': 2,
            'no-template-curly-in-string': 0,
            'no-warning-comments': [2, { terms: ['NOCOMMIT'] }],
            eqeqeq: ['error', 'always', { null: 'ignore' }],
            // Too noisy, will enable later so the changes are clear
            // curly: ['error', 'all'],
            'no-throw-literal': 'error',
            'prefer-promise-reject-errors': 'error',
            'no-eval': 'error',
            'no-implied-eval': 'error',
            'no-with': 'error',
            'no-new-func': 'error',
            'no-new-wrappers': 'error',
            'no-return-await': 'error',
            'require-await': 'warn',
            'no-async-promise-executor': 'error',
            'no-await-in-loop': 'warn',
            'prefer-rest-params': 'error',
            'prefer-spread': 'error',
            'no-useless-concat': 'error',
            'no-useless-return': 'error',
        },
        languageOptions: {
            parserOptions: {
                projectService: {
                    allowDefaultProject: ['*.js', '*.mjs', '*.cjs'],
                },
                ecmaFeatures: {
                    jsx: true,
                },
            },
        },
    },
    {
        files: ['**/*.html'],
        plugins: {
            html,
        },
        language: 'html/html',
        languageOptions: {
            templateEngineSyntax: {
                '{{': '}}',
            },
        },
        rules: {
            'html/no-restricted-tags': [
                'error',
                {
                    tagPatterns: ['^kui-'],
                    // we will eventually migrate to KUI when its web components library is ready, but for now we are One Team-ing with NVIDIA Elements library
                    message:
                        'Use NVIDIA Elements Web Components instead of KUI',
                },
                {
                    tagPatterns: ['^svg$'],
                    message: 'Use <nve-icon> instead of inline <svg>',
                },
            ],
        },
    },
    {
        ...elementsHtmlConfig,
        files: [
            // this file list should match what's referenced in @source directives in tailwind.css (excluding node_modules)
            '**/*.html',
        ],
        plugins: {
            ...elementsHtmlConfig.plugins,
            'better-tailwindcss': eslintPluginBetterTailwindcss,
        },
        languageOptions: {
            ...elementsHtmlConfig.languageOptions,
        },
        rules: {
            ...elementsHtmlConfig.rules,
            '@nvidia-elements/lint/no-restricted-attributes': 0, // this is buggy and prevents us from using nve- attribute utilities on custom elements when they often work
            '@nvidia-elements/lint/no-invalid-event-listeners': 0, // inline handlers will be refactored in a follow-up MR
            '@nvidia-elements/lint/no-complex-popovers': 0, // existing tooltips need structured content for readability
            '@nvidia-elements/lint/no-missing-gap-space': 0, // zero-gap and single-child layouts are intentional; requiring a gap changes existing UI spacing
            // enable all recommended rules to report a warning
            ...eslintPluginBetterTailwindcss.configs['recommended-warn'].rules,
            // enable all recommended rules to report an error
            ...eslintPluginBetterTailwindcss.configs['recommended-error'].rules,
            'better-tailwindcss/enforce-consistent-class-order': 0,
            'better-tailwindcss/enforce-consistent-line-wrapping': 0,
            'better-tailwindcss/enforce-canonical-classes': 0, // upgrading the linter should not rewrite otherwise valid existing Tailwind classes
            'better-tailwindcss/no-duplicate-classes': 0, // this one is too noisy with go templates and doesn't provide much practical value to deal with
            'better-tailwindcss/no-conflicting-classes': 0, // we cannot reliably enable this because of the way we add/remove classes in js; e.g., if there's `flex hidden`, and js removes `hidden`, we want display to still be `flex`
            'better-tailwindcss/no-unnecessary-whitespace': 0, // go templates make this hard to lint
            'better-tailwindcss/no-deprecated-classes': 0, // migrate deprecated Tailwind aliases separately from the lint toolchain
            'better-tailwindcss/no-unregistered-classes': 0,
            'better-tailwindcss/no-unknown-classes': 0, // Go templates and application-defined classes cannot be resolved by this rule
        },
        settings: {
            'better-tailwindcss': {
                entryPoint: 'sdk/staticfiles/tailwind.css',
            },
        },
    },
    {
        files: ['**/*.ts', '**/*.tsx'],
        extends: [
            ...tseslint.configs.recommendedTypeChecked,
            ...tseslint.configs.stylisticTypeChecked,
        ],
        plugins: {
            tseslint,
        },
        languageOptions: {
            parserOptions: {
                projectService: true,
            },
        },
        rules: {
            ...sharedRulesThatGetOverridden,
            '@typescript-eslint/consistent-type-definitions': 0,
            '@typescript-eslint/consistent-type-imports': 2,
            '@typescript-eslint/no-confusing-void-expression': 0,
            '@typescript-eslint/no-explicit-any': 0,
            '@typescript-eslint/no-floating-promises': 0,
            '@typescript-eslint/no-misused-promises': 0,
            '@typescript-eslint/no-unused-vars': 0, // handled by typescript
            '@typescript-eslint/no-unsafe-assignment': 0,
            '@typescript-eslint/no-unsafe-argument': 0,
            '@typescript-eslint/no-unsafe-call': 0,
            '@typescript-eslint/no-unsafe-declaration-merging': 0,
            '@typescript-eslint/no-unsafe-return': 0,
            '@typescript-eslint/no-unsafe-member-access': 0,
            '@typescript-eslint/prefer-nullish-coalescing': 0,
            '@typescript-eslint/require-await': 0,
            '@typescript-eslint/restrict-plus-operands': 0,
            '@typescript-eslint/prefer-for-of': 0,
            '@typescript-eslint/ban-types': 0,
            '@typescript-eslint/unbound-method': 0,
            '@typescript-eslint/dot-notation': 0,
            '@typescript-eslint/no-redundant-type-constituents': 0, // eslint seems to have trouble resolving the actual types. perhaps issue with cross-project references?
            '@typescript-eslint/no-empty-interface': [
                'error',
                { allowSingleExtends: true },
            ],
        },
    },
    {
        files: ['**/*.{ts,tsx,js,jsx}'],
        languageOptions: {
            globals: {
                ...globals.browser,
                ...globals.commonjs,
            },
            ecmaVersion: 2024,
            sourceType: 'module',
        },
        rules: {
            ...sharedRulesThatGetOverridden,
            // Component restrictions
            'no-restricted-syntax': [
                'error',
                {
                    selector:
                        'CallExpression[callee.object.name="document"][callee.property.name="createElement"][arguments.0.value=/^kui-/]',
                    message:
                        'Use NVIDIA Elements Web Components instead of KUI',
                },
            ],
            'no-restricted-globals': ['error', ...restrictedBrowserGlobals],
        },
    },
    {
        files: [
            'sdk/staticfiles/**/*.{js,jsx,ts,tsx}',
            'ui/webcomponents/**/*.{js,jsx,ts,tsx}',
        ],
        ignores: [
            '**/*.d.ts',
            '**/*.test.*',
            'ui/webcomponents/tenant_fetch.ts',
        ],
        rules: {
            'no-restricted-globals': [
                'error',
                ...restrictedBrowserGlobals,
                {
                    name: 'fetch',
                    message:
                        'Use window.maestro.fetch so requests retain tenant context.',
                },
            ],
            'no-restricted-properties': [
                'error',
                {
                    object: 'window',
                    property: 'fetch',
                    message:
                        'Use window.maestro.fetch so requests retain tenant context.',
                },
                {
                    object: 'globalThis',
                    property: 'fetch',
                    message:
                        'Use window.maestro.fetch so requests retain tenant context.',
                },
            ],
        },
    },
    {
        files: ['**/*.{tsx,jsx}'],
        plugins: {
            'react-hooks': reactHooks,
        },
        linterOptions: {
            reportUnusedDisableDirectives: 'error',
        },
        rules: {
            'react-hooks/rules-of-hooks': 'error',
            'react-hooks/exhaustive-deps': 'error',
        },
    }
)
