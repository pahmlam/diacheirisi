import js from '@eslint/js';
import reactHooks from 'eslint-plugin-react-hooks';
import globals from 'globals';
import tseslint from 'typescript-eslint';

export default tseslint.config(
    {
        ignores: [
            'dist',
            'node_modules',
            'eslint.config.js',
            '../src/diacheirisi/server/static',
            'src/api/schema.ts',
        ],
    },
    {
        extends: [js.configs.recommended, ...tseslint.configs.strictTypeChecked],
        files: ['**/*.{ts,tsx}'],
        languageOptions: {
            ecmaVersion: 2022,
            globals: globals.browser,
            parserOptions: {
                projectService: true,
                tsconfigRootDir: import.meta.dirname,
            },
        },
        plugins: {
            'react-hooks': reactHooks,
        },
        rules: {
            ...reactHooks.configs.recommended.rules,
            '@typescript-eslint/no-explicit-any': 'error',
            'no-restricted-syntax': [
                'error',
                {
                    selector: 'ExportDefaultDeclaration',
                    message: 'Use named exports only (AGENTS.md).',
                },
            ],
        },
    },
    {
        // Vite and Vitest require default exports in their root config files.
        files: ['vite.config.ts', 'vitest.config.ts'],
        rules: {
            'no-restricted-syntax': 'off',
        },
    },
);
