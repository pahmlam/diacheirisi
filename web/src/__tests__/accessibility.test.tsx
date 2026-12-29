import { fireEvent, render, screen } from '@testing-library/react';
import { useState } from 'react';
import { describe, expect, it, vi } from 'vitest';

import { ConfirmDialog } from '../components/ConfirmDialog';
import { StateGlyph, StatusBadge } from '../components/StateGlyph';
import { TerminalShell } from '../components/TerminalShell';
import { buildHealthFixture, buildRuntimeFixture, renderWithProviders } from '../TestUtils';

// Reads tokens.css directly via Node's builtin fs/path modules (Vitest stubs .css imports).
function readTokensCss(): string {
    const nodeProcess = Reflect.get(globalThis, 'process') as
        { cwd: () => string; getBuiltinModule?: (id: string) => unknown } | undefined;
    const fsModule = nodeProcess?.getBuiltinModule?.('node:fs') as
        | {
              existsSync: (path: string) => boolean;
              readFileSync: (path: string, encoding: string) => string;
          }
        | undefined;
    const pathModule = nodeProcess?.getBuiltinModule?.('node:path') as
        { resolve: (...parts: string[]) => string } | undefined;
    if (nodeProcess === undefined || fsModule === undefined || pathModule === undefined) {
        throw new Error('Expected Node builtin node:fs/node:path modules in Vitest runtime.');
    }
    const cwdCandidate = pathModule.resolve(nodeProcess.cwd(), 'src/styles/tokens.css');
    const rootCandidate = pathModule.resolve(nodeProcess.cwd(), 'web/src/styles/tokens.css');
    const cssPath = fsModule.existsSync(cwdCandidate) ? cwdCandidate : rootCandidate;
    return fsModule.readFileSync(cssPath, 'utf8');
}

interface RgbColor {
    r: number;
    g: number;
    b: number;
}

// Parses a #rrggbb hex string into 0..255 RGB channels.
function parseHexColor(hex: string): RgbColor {
    const cleaned = hex.trim().replace(/^#/, '');
    if (!/^[0-9a-fA-F]{6}$/.test(cleaned)) {
        throw new Error(`Expected 6-digit hex color, got "${hex}"`);
    }
    return {
        r: Number.parseInt(cleaned.slice(0, 2), 16),
        g: Number.parseInt(cleaned.slice(2, 4), 16),
        b: Number.parseInt(cleaned.slice(4, 6), 16),
    };
}

// Converts an sRGB channel (0..255) to WCAG 2.1 linear light value.
function toLinearChannel(channel: number): number {
    const srgb = channel / 255;
    return srgb <= 0.03928 ? srgb / 12.92 : ((srgb + 0.055) / 1.055) ** 2.4;
}

// Computes WCAG 2.1 relative luminance for a #rrggbb color.
function relativeLuminance(hex: string): number {
    const { r, g, b } = parseHexColor(hex);
    return 0.2126 * toLinearChannel(r) + 0.7152 * toLinearChannel(g) + 0.0722 * toLinearChannel(b);
}

// Computes WCAG 2.1 contrast ratio between two #rrggbb colors.
function contrastRatio(foregroundHex: string, backgroundHex: string): number {
    const l1 = relativeLuminance(foregroundHex);
    const l2 = relativeLuminance(backgroundHex);
    const lighter = Math.max(l1, l2);
    const darker = Math.min(l1, l2);
    return (lighter + 0.05) / (darker + 0.05);
}

// Extracts CSS custom properties from a matching selector block in tokens.css.
function parseCssTokenBlock(cssText: string, selectorPattern: RegExp): Record<string, string> {
    const blockMatch = selectorPattern.exec(cssText);
    if (blockMatch?.[1] === undefined) {
        throw new Error(
            `Missing CSS selector block for ${String(selectorPattern)} in: ${cssText.slice(0, 120)}`,
        );
    }
    const tokens: Record<string, string> = {};
    const declRegex = /(--dc-[a-z0-9-]+)\s*:\s*([^;]+);/g;
    let match: RegExpExecArray | null = declRegex.exec(blockMatch[1]);
    while (match !== null) {
        const key = match[1];
        const value = match[2];
        if (key !== undefined && value !== undefined) {
            tokens[key] = value.trim();
        }
        match = declRegex.exec(blockMatch[1]);
    }
    return tokens;
}

// Helper harness for testing ConfirmDialog focus move/restore and Escape behavior.
function ConfirmDialogHarness({ isPending = false }: { isPending?: boolean }) {
    const [open, setOpen] = useState(false);
    const [confirmed, setConfirmed] = useState(false);
    return (
        <div>
            <button
                type="button"
                onClick={() => {
                    setOpen(true);
                }}
            >
                open dialog
            </button>
            <div data-testid="confirmed-flag">{confirmed ? 'yes' : 'no'}</div>
            <ConfirmDialog
                open={open}
                title="Confirm dangerous action"
                scopeDetail="Applies globally"
                confirmLabel="[ confirm ]"
                isPending={isPending}
                onConfirm={() => {
                    setConfirmed(true);
                    setOpen(false);
                }}
                onCancel={() => {
                    setOpen(false);
                }}
            />
        </div>
    );
}

describe('NFR-11 Accessibility & WCAG AA compliance', () => {
    it('enforces WCAG AA text (>= 4.5:1) and UI border (>= 3.0:1) contrast in tokens.css', () => {
        const tokensCss = readTokensCss();
        const rootTokens = parseCssTokenBlock(tokensCss, /:root\s*\{([^}]+)\}/);
        const monoTokens = parseCssTokenBlock(
            tokensCss,
            /:root\[data-accent='mono'\]\s*\{([^}]+)\}/,
        );
        const phosphorTokens = parseCssTokenBlock(
            tokensCss,
            /:root\[data-accent='phosphor'\]\s*\{([^}]+)\}/,
        );
        const amberTokens = parseCssTokenBlock(
            tokensCss,
            /:root\[data-accent='amber'\]\s*\{([^}]+)\}/,
        );

        const bg = rootTokens['--dc-bg'];
        const rowHl = rootTokens['--dc-row-hl'];
        const borderBox = rootTokens['--dc-border-box'];
        const textMuted = rootTokens['--dc-text-muted'];
        expect(bg).toBe('#0a0a0a');
        expect(rowHl).toBe('#161616');
        expect(borderBox).toBe('#606060');
        expect(textMuted).toBe('#808080');

        const fgTokenKeys = [
            '--dc-fg',
            '--dc-fg-hover',
            '--dc-text-output',
            '--dc-text-dim',
            '--dc-text-muted',
        ] as const;

        for (const key of fgTokenKeys) {
            const fgColor = rootTokens[key];
            expect(fgColor).toBeDefined();
            if (fgColor !== undefined && bg !== undefined && rowHl !== undefined) {
                expect(contrastRatio(fgColor, bg)).toBeGreaterThanOrEqual(4.5);
                expect(contrastRatio(fgColor, rowHl)).toBeGreaterThanOrEqual(4.5);
            }
        }

        // Inverse text (--dc-bg on --dc-fg) must also satisfy WCAG AA 4.5:1.
        const fgBase = rootTokens['--dc-fg'];
        expect(fgBase).toBeDefined();
        if (bg !== undefined && fgBase !== undefined) {
            expect(contrastRatio(bg, fgBase)).toBeGreaterThanOrEqual(4.5);
        }

        // Every accent theme foreground/inverse pair must satisfy WCAG AA 4.5:1.
        for (const accentBlock of [monoTokens, phosphorTokens, amberTokens]) {
            const accent = accentBlock['--dc-accent'];
            expect(accent).toBeDefined();
            if (accent !== undefined && bg !== undefined && rowHl !== undefined) {
                expect(contrastRatio(accent, bg)).toBeGreaterThanOrEqual(4.5);
                expect(contrastRatio(accent, rowHl)).toBeGreaterThanOrEqual(4.5);
                expect(contrastRatio(bg, accent)).toBeGreaterThanOrEqual(4.5);
            }
        }

        // Interactive input/box borders must satisfy WCAG 1.4.11 non-text 3.0:1 contrast.
        if (borderBox !== undefined && bg !== undefined) {
            expect(contrastRatio(borderBox, bg)).toBeGreaterThanOrEqual(3.0);
        }

        // Skip-link and 480px small-viewport rules must be present in tokens.css.
        expect(tokensCss).toContain('.dc-skip-link');
        expect(tokensCss).toContain('@media (max-width: 480px)');
        expect(tokensCss).toContain('min-height: 44px');
    });

    it('ConfirmDialog manages focus entry/restore, Tab trap, and pending Escape guard', () => {
        const { rerender } = render(<ConfirmDialogHarness isPending={false} />);

        const trigger = screen.getByRole('button', { name: 'open dialog' });
        trigger.focus();
        fireEvent.click(trigger);

        const dialog = screen.getByRole('dialog', { name: 'Confirm dangerous action' });
        expect(dialog).toHaveAttribute('aria-modal', 'true');
        expect(dialog).toHaveAttribute('aria-labelledby');
        expect(dialog).toHaveAttribute('aria-describedby');
        expect(dialog.contains(document.activeElement)).toBe(true);

        const confirmBtn = screen.getByRole('button', { name: '[ confirm ]' });
        const cancelBtn = screen.getByRole('button', { name: '[ cancel ]' });
        expect(document.activeElement).toBe(cancelBtn);

        // Tab wraps from last focusable (cancel) to first (confirm), Shift+Tab wraps back.
        fireEvent.keyDown(window, { key: 'Tab' });
        expect(document.activeElement).toBe(confirmBtn);
        fireEvent.keyDown(window, { key: 'Tab', shiftKey: true });
        expect(document.activeElement).toBe(cancelBtn);

        // Escape closes when not pending and restores focus to trigger.
        fireEvent.keyDown(window, { key: 'Escape' });
        expect(
            screen.queryByRole('dialog', { name: 'Confirm dangerous action' }),
        ).not.toBeInTheDocument();
        expect(document.activeElement).toBe(trigger);

        // When pending, Escape must not close the dialog.
        const onCancel = vi.fn();
        rerender(
            <ConfirmDialog
                open
                title="Pending action"
                scopeDetail="In flight"
                confirmLabel="[ confirm ]"
                isPending
                onConfirm={vi.fn()}
                onCancel={onCancel}
            />,
        );
        fireEvent.keyDown(window, { key: 'Escape' });
        expect(onCancel).not.toHaveBeenCalled();
    });

    it('TerminalShell and StateGlyph expose landmarks, skip link, aria-current, and non-color labels', async () => {
        renderWithProviders(
            <TerminalShell
                routePath="/approvals"
                activeNav="approvals"
                health={buildHealthFixture()}
                runtime={buildRuntimeFixture()}
                modeLabel="APPROVALS"
            >
                <div>
                    <StateGlyph state="COMPLETED" />
                    <StateGlyph state="FAILED" />
                    <StatusBadge badge="STALE" />
                </div>
            </TerminalShell>,
            '/approvals',
        );

        const skipLink = await screen.findByRole('link', { name: 'skip to main content' });
        expect(skipLink).toHaveAttribute('href', '#main-content');
        expect(screen.getByRole('main')).toHaveAttribute('id', 'main-content');
        expect(screen.getByRole('main')).toHaveAttribute('tabindex', '-1');

        expect(screen.getByRole('link', { name: />\s*04 approvals/ })).toHaveAttribute(
            'aria-current',
            'page',
        );
        expect(screen.getByRole('button', { name: '[ E-STOP ]' })).toHaveClass('dc-estop-btn');
        expect(screen.getByText('COMPLETED')).toBeInTheDocument();
        expect(screen.getByText('FAILED')).toBeInTheDocument();
        expect(screen.getByText('[STALE]')).toBeInTheDocument();
    });
});
