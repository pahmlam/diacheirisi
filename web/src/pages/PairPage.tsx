import { type ReactElement, type SubmitEvent, useEffect, useState } from 'react';

import { pairSession } from '../lib/api-client';

// Extracts #token=<secret> from window.location.hash without reading query strings.
function extractHashToken(hash: string): string | null {
    const trimmed = hash.startsWith('#') ? hash.slice(1) : hash;
    if (trimmed.length === 0) {
        return null;
    }
    const params = new URLSearchParams(trimmed);
    const token = params.get('token');
    return token !== null && token.trim().length > 0 ? token.trim() : null;
}

// Handles one-time browser session pairing via URL fragment or manual bootstrap token entry.
export function PairPage(): ReactElement {
    const [initialFragmentToken] = useState<string | null>(() =>
        extractHashToken(window.location.hash),
    );
    const [manualToken, setManualToken] = useState('');
    const [statusMessage, setStatusMessage] = useState<string>(() =>
        initialFragmentToken !== null
            ? 'exchanging one-time bootstrap token...'
            : 'awaiting bootstrap token',
    );
    const [errorMessage, setErrorMessage] = useState<string | null>(null);
    const [isPairing, setIsPairing] = useState(() => initialFragmentToken !== null);

    // Submits a bootstrap token to POST /api/v1/auth/pair and replaces location on success.
    async function submitPairToken(token: string): Promise<void> {
        setIsPairing(true);
        setErrorMessage(null);
        setStatusMessage('exchanging one-time bootstrap token...');
        try {
            await pairSession(token);
            window.location.replace('/overview');
        } catch (err) {
            setStatusMessage('pairing failed');
            setErrorMessage(
                err instanceof Error
                    ? err.message
                    : 'Pairing rejected. Request a fresh bootstrap URL from diacheirisi start.',
            );
        } finally {
            setIsPairing(false);
        }
    }

    useEffect(() => {
        if (initialFragmentToken === null) {
            return;
        }
        // Clear the secret fragment immediately from browser history before network call.
        window.history.replaceState(null, '', window.location.pathname);
        let cancelled = false;

        void pairSession(initialFragmentToken)
            .then(() => {
                if (!cancelled) {
                    window.location.replace('/overview');
                }
            })
            .catch((err: unknown) => {
                if (!cancelled) {
                    setStatusMessage('pairing failed');
                    setErrorMessage(
                        err instanceof Error
                            ? err.message
                            : 'Pairing rejected. Request a fresh bootstrap URL from diacheirisi start.',
                    );
                    setIsPairing(false);
                }
            });

        return () => {
            cancelled = true;
        };
    }, [initialFragmentToken]);

    // Handles manual form submission of a bootstrap token.
    function handleSubmit(event: SubmitEvent<HTMLFormElement>): void {
        event.preventDefault();
        const trimmed = manualToken.trim();
        if (trimmed.length === 0) {
            setErrorMessage('Enter the one-time token printed by diacheirisi start.');
            return;
        }
        setManualToken('');
        void submitPairToken(trimmed);
    }

    return (
        <div className="dc-shell">
            <header className="dc-header">
                <div className="dc-header-prompt">
                    <span className="dc-prompt-brand">diacheirisi</span>
                    <span className="dc-dim">@localhost:</span>
                    <span>~/pair</span>
                    <span className="dc-dim">$</span>
                    <span className="dc-prompt-cursor" aria-hidden="true">
                        &nbsp;
                    </span>
                </div>
                <span className="dc-dim">[loopback pairing]</span>
            </header>

            <main className="dc-main dc-main-narrow">
                <div className="dc-rule-title">── pair local browser session ──</div>
                <div className="dc-box">
                    <div>status: {statusMessage}</div>
                    <div className="dc-dim dc-mt-6">
                        Open the bootstrap URL printed by <code>diacheirisi start</code> (uses{' '}
                        <code>#token=...</code> fragment and sets an HttpOnly SameSite=Strict
                        session cookie).
                    </div>
                </div>

                {errorMessage !== null ? (
                    <div className="dc-alert-inverse" role="alert">
                        <b>[PAIR ERROR]</b> {errorMessage}
                    </div>
                ) : null}

                <form onSubmit={handleSubmit} className="dc-flex-col dc-gap-10">
                    <label htmlFor="pair-token" className="dc-dim">
                        manual bootstrap token (cleared on submit)
                    </label>
                    <input
                        id="pair-token"
                        type="password"
                        className="dc-input"
                        value={manualToken}
                        disabled={isPairing}
                        placeholder="paste one-time token..."
                        onChange={(event) => {
                            setManualToken(event.target.value);
                        }}
                    />
                    <div>
                        <button type="submit" className="dc-btn-primary" disabled={isPairing}>
                            {isPairing ? '[ pairing... ]' : '[ pair session ]'}
                        </button>
                    </div>
                </form>
            </main>

            <footer className="dc-footer">
                <b>PAIR</b>
                <span>127.0.0.1 loopback only</span>
                <span>HttpOnly + SameSite=Strict</span>
            </footer>
        </div>
    );
}
