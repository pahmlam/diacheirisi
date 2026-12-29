import { type ReactElement, useEffect, useId, useRef } from 'react';

export interface ConfirmDialogProps {
    open: boolean;
    title: string;
    scopeDetail: string;
    confirmLabel: string;
    isPending?: boolean;
    onConfirm: () => void;
    onCancel: () => void;
}

const FOCUSABLE_SELECTOR =
    'button:not(:disabled), [href], input:not(:disabled), select:not(:disabled), textarea:not(:disabled), [tabindex]:not([tabindex="-1"])';

// Renders an accessible confirmation modal with focus management and Escape handling (Spec §20.3).
export function ConfirmDialog({
    open,
    title,
    scopeDetail,
    confirmLabel,
    isPending = false,
    onConfirm,
    onCancel,
}: ConfirmDialogProps): ReactElement | null {
    const titleId = useId();
    const descId = useId();
    const dialogRef = useRef<HTMLDivElement | null>(null);
    const cancelButtonRef = useRef<HTMLButtonElement | null>(null);
    const previousFocusRef = useRef<HTMLElement | null>(null);
    const wasOpenRef = useRef(false);

    useEffect(() => {
        if (open && !wasOpenRef.current) {
            wasOpenRef.current = true;
            previousFocusRef.current =
                document.activeElement instanceof HTMLElement ? document.activeElement : null;
            if (cancelButtonRef.current !== null && !cancelButtonRef.current.disabled) {
                cancelButtonRef.current.focus();
            } else {
                dialogRef.current?.focus();
            }
        } else if (!open && wasOpenRef.current) {
            wasOpenRef.current = false;
            const previous = previousFocusRef.current;
            previousFocusRef.current = null;
            if (previous !== null && previous.isConnected) {
                previous.focus();
            }
        }
    }, [open]);

    useEffect(() => {
        return () => {
            if (wasOpenRef.current && previousFocusRef.current?.isConnected) {
                previousFocusRef.current.focus();
            }
        };
    }, []);

    useEffect(() => {
        if (!open) {
            return;
        }

        // Handles Escape (when not pending) and traps Tab focus within the modal dialog.
        function handleKeyDown(event: KeyboardEvent): void {
            if (event.key === 'Escape') {
                if (!isPending) {
                    event.preventDefault();
                    onCancel();
                }
                return;
            }

            if (event.key === 'Tab' && dialogRef.current !== null) {
                const focusable = Array.from(
                    dialogRef.current.querySelectorAll<HTMLElement>(FOCUSABLE_SELECTOR),
                );
                if (focusable.length === 0) {
                    event.preventDefault();
                    dialogRef.current.focus();
                    return;
                }
                const first = focusable[0];
                const last = focusable[focusable.length - 1];
                const active = document.activeElement;
                if (event.shiftKey) {
                    if (active === first || !dialogRef.current.contains(active)) {
                        event.preventDefault();
                        last?.focus();
                    }
                } else if (active === last || !dialogRef.current.contains(active)) {
                    event.preventDefault();
                    first?.focus();
                }
            }
        }

        window.addEventListener('keydown', handleKeyDown);
        return () => {
            window.removeEventListener('keydown', handleKeyDown);
        };
    }, [open, isPending, onCancel]);

    if (!open) {
        return null;
    }

    return (
        <div className="dc-modal-backdrop" role="presentation">
            <div
                ref={dialogRef}
                className="dc-modal"
                role="dialog"
                aria-modal="true"
                aria-labelledby={titleId}
                aria-describedby={descId}
                tabIndex={-1}
            >
                <div id={titleId}>
                    <b>{title}</b>
                </div>
                <div id={descId} className="dc-output">
                    {scopeDetail}
                </div>
                <div className="dc-flex-row dc-gap-10">
                    <button
                        type="button"
                        className="dc-btn-primary"
                        disabled={isPending}
                        onClick={onConfirm}
                    >
                        {isPending ? '[ pending... ]' : confirmLabel}
                    </button>
                    <button
                        ref={cancelButtonRef}
                        type="button"
                        className="dc-btn-secondary"
                        disabled={isPending}
                        onClick={onCancel}
                    >
                        [ cancel ]
                    </button>
                </div>
            </div>
        </div>
    );
}
