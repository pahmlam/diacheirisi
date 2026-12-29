import { type ReactElement, useId } from 'react';

export interface DisabledControlProps {
    label: string;
    reason: string;
    large?: boolean;
}

// Renders a disabled button with dashed border and the mandatory explanation on the next line.
export function DisabledControl({ label, reason, large }: DisabledControlProps): ReactElement {
    const reasonId = useId();
    const className = large ? 'dc-btn-disabled dc-btn-lg' : 'dc-btn-disabled';

    return (
        <div className="dc-disabled-wrap">
            <button type="button" className={className} disabled aria-describedby={reasonId}>
                {label}
            </button>
            <div id={reasonId} className="dc-disabled-reason">
                {reason}
            </div>
        </div>
    );
}
