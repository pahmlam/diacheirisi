import '@testing-library/jest-dom/vitest';

if (typeof globalThis.ResizeObserver === 'undefined') {
    class ResizeObserverPolyfill implements ResizeObserver {
        observe(): void {}
        unobserve(): void {}
        disconnect(): void {}
    }
    globalThis.ResizeObserver = ResizeObserverPolyfill;
}

if (typeof globalThis.DOMMatrixReadOnly === 'undefined') {
    class DOMMatrixReadOnlyPolyfill {
        public m11 = 1;
        public m22 = 1;
        public m41 = 0;
        public m42 = 0;
    }
    globalThis.DOMMatrixReadOnly = DOMMatrixReadOnlyPolyfill as unknown as typeof DOMMatrixReadOnly;
}
