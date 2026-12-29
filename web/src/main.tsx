import '@fontsource/jetbrains-mono/400.css';
import '@fontsource/jetbrains-mono/500.css';
import '@fontsource/jetbrains-mono/700.css';
import './styles/tokens.css';

import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';

import { App } from './App';

// Mounts the root React application into the #root DOM container.
function mountApp(): void {
    const rootElement = document.getElementById('root');
    if (rootElement === null) {
        throw new Error('Root container #root not found in document.');
    }

    createRoot(rootElement).render(
        <StrictMode>
            <App />
        </StrictMode>,
    );
}

mountApp();
