import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App } from "./App";
import { AuthProvider } from "./auth/AuthProvider";
import { authMode } from "./config";
import "./styles.css";

const mode = authMode();
const root = createRoot(document.getElementById("root")!);
root.render(
  <StrictMode>
    {mode === "unconfigured" ? (
      <main>
        <p className="error">
          Auth0 is not configured: set VITE_AUTH0_DOMAIN, VITE_AUTH0_CLIENT_ID and VITE_AUTH0_AUDIENCE at build time.
        </p>
      </main>
    ) : (
      <AuthProvider mode={mode}>
        <App />
      </AuthProvider>
    )}
  </StrictMode>,
);
