/** Build-time configuration (Vite env). */
export const config = {
  apiBase: "/api",
  auth0: {
    domain: import.meta.env.VITE_AUTH0_DOMAIN as string | undefined,
    clientId: import.meta.env.VITE_AUTH0_CLIENT_ID as string | undefined,
    audience: import.meta.env.VITE_AUTH0_AUDIENCE as string | undefined,
    connection: (import.meta.env.VITE_AUTH0_CONNECTION as string | undefined) || "google-oauth2",
  },
};

/** Auth0 when it is configured; otherwise dev sign-in, which exists only on the dev server. */
export type AuthMode = "auth0" | "dev" | "unconfigured";

export function authMode(): AuthMode {
  const { domain, clientId, audience } = config.auth0;
  if (domain && clientId && audience) return "auth0";
  return import.meta.env.DEV ? "dev" : "unconfigured";
}
