import { Auth0Provider, useAuth0 } from "@auth0/auth0-react";
import { useCallback, useMemo, useRef, useState, type ReactNode } from "react";
import { config, type AuthMode } from "../config";
import { AuthContext, type AuthState } from "./auth";

export function AuthProvider({ mode, children }: { mode: Exclude<AuthMode, "unconfigured">; children: ReactNode }) {
  if (mode === "auth0") {
    const { domain, clientId, audience, connection } = config.auth0;
    return (
      <Auth0Provider
        domain={domain!}
        clientId={clientId!}
        authorizationParams={{ redirect_uri: window.location.origin, audience, connection }}
        // Rotating refresh tokens: silent renewal without third-party cookies (enable rotation on
        // the Auth0 application). Tokens stay in memory, so a reload goes through Auth0 again.
        useRefreshTokens
        useRefreshTokensFallback
      >
        <Auth0Bridge>{children}</Auth0Bridge>
      </Auth0Provider>
    );
  }
  return <DevAuth>{children}</DevAuth>;
}

function Auth0Bridge({ children }: { children: ReactNode }) {
  const { isLoading, isAuthenticated, user, loginWithRedirect, logout, getAccessTokenSilently, error } = useAuth0();
  const getToken = useCallback(
    async (opts?: { force?: boolean }) => {
      const token = await getAccessTokenSilently(opts?.force ? { cacheMode: "off" } : {});
      if (!token) throw new Error("no access token");
      return token;
    },
    [getAccessTokenSilently],
  );
  const value = useMemo<AuthState>(
    () => ({
      mode: "auth0",
      loading: isLoading,
      signedIn: isAuthenticated,
      userLabel: user?.email ?? user?.name ?? null,
      signIn: () => loginWithRedirect(),
      signOut: () => logout({ logoutParams: { returnTo: window.location.origin } }),
      getToken,
      error: error?.message ?? null,
    }),
    [isLoading, isAuthenticated, user, loginWithRedirect, logout, getToken, error],
  );
  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

const DEV_USER_KEY = "ttl.devUser";

/** Seconds since the epoch at which a JWT expires (its `exp`), or 0 if unreadable. */
export function tokenExpiry(token: string): number {
  try {
    const payload = token.split(".")[1] ?? "";
    const json = atob(payload.replace(/-/g, "+").replace(/_/g, "/"));
    const exp = (JSON.parse(json) as { exp?: unknown }).exp;
    return typeof exp === "number" ? exp : 0;
  } catch {
    return 0;
  }
}

/** Dev sign-in: tokens from the Vite dev server's /dev-auth/token (see dev/devAuth.ts). */
function DevAuth({ children }: { children: ReactNode }) {
  const [name, setName] = useState<string | null>(() => localStorage.getItem(DEV_USER_KEY));
  const [error, setError] = useState<string | null>(null);
  const cached = useRef<{ name: string; token: string } | null>(null);

  const mint = useCallback(async (who: string) => {
    const res = await fetch("/dev-auth/token", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ name: who }),
    });
    const body = (await res.json().catch(() => ({}))) as { accessToken?: string; detail?: string };
    if (!res.ok || !body.accessToken) throw new Error(body.detail ?? `dev sign-in failed (HTTP ${res.status})`);
    cached.current = { name: who, token: body.accessToken };
    return body.accessToken;
  }, []);

  const getToken = useCallback(
    async (opts?: { force?: boolean }) => {
      if (!name) throw new Error("not signed in");
      const c = cached.current;
      // Tokens live 10 minutes; renew a minute early.
      if (!opts?.force && c && c.name === name && tokenExpiry(c.token) - 60 > Date.now() / 1000) return c.token;
      return mint(name);
    },
    [name, mint],
  );

  const value = useMemo<AuthState>(
    () => ({
      mode: "dev",
      loading: false,
      signedIn: name !== null,
      userLabel: name ? `dev|${name}` : null,
      signIn: async (who?: string) => {
        const n = (who ?? "").trim().toLowerCase();
        setError(null);
        try {
          await mint(n);
          localStorage.setItem(DEV_USER_KEY, n);
          setName(n);
        } catch (e) {
          setError(e instanceof Error ? e.message : String(e));
        }
      },
      signOut: () => {
        localStorage.removeItem(DEV_USER_KEY);
        cached.current = null;
        setName(null);
      },
      getToken,
      error,
    }),
    [name, mint, getToken, error],
  );
  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}
