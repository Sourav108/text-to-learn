import { createContext, useContext } from "react";

export interface AuthState {
  mode: "auth0" | "dev";
  /** True until the provider knows whether the user is signed in. */
  loading: boolean;
  signedIn: boolean;
  userLabel: string | null;
  /** Dev mode takes a name; Auth0 mode ignores it and redirects to Google sign-in. */
  signIn: (name?: string) => Promise<void>;
  signOut: () => void;
  /**
   * A bearer token for the API. `force` skips any cached token (after a 401). Called on every
   * request and every SSE (re)connect, so a long-lived page never sends an expired token.
   */
  getToken: (opts?: { force?: boolean }) => Promise<string>;
  error: string | null;
}

export const AuthContext = createContext<AuthState | null>(null);

export function useAuth(): AuthState {
  const auth = useContext(AuthContext);
  if (!auth) throw new Error("useAuth outside AuthProvider");
  return auth;
}
