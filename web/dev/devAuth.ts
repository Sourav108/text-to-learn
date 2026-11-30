import { execFile } from "node:child_process";
import { existsSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { Plugin } from "vite";

/**
 * Dev-only sign-in for the local compose stack, which has no Auth0 tenant.
 *
 * `POST /dev-auth/token {"name": "alice"}` returns an RS256 access token for `dev|alice`, minted
 * by deploy/compose/e2e/jwt.sh with the throwaway key whose JWKS the compose e2e override serves
 * (the API runs its production JwtDecoder against it). The private key stays on this machine: the
 * browser only ever sees tokens, never the key.
 *
 * Registered only by `vite` (serve), never in a build. It mints a token for any name, so it is as
 * open as the dev server itself: keep that on localhost (Vite's default).
 */
export function devAuth(): Plugin {
  const root = resolve(dirname(fileURLToPath(import.meta.url)), "../..");
  const jwtSh = resolve(root, "deploy/compose/e2e/jwt.sh");
  const key = resolve(root, "deploy/compose/e2e/.keys/key.pem");

  return {
    name: "ttl-dev-auth",
    apply: "serve",
    configureServer(server) {
      server.middlewares.use("/dev-auth/token", (req, res) => {
        const reply = (status: number, body: unknown) => {
          res.statusCode = status;
          res.setHeader("Content-Type", "application/json");
          res.setHeader("Cache-Control", "no-store");
          res.end(JSON.stringify(body));
        };
        if (req.method !== "POST") {
          reply(405, { detail: "POST only" });
          return;
        }
        let raw = "";
        req.on("data", (chunk: Buffer) => {
          raw += chunk.toString();
          if (raw.length > 1024) req.destroy();
        });
        req.on("end", () => {
          let name: unknown;
          try {
            name = (JSON.parse(raw) as { name?: unknown }).name;
          } catch {
            reply(400, { detail: "body must be JSON" });
            return;
          }
          if (typeof name !== "string" || !/^[a-z0-9_-]{1,40}$/.test(name)) {
            reply(400, { detail: "name: 1-40 of a-z, 0-9, _ or -" });
            return;
          }
          if (!existsSync(key)) {
            reply(503, {
              detail:
                "No dev signing key. Run deploy/compose/e2e/jwt.sh keys, then start compose with the e2e override (see web/README.md).",
            });
            return;
          }
          // execFile, not a shell: the name is passed as one argument.
          execFile(jwtSh, ["token", `dev|${name}`], { timeout: 5000 }, (err, stdout, stderr) => {
            if (err) {
              reply(500, { detail: `jwt.sh failed: ${stderr || err.message}` });
              return;
            }
            reply(200, { accessToken: stdout.trim(), sub: `dev|${name}` });
          });
        });
      });
    },
  };
}
