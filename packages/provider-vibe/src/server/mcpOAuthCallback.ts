import { ProviderMcpSignInError } from "@t3tools/contracts/provider";
import { oauthCallbackUrl } from "@t3tools/shared/oauthCallback";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";

const LOOPBACK_HOSTNAMES = new Set(["127.0.0.1", "localhost", "[::1]"]);

/** A sign-in Vibe started, waiting for its callback page on this machine to be opened. */
export interface PendingMcpSignIn {
  readonly redirectUri: string;
  readonly state: string;
  readonly succeeded: Deferred.Deferred<boolean>;
}

/**
 * Hands a pasted callback address to the listener Vibe opened on its own machine, then waits for
 * Vibe to say whether the server took the sign-in.
 */
export const relayMcpOAuthCallback = Effect.fn("relayMcpOAuthCallback")(function* (input: {
  readonly server: string;
  readonly callbackUrl: string;
  readonly signIn: PendingMcpSignIn;
}) {
  const { server, signIn } = input;
  const fail = (detail: string) => new ProviderMcpSignInError({ server, detail });
  // A browser on this machine may already have opened the agent's callback page.
  let delivered = true;
  if (!(yield* Deferred.isDone(signIn.succeeded))) {
    const callback = yield* Effect.try({
      try: () => oauthCallbackUrl(input.callbackUrl, signIn.redirectUri, signIn.state),
      catch: () =>
        fail(
          "That address isn't from this sign-in. Paste the address your browser went to after you approved.",
        ),
    });
    if (!LOOPBACK_HOSTNAMES.has(callback.hostname)) {
      return yield* fail(
        `Vibe takes this sign-in at ${callback.host}. Finish it in a browser that can reach that address.`,
      );
    }
    // Vibe listens on the machine it runs on, which may not be the browser's. Its
    // listener closes once a browser reached it, so a refused request can still win.
    delivered = yield* HttpClient.get(callback).pipe(
      Effect.provide(FetchHttpClient.layer),
      Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
      Effect.provideService(HttpClient.TracerPropagationEnabled, false),
      // A request span would record the address, which holds the code and state.
      Effect.provideService(HttpClient.TracerDisabledWhen, () => true),
      Effect.timeout("10 seconds"),
      Effect.as(true),
      Effect.orElseSucceed(() => false),
    );
  }
  return yield* Deferred.await(signIn.succeeded).pipe(
    Effect.timeoutOrElse({
      duration: delivered ? "30 seconds" : "2 seconds",
      orElse: () =>
        Effect.fail(
          fail(
            delivered
              ? `Vibe didn't finish the sign-in to ${server}. Start again.`
              : `Vibe didn't take the sign-in to ${server}. Start again.`,
          ),
        ),
    }),
  );
});
