import {
  AuthOrchestrationReadScope,
  EnvironmentHttpApi,
  PullRequestDiffResult,
} from "@t3tools/contracts";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";
import { HttpApiSchemaError } from "effect/http-api/HttpApiError";

import { annotateEnvironmentRequest, requireEnvironmentScope } from "../auth/http.ts";
import { traceLocalHandlerWork } from "../cloud/traceRelayRequest.ts";
import { matchesIfNoneMatch } from "../httpConditional.ts";
import * as PullRequestService from "./PullRequestService.ts";

const encodePullRequestDiffJson = Schema.encodeEffect(
  Schema.fromJsonString(Schema.toCodecJson(PullRequestDiffResult)),
);

// Large patches benefit from HTTP compression and flow control.
export const layer = HttpApiBuilder.group(
  EnvironmentHttpApi,
  "pullRequests",
  Effect.fnUntraced(function* (handlers) {
    const pullRequests = yield* PullRequestService.PullRequestService;
    const digest = yield* Digest.Digest;
    return handlers.handle(
      "diff",
      Effect.fn("environment.pullRequests.diff")(function* (args) {
        yield* annotateEnvironmentRequest(args.endpoint.name);
        yield* requireEnvironmentScope(AuthOrchestrationReadScope);
        const diff = yield* pullRequests.diff(args.payload).pipe(traceLocalHandlerWork);
        const json = yield* encodePullRequestDiffJson(diff).pipe(
          Effect.catch((cause) => Effect.die(new HttpApiSchemaError({ kind: "Body", cause }))),
        );
        const hash = yield* digest.digestHex(Digest.sha256, new TextEncoder().encode(json));
        const etag = `W/"prd-${hash.slice(0, 32)}"`;
        if (matchesIfNoneMatch(args.request.headers["if-none-match"], etag)) {
          return HttpServerResponse.empty({
            status: 304,
            headers: { etag, vary: "Accept-Encoding" },
          });
        }
        return HttpServerResponse.text(json, {
          contentType: "application/json",
          headers: { etag },
        });
      }),
    );
  }),
);
