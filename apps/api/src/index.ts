import type { Server } from "node:http";
import { getHeapStatistics } from "node:v8";
import { createIngressProvider, ingressPort, unwrapEnvFromKeyManager } from "@rakazo/adapters";
import { deadlineSignal } from "@rakazo/core";
import { loadRootEnv } from "@rakazo/core/node/load-root-env";
import { stopOnShutdownSignals } from "@rakazo/core/node/shutdown-signals";

loadRootEnv();
await unwrapEnvFromKeyManager();

import { serve } from "@hono/node-server";
import { bestEffort, SERVICE_NAMES } from "@rakazo/logging";
import { createRootLogger } from "@rakazo/logging/axiom";
import { watchEventLoopStalls } from "@rakazo/logging/event-loop";
import { createApp } from "./app.js";
import { loadEnv } from "./env.js";
import { RUN_DRAIN_SIGNAL, trackConnections } from "./http/drain.js";
import { inboundOnly } from "./http/inbound-ingress.js";

const logger = await createRootLogger(SERVICE_NAMES.api);

function logMemory(phase: string) {
  const memory = process.memoryUsage();
  logger.info("api memory diagnostic", {
    phase,
    rss_mb: Math.round(memory.rss / 1024 / 1024),
    heap_used_mb: Math.round(memory.heapUsed / 1024 / 1024),
    heap_total_mb: Math.round(memory.heapTotal / 1024 / 1024),
    heap_limit_mb: Math.round(getHeapStatistics().heap_size_limit / 1024 / 1024),
    external_mb: Math.round(memory.external / 1024 / 1024),
    array_buffers_mb: Math.round(memory.arrayBuffers / 1024 / 1024),
  });
}

const stopStallWatch = watchEventLoopStalls("api.event_loop_stalled");
logMemory("before createApp");

const memoryDiagnostic = setInterval(() => logMemory("interval"), 10_000);
memoryDiagnostic.unref();

try {
  const env = loadEnv();
  const { app, stop, handleUpgrade, handleInboundUpgrade, warmPluginMarketplace } = await createApp(
    {
      ...env,
      logger,
    },
  );
  logMemory("after createApp");
  void bestEffort(
    "warm plugin marketplace",
    (async () => {
      logMemory("before marketplace warmup");
      try {
        await warmPluginMarketplace();
      } finally {
        logMemory("after marketplace warmup");
      }
    })(),
  );
  const server = serve({ fetch: app.fetch, port: env.port, hostname: env.apiHost }, () => {
    logger.info("api listening", { "http.host": env.apiHost, "http.port": env.port });
  });
  // Desktop apps hold an outbound socket so bots can reach the user's own computer, and phone
  // calls stream their audio in.
  if (handleUpgrade) server.on("upgrade", handleUpgrade);

  // A stop that hands runs back is killed 30 seconds after the signal; leave time for stop().
  const drain = trackConnections(server as Server);
  // Outlive the proxy's 2-minute idle reuse, or a request can hit a socket Node just closed.
  (server as Server).keepAliveTimeout = 125_000;

  // Opt-in: a second port that answers only inbound deliveries, for a public tunnel to forward to.
  const ingress = createIngressProvider();
  let drainIngress: ((graceMs: number) => Promise<void>) | undefined;
  if (ingress) {
    const port = ingressPort();
    const ingressServer = serve(
      { fetch: inboundOnly(app.fetch), port, hostname: env.apiHost },
      () => logger.info("inbound listener", { "http.port": port, provider: ingress.describe().id }),
    );
    if (handleInboundUpgrade) ingressServer.on("upgrade", handleInboundUpgrade);
    drainIngress = trackConnections(ingressServer as Server);
    const upstream = process.env.INGRESS_UPSTREAM_URL?.trim() || `http://127.0.0.1:${port}`;
    void bestEffort("publish inbound routes", ingress.publish(upstream, deadlineSignal(30_000)));
  }

  const deployDrain = new AbortController();
  let stopped: Promise<void> | undefined;
  const shutdown = (letRunsFinish: boolean) => {
    // Stopping at once claims no new run, even while ordinary requests finish. One without
    // letRunsFinish that arrives while the runs are draining ends the drain at once.
    if (stopped) {
      if (!letRunsFinish) {
        deployDrain.abort();
        void stop();
      }
      return stopped;
    }
    stopStallWatch();
    stopped = (async () => {
      const connectionsClosed = Promise.all([
        drain(20_000, letRunsFinish ? deployDrain.signal : undefined),
        drainIngress?.(20_000),
      ]).then(() => undefined);
      await stop({ letRunsFinish, connectionsClosed });
      await logger.flush({ timeoutMs: 2_000 });
      // A stalled cache operation can still own a pool socket after the shutdown deadline.
      process.exit();
    })();
    return stopped;
  };
  stopOnShutdownSignals(() => shutdown(false));
  // Sent only by a deploy that has already started the next API and waits for this one to exit:
  // stop taking requests at once, but let the chat turns running here end first.
  process.on(RUN_DRAIN_SIGNAL, () => void shutdown(true));
} catch (error) {
  logger.error("api startup failed", error);
  await logger.flush({ timeoutMs: 2_000 });
  process.exit(1);
}
