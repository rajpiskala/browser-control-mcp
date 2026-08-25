import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const serverPath = fileURLToPath(new URL("../dist/server.js", import.meta.url));

async function getFreePort() {
  const server = net.createServer();
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  assert.equal(typeof address, "object");
  const port = address.port;
  await new Promise((resolve, reject) =>
    server.close((error) => (error ? reject(error) : resolve()))
  );
  return port;
}

function startServer(port, testHome, secret) {
  const child = spawn(process.execPath, [serverPath], {
    env: {
      ...process.env,
      EXTENSION_PORT: String(port),
      EXTENSION_SECRET: secret,
      HOME: testHome,
      USERPROFILE: testHome,
    },
    stdio: ["pipe", "pipe", "pipe"],
  });

  let stdout = "";
  let stderr = "";
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk) => {
    stdout += chunk;
  });
  child.stderr.on("data", (chunk) => {
    stderr += chunk;
  });

  return {
    child,
    getStdout: () => stdout,
    getStderr: () => stderr,
  };
}

async function waitForResponse(server, id, timeoutMs = 5_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    for (const line of server.getStdout().split(/\r?\n/)) {
      if (!line.trim()) continue;
      const message = JSON.parse(line);
      if (message.id === id) return message;
    }
    if (server.child.exitCode !== null) {
      throw new Error(
        `MCP server exited with ${server.child.exitCode}: ${server.getStderr()}`
      );
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`Timed out waiting for MCP response ${id}: ${server.getStderr()}`);
}

async function waitForAnyStderr(servers, pattern, timeoutMs = 5_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (servers.some((server) => pattern.test(server.getStderr()))) return;
    if (servers.some((server) => server.child.exitCode !== null)) {
      throw new Error(
        servers
          .map(
            (server) =>
              `exit=${server.child.exitCode} stderr=${server.getStderr()}`
          )
          .join("\n")
      );
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(
    `Timed out waiting for stderr ${pattern}: ${servers
      .map((server) => server.getStderr())
      .join("\n")}`
  );
}

function sendRequest(server, message) {
  server.child.stdin.write(`${JSON.stringify(message)}\n`);
}

async function stopServer(server) {
  if (server.child.exitCode !== null) return;
  server.child.stdin.end();
  await new Promise((resolve, reject) => {
    const timeout = setTimeout(
      () => reject(new Error("MCP server did not stop cleanly")),
      5_000
    );
    server.child.once("exit", () => {
      clearTimeout(timeout);
      resolve();
    });
  });
}

test("two simultaneous MCP sessions share one browser extension port", async () => {
  const port = process.env.BROWSER_MCP_TEST_PORT
    ? Number(process.env.BROWSER_MCP_TEST_PORT)
    : await getFreePort();
  const secret =
    process.env.BROWSER_MCP_TEST_SECRET ?? "multi-session-integration-test";
  const testHome = fs.mkdtempSync(
    path.join(os.tmpdir(), "browser-control-mcp-test-")
  );
  const first = startServer(port, testHome, secret);
  const second = startServer(port, testHome, secret);

  try {
    sendRequest(first, {
      jsonrpc: "2.0",
      id: 1,
      method: "initialize",
      params: {
        protocolVersion: "2025-06-18",
        capabilities: {},
        clientInfo: { name: "first-test-client", version: "1.0.0" },
      },
    });
    sendRequest(second, {
      jsonrpc: "2.0",
      id: 1,
      method: "initialize",
      params: {
        protocolVersion: "2025-06-18",
        capabilities: {},
        clientInfo: { name: "second-test-client", version: "1.0.0" },
      },
    });
    const [firstInit, secondInit] = await Promise.all([
      waitForResponse(first, 1),
      waitForResponse(second, 1),
    ]);
    assert.ok(firstInit.result, first.getStderr());
    assert.ok(secondInit.result, second.getStderr());

    sendRequest(second, {
      jsonrpc: "2.0",
      id: 2,
      method: "tools/list",
      params: {},
    });
    const toolsResponse = await waitForResponse(second, 2);
    assert.ok(
      toolsResponse.result.tools.some(
        (tool) => tool.name === "move-browser-tabs-to-window"
      )
    );
    await waitForAnyStderr([first, second], /forwarding browser tools/);
    assert.doesNotMatch(
      `${first.getStderr()}\n${second.getStderr()}`,
      /startup error|No live broker responded/
    );
    assert.equal(first.child.exitCode, null);
    assert.equal(second.child.exitCode, null);
  } finally {
    await stopServer(second);
    await stopServer(first);
    fs.rmSync(testHome, { recursive: true, force: true });
  }
});
