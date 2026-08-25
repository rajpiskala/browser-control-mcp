import WebSocket from "ws";
import type {
  ExtensionMessage,
  BrowserTab,
  BrowserHistoryItem,
  ServerMessage,
  TabContentExtensionMessage,
  ServerMessageRequest,
  ExtensionError,
} from "@browser-control-mcp/common";
import { isPortInUse } from "./util";
import * as crypto from "crypto";
import type { BrowserApiOperation } from "./browser-operations";
import {
  BROKER_PROTOCOL_VERSION,
  type BrokerIdentity,
  type BrokerInfo,
  clearBrokerInfo,
  createBrokerIdentity,
  createBrokerServer,
  createBrokerToken,
  forwardToBroker,
  getBrokerSocketPath,
  pingBroker,
  readBrokerInfo,
  releaseBrokerElectionLock,
  tryAcquireBrokerElectionLock,
  writeBrokerInfo,
} from "./singleton-broker";

const WS_DEFAULT_PORT = 8089;
const EXTENSION_RESPONSE_TIMEOUT_MS = 1000;
const TAB_MOVE_TIMEOUT_MS = 15_000;
const BROKER_REQUEST_TIMEOUT_MS = 20_000;
const BROKER_ELECTION_TIMEOUT_MS = 5_000;
const BROKER_ELECTION_POLL_MS = 50;

interface ExtensionRequestResolver<T extends ExtensionMessage["resource"]> {
  resource: T;
  resolve: (value: Extract<ExtensionMessage, { resource: T }>) => void;
  reject: (reason?: string) => void;
}

export class BrowserAPI {
  private ws: WebSocket | null = null;
  private extensionSockets: Set<WebSocket> = new Set();
  private wsServers: WebSocket.Server[] = [];
  private sharedSecret: string | null = null;
  private unavailableReason: string | null = null;
  private brokerIdentity: BrokerIdentity | null = null;
  private brokerInfo: BrokerInfo | null = null;
  private brokerServer: ReturnType<typeof createBrokerServer> | null = null;
  private selectedPort: number | null = null;

  // Map to persist the request to the extension. It maps the request correlationId
  // to a resolver, fulfulling a promise created when sending a message to the extension.
  private extensionRequestMap: Map<
    string,
    ExtensionRequestResolver<ExtensionMessage["resource"]>
  > = new Map();

  async init() {
    const { secret, port } = readConfig();
    if (!secret) {
      throw new Error(
        "EXTENSION_SECRET env var missing. See the extension's options page."
      );
    }
    this.sharedSecret = secret;
    const identity = createBrokerIdentity({ port, extensionSecret: secret });
    this.brokerIdentity = identity;
    this.selectedPort = port;

    await this.initializeBroker(identity, port);
  }

  private async initializeBroker(
    identity: BrokerIdentity,
    port: number
  ): Promise<void> {
    const deadline = Date.now() + BROKER_ELECTION_TIMEOUT_MS;

    while (Date.now() < deadline) {
      const existingBroker = await this.readLiveBroker(identity);
      if (existingBroker) {
        this.useForwardingBroker(identity, existingBroker);
        return;
      }

      const electionLock = tryAcquireBrokerElectionLock(identity);
      if (electionLock) {
        try {
          const brokerAfterLock = await this.readLiveBroker(identity);
          if (brokerAfterLock) {
            this.useForwardingBroker(identity, brokerAfterLock);
            return;
          }

          if (!(await isPortInUse(port))) {
            await this.becomeLeader(identity, port);
            return;
          }
        } finally {
          releaseBrokerElectionLock(electionLock);
        }
      }

      await new Promise<void>((resolve) =>
        setTimeout(resolve, BROKER_ELECTION_POLL_MS)
      );
    }

    this.unavailableReason =
      `browser-control: port ${port} is already in use, but no live broker became available ` +
      `within ${BROKER_ELECTION_TIMEOUT_MS}ms. Close the process holding the port and restart this MCP session.`;
    console.error(this.unavailableReason);
  }

  private async readLiveBroker(
    identity: BrokerIdentity
  ): Promise<BrokerInfo | null> {
    const brokerInfo = readBrokerInfo(identity);
    if (!brokerInfo) {
      return null;
    }

    const isLive = await pingBroker({
      socketPath: brokerInfo.socketPath,
      token: brokerInfo.token,
      timeoutMs: 1000,
    });
    return isLive ? brokerInfo : null;
  }

  private useForwardingBroker(
    identity: BrokerIdentity,
    brokerInfo: BrokerInfo
  ): void {
    this.brokerInfo = brokerInfo;
    this.unavailableReason = null;
    console.error(
      `browser-control: forwarding browser tools for ${identity.id} to broker process ${brokerInfo.pid}`
    );
  }

  async close(): Promise<void> {
    if (this.brokerInfo?.pid === process.pid) {
      clearBrokerInfo(this.brokerInfo);
    }

    await Promise.all(
      [...this.extensionSockets].map(
        (socket) =>
          new Promise<void>((resolve) => {
            if (socket.readyState === WebSocket.CLOSED) {
              resolve();
              return;
            }
            socket.once("close", () => resolve());
            socket.close(1001, "browser-control broker shutting down");
          })
      )
    );
    this.extensionSockets.clear();
    this.ws = null;

    try {
      await this.brokerServer?.close();
    } catch (error) {
      console.error("Failed to close browser-control broker", error);
    }
    this.brokerServer = null;

    await Promise.all(
      this.wsServers.map(
        (wsServer) =>
          new Promise<void>((resolve) => {
            wsServer.close(() => resolve());
          })
      )
    );
    this.wsServers = [];
  }

  private async becomeLeader(
    identity: BrokerIdentity,
    port: number
  ): Promise<void> {
    // Bind explicitly to both loopback addresses so Firefox connects regardless of how
    // it resolves "localhost". On Linux, getaddrinfo("localhost") often returns ::1
    // before 127.0.0.1; binding only to "localhost" then yields an IPv6-only listener
    // and IPv4 connect attempts get refused. Listening on 127.0.0.1 *and* ::1 keeps
    // the server loopback-only (unlike "::"/"0.0.0.0", which would expose external
    // interfaces), while accepting both IPv4 and IPv6 clients.
    const hosts = process.env.CONTAINERIZED ? ["0.0.0.0"] : ["127.0.0.1", "::1"];

    for (const host of hosts) {
      const wsServer = new WebSocket.Server({ host, port });

      console.error(`Starting WebSocket server on ${host}:${port}`);
      wsServer.on("connection", async (connection) => {
        this.ws = connection;
        this.extensionSockets.add(connection);

        console.error("WebSocket connection established on port", port);

        this.ws.on("message", (message) => {
          const decoded = JSON.parse(message.toString());
          if (isErrorMessage(decoded)) {
            this.handleExtensionError(decoded);
            return;
          }
          const signature = this.createSignature(JSON.stringify(decoded.payload));
          if (signature !== decoded.signature) {
            console.error("Invalid message signature");
            return;
          }
          this.handleDecodedExtensionMessage(decoded.payload);
        });

        this.ws.on("close", () => {
          this.extensionSockets.delete(connection);
          if (this.ws === connection) {
            this.ws = null;
          }
        });
      });
      wsServer.on("error", (error) => {
        console.error(`WebSocket server error on ${host}:${port}:`, error);
      });

      this.wsServers.push(wsServer);
    }

    const token = createBrokerToken();
    const socketPath = getBrokerSocketPath(identity);
    const info: BrokerInfo = {
      pid: process.pid,
      identity,
      socketPath,
      token,
      protocolVersion: BROKER_PROTOCOL_VERSION,
      startedAt: Date.now(),
    };

    this.brokerServer = createBrokerServer({
      socketPath,
      token,
      handleOperation: (operation, args) =>
        this.dispatchOperation(operation, args),
    });
    await this.brokerServer.start();
    writeBrokerInfo(info);
    this.brokerInfo = info;
    this.unavailableReason = null;
  }

  getSelectedPort() {
    return this.wsServers[0]?.options.port ?? this.selectedPort ?? undefined;
  }

  async openTab(url: string): Promise<number | undefined> {
    if (this.isForwarding()) {
      return (await this.forwardOperation("openTab", [url])) as
        | number
        | undefined;
    }

    const correlationId = this.sendMessageToExtension({
      cmd: "open-tab",
      url,
    });
    const message = await this.waitForResponse(correlationId, "opened-tab-id");
    return message.tabId;
  }

  async closeTabs(tabIds: number[]) {
    if (this.isForwarding()) {
      await this.forwardOperation("closeTabs", [tabIds]);
      return;
    }

    const correlationId = this.sendMessageToExtension({
      cmd: "close-tabs",
      tabIds,
    });
    await this.waitForResponse(correlationId, "tabs-closed");
  }

  async getTabList(): Promise<BrowserTab[]> {
    if (this.isForwarding()) {
      return (await this.forwardOperation("getTabList", [])) as BrowserTab[];
    }

    const correlationId = this.sendMessageToExtension({
      cmd: "get-tab-list",
    });
    const message = await this.waitForResponse(correlationId, "tabs");
    return message.tabs;
  }

  async getBrowserRecentHistory(
    searchQuery?: string
  ): Promise<BrowserHistoryItem[]> {
    if (this.isForwarding()) {
      return (await this.forwardOperation("getBrowserRecentHistory", [
        searchQuery,
      ])) as BrowserHistoryItem[];
    }

    const correlationId = this.sendMessageToExtension({
      cmd: "get-browser-recent-history",
      searchQuery,
    });
    const message = await this.waitForResponse(correlationId, "history");
    return message.historyItems;
  }

  async getTabContent(
    tabId: number,
    offset: number
  ): Promise<TabContentExtensionMessage> {
    if (this.isForwarding()) {
      return (await this.forwardOperation("getTabContent", [
        tabId,
        offset,
      ])) as TabContentExtensionMessage;
    }

    const correlationId = this.sendMessageToExtension({
      cmd: "get-tab-content",
      tabId,
      offset,
    });
    return await this.waitForResponse(correlationId, "tab-content");
  }

  async reorderTabs(tabOrder: number[]): Promise<number[]> {
    if (this.isForwarding()) {
      return (await this.forwardOperation("reorderTabs", [tabOrder])) as number[];
    }

    const correlationId = this.sendMessageToExtension({
      cmd: "reorder-tabs",
      tabOrder,
    });
    const message = await this.waitForResponse(correlationId, "tabs-reordered");
    return message.tabOrder;
  }

  async findHighlight(tabId: number, queryPhrase: string): Promise<number> {
    if (this.isForwarding()) {
      return (await this.forwardOperation("findHighlight", [
        tabId,
        queryPhrase,
      ])) as number;
    }

    const correlationId = this.sendMessageToExtension({
      cmd: "find-highlight",
      tabId,
      queryPhrase,
    });
    const message = await this.waitForResponse(
      correlationId,
      "find-highlight-result"
    );
    return message.noOfResults;
  }

  async groupTabs(
    tabIds: number[],
    isCollapsed: boolean,
    groupColor: string,
    groupTitle: string
  ): Promise<number> {
    if (this.isForwarding()) {
      return (await this.forwardOperation("groupTabs", [
        tabIds,
        isCollapsed,
        groupColor,
        groupTitle,
      ])) as number;
    }

    const correlationId = this.sendMessageToExtension({
      cmd: "group-tabs",
      tabIds,
      isCollapsed,
      groupColor,
      groupTitle,
    });
    const message = await this.waitForResponse(correlationId, "new-tab-group");
    return message.groupId;
  }

  async moveTabsToWindow(
    tabIds: number[],
    windowId?: number
  ): Promise<{ windowId: number; tabIds: number[] }> {
    if (this.isForwarding()) {
      return (await this.forwardOperation("moveTabsToWindow", [
        tabIds,
        windowId,
      ])) as { windowId: number; tabIds: number[] };
    }

    const correlationId = this.sendMessageToExtension({
      cmd: "move-tabs-to-window",
      tabIds,
      windowId,
    });
    const message = await this.waitForResponse(
      correlationId,
      "tabs-moved-to-window",
      TAB_MOVE_TIMEOUT_MS
    );
    return { windowId: message.windowId, tabIds: message.tabIds };
  }

  private isForwarding(): boolean {
    return Boolean(this.brokerInfo && this.brokerInfo.pid !== process.pid);
  }

  private async forwardOperation(
    operation: BrowserApiOperation,
    args: unknown[]
  ): Promise<unknown> {
    if (!this.brokerInfo) {
      throw new Error("Browser broker forwarding is not initialized");
    }

    try {
      return await this.forwardToCurrentBroker(operation, args);
    } catch {
      await this.recoverBrokerConnection();
      if (this.isForwarding()) {
        return await this.forwardToCurrentBroker(operation, args);
      }
      return await this.dispatchOperation(operation, args);
    }
  }

  private async forwardToCurrentBroker(
    operation: BrowserApiOperation,
    args: unknown[]
  ): Promise<unknown> {
    if (!this.brokerInfo) {
      throw new Error("Browser broker forwarding is not initialized");
    }

    return await forwardToBroker({
      socketPath: this.brokerInfo.socketPath,
      token: this.brokerInfo.token,
      operation,
      args,
      timeoutMs: BROKER_REQUEST_TIMEOUT_MS,
    });
  }

  private async recoverBrokerConnection(): Promise<void> {
    if (!this.brokerIdentity || !this.selectedPort) {
      throw new Error("Browser broker identity is not initialized");
    }

    this.brokerInfo = null;
    this.unavailableReason = null;
    await this.initializeBroker(this.brokerIdentity, this.selectedPort);

    if (!this.brokerInfo) {
      throw new Error(
        this.unavailableReason ?? "Browser broker recovery did not complete"
      );
    }
  }

  private async dispatchOperation(
    operation: BrowserApiOperation,
    args: unknown[]
  ): Promise<unknown> {
    switch (operation) {
      case "openTab":
        return await this.openTab(args[0] as string);
      case "closeTabs":
        return await this.closeTabs(args[0] as number[]);
      case "getTabList":
        return await this.getTabList();
      case "getBrowserRecentHistory":
        return await this.getBrowserRecentHistory(args[0] as string | undefined);
      case "getTabContent":
        return await this.getTabContent(args[0] as number, args[1] as number);
      case "reorderTabs":
        return await this.reorderTabs(args[0] as number[]);
      case "findHighlight":
        return await this.findHighlight(args[0] as number, args[1] as string);
      case "groupTabs":
        return await this.groupTabs(
          args[0] as number[],
          args[1] as boolean,
          args[2] as string,
          args[3] as string
        );
      case "moveTabsToWindow":
        return await this.moveTabsToWindow(
          args[0] as number[],
          args[1] as number | undefined
        );
      default: {
        const exhaustiveCheck: never = operation;
        throw new Error(`Unsupported browser operation: ${exhaustiveCheck}`);
      }
    }
  }

  private createSignature(payload: string): string {
    if (!this.sharedSecret) {
      throw new Error("Shared secret not initialized");
    }
    const hmac = crypto.createHmac("sha256", this.sharedSecret);
    hmac.update(payload);
    return hmac.digest("hex");
  }

  private sendMessageToExtension(message: ServerMessage): string {
    if (this.unavailableReason) {
      throw new Error(this.unavailableReason);
    }

    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
      throw new Error("WebSocket is not open");
    }

    const correlationId = Math.random().toString(36).substring(2);
    const req: ServerMessageRequest = { ...message, correlationId };
    const payload = JSON.stringify(req);
    const signature = this.createSignature(payload);
    const signedMessage = {
      payload: req,
      signature: signature,
    };

    // Send the signed message to the extension
    this.ws.send(JSON.stringify(signedMessage));

    return correlationId;
  }

  private handleDecodedExtensionMessage(decoded: ExtensionMessage) {
    const { correlationId } = decoded;
    const pendingRequest = this.extensionRequestMap.get(correlationId);
    if (!pendingRequest) {
      console.error("No pending request for correlation ID", correlationId);
      return;
    }
    const { resolve, resource } = pendingRequest;
    if (resource !== decoded.resource) {
      console.error("Resource mismatch:", resource, decoded.resource);
      return;
    }
    this.extensionRequestMap.delete(correlationId);
    resolve(decoded);
  }

  private handleExtensionError(decoded: ExtensionError) {
    const { correlationId, errorMessage } = decoded;
    const pendingRequest = this.extensionRequestMap.get(correlationId);
    if (!pendingRequest) {
      console.error("No pending request for correlation ID", correlationId);
      return;
    }
    const { reject } = pendingRequest;
    this.extensionRequestMap.delete(correlationId);
    reject(errorMessage);
  }

  private async waitForResponse<T extends ExtensionMessage["resource"]>(
    correlationId: string,
    resource: T,
    timeoutMs: number = EXTENSION_RESPONSE_TIMEOUT_MS
  ): Promise<Extract<ExtensionMessage, { resource: T }>> {
    return new Promise<Extract<ExtensionMessage, { resource: T }>>(
      (resolve, reject) => {
        this.extensionRequestMap.set(correlationId, {
          resolve: resolve as (value: ExtensionMessage) => void,
          resource,
          reject,
        });
        setTimeout(() => {
          this.extensionRequestMap.delete(correlationId);
          reject("Timed out waiting for response");
        }, timeoutMs);
      }
    );
  }
}

function readConfig() {
  return {
    secret: process.env.EXTENSION_SECRET,
    port: process.env.EXTENSION_PORT
      ? parseInt(process.env.EXTENSION_PORT, 10)
      : WS_DEFAULT_PORT,
  };
}

export function isErrorMessage(message: any): message is ExtensionError {
  return (
    message.errorMessage !== undefined && message.correlationId !== undefined
  );
}
