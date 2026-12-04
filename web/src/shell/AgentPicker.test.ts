import { describe, expect, it } from "vitest";

import { transportLabel } from "./AgentPicker";

describe("transportLabel", () => {
  it("tcp/zmq+tcp/npipe → TCP/ZMQ/PIPE；null → null", () => {
    expect(transportLabel({ transport: "tcp" })).toBe("TCP");
    expect(transportLabel({ transport: "zmq+tcp" })).toBe("ZMQ");
    expect(transportLabel({ transport: "npipe" })).toBe("PIPE");
    expect(transportLabel({ transport: null })).toBeNull();
  });
});
