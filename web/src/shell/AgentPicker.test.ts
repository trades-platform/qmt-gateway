import { describe, expect, it } from "vitest";

import type { AgentView } from "../api/types";
import { transportLabel } from "./AgentPicker";

describe("transportLabel", () => {
  it("tcp/npipe → TCP/PIPE；未知值和 null → null", () => {
    expect(transportLabel({ transport: "tcp" })).toBe("TCP");
    expect(transportLabel({ transport: "npipe" })).toBe("PIPE");
    expect(transportLabel({ transport: "zmq+tcp" } as unknown as Pick<AgentView, "transport">)).toBeNull();
    expect(transportLabel({ transport: null })).toBeNull();
  });
});
