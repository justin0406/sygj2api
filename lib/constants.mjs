// lib/constants.mjs — server.mjs 与 ask.mjs 共享的零依赖常量。

/**
 * 所有「轮次已结束但不是正常完成」的失败终态。
 * server.mjs 的 finishTurn / teardownTurn / shutdown 用这里的常量置终态；
 * ask.mjs 的 result / --wait 用派生集合 TERMINAL_FAILED 判断停止轮询。
 * 新增失败终态只改这一处（旧版 ask.mjs 手抄一份，server 新增终态时会漏，导致 result 空转到超时）。
 */
export const FAILED_STATUS = Object.freeze({
  ERROR: "error",
  TIMEOUT: "timeout",
  MAX_TURN: "max_turn",
  INTERACTION_TIMEOUT: "interaction_timeout",
  CLIENT_CLOSED: "client_closed",
  CDP_LOST: "cdp_lost",
  DISPATCH_FAILED: "dispatch_failed",
});

/** 失败终态集合（由 FAILED_STATUS 派生，两侧不会再漂移）。 */
export const TERMINAL_FAILED = new Set(Object.values(FAILED_STATUS));
