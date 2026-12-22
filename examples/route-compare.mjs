// SPDX-License-Identifier: MIT
// Copyright (c) 2026 DongLiKVK. See LICENSE in this directory.
// Usage: node examples/route-compare.mjs [path-to-axon]
import { execFileSync } from "node:child_process";

const executable = process.argv[2] ?? "axon";
const output = execFileSync(executable, ["route", "compare", "--json"], {
  encoding: "utf8",
  stdio: ["ignore", "pipe", "inherit"],
});
const report = JSON.parse(output);
if (!report.ok || !report.isMockOfflineTrace) {
  throw new Error("Expected an offline comparison from AXON.");
}

console.log(report.disclaimer);
for (const result of [report.baseline, report.candidate]) {
  const { strategy, totalTasks, finalDeliveredCount, unknownOutcomeTasks } = result;
  console.log(`${strategy} — ${finalDeliveredCount}/${totalTasks} delivered, ${unknownOutcomeTasks} unknown`);
}
