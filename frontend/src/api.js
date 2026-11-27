const j = async (url, opt) => {
  const r = await fetch(url, {
    headers: { "Content-Type": "application/json" },
    ...opt,
  });
  return r.json();
};

export const api = {
  health: () => j("/api/健康"),
  images: () => j("/api/镜像"),
  advancePull: (id) => j(`/api/镜像/${id}/推进拉取`, { method: "POST" }),
  pods: () => j("/api/舱体"),
  orders: () => j("/api/启停单"),
  createOrder: (body) => j("/api/启停单", { method: "POST", body: JSON.stringify(body) }),
  probes: () => j("/api/探针"),
  setProbe: (podId, body) => j(`/api/探针/${podId}`, { method: "POST", body: JSON.stringify(body) }),
  quota: () => j("/api/配额"),
  policy: () => j("/api/重启策"),
  setPolicy: (body) => j("/api/重启策", { method: "POST", body: JSON.stringify(body) }),
  align: () => j("/api/对读"),
  settings: () => j("/api/舱规"),
  events: () => j("/api/事件"),
  raceEvidence: (podId) => j(`/api/竞态证据?pod_id=${encodeURIComponent(podId)}`),
  raceVerify: (podId) => j(`/api/竞态核验/${podId}`),
  raceEvidenceAll: () => j("/api/竞态证据"),
  collideShutdownProbe: (body) =>
    j("/api/竞态/同舱对砸", { method: "POST", body: JSON.stringify(body) }),
  drillStackTimeout: (body) =>
    j("/api/竞态/栈超时演练", { method: "POST", body: JSON.stringify(body) }),
  rollbackDoubleTrace: (podId) =>
    j(`/api/竞态/${podId}/回滚双痕迹`, { method: "POST", body: JSON.stringify({}) }),
  replayFingerprint: (podId) =>
    j(`/api/指纹格/${podId}/重放`, { method: "POST" }),
};
