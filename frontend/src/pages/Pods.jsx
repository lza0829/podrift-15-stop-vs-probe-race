import React, { useEffect, useState } from "react";
import { api } from "../api";

const probeClass = (color) => (color === "绿" ? "ok" : color === "灰" ? "muted" : "bad");

export default function Pods() {
  const [rows, setRows] = useState([]);
  useEffect(() => { api.pods().then(setRows); }, []);
  return (
    <>
      <div className="hero">
        <h1>舱体</h1>
        <p>主舱登记、旁挂 sidecar、运行态与探针旁读。关停后的探针以指纹格重放为灰，不挂旧运行红绿。</p>
      </div>
      <div className="panel">
        <table>
          <thead>
            <tr><th>舱</th><th>镜像</th><th>拉取</th><th>运行</th><th>sidecar</th><th>配额</th><th>探针</th><th>对读指纹</th></tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.id}>
                <td>{r.name}</td>
                <td>{r.image_name}:{r.image_tag}</td>
                <td>{r.pull_state}</td>
                <td><span className={`tag ${r.run_state === "运行中" ? "ok" : "warn"}`}>{r.run_state}</span></td>
                <td>{r.sidecar || "—"}</td>
                <td>{r.cpu_quota}c / {r.mem_quota_mb}MB</td>
                <td><span className={`tag ${probeClass(r.probe_color)}`}>{r.probe_color || "—"} · {r.fail_streak ?? "—"}</span></td>
                <td title={r.fingerprint_hash || ""}>
                  {r.fingerprint_verdict ? (
                    <span className={`tag ${r.fingerprint_state === "完整" ? "ok" : "bad"}`}>
                      {r.fingerprint_verdict} · {(r.fingerprint_hash || "").slice(0, 8)}
                    </span>
                  ) : "—"}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  );
}
