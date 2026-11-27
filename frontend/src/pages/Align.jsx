import React, { useEffect, useState } from "react";
import { api } from "../api";

const shortHash = (h) => (h ? h.slice(0, 12) : "—");

export default function Align() {
  const [data, setData] = useState(null);
  const [evidence, setEvidence] = useState(null);
  const [busyPod, setBusyPod] = useState(null);
  const [message, setMessage] = useState("");

  const load = () => api.align().then(setData);
  useEffect(() => { load(); }, []);

  const showEvidence = async (podId) => {
    const ev = await api.raceEvidence(podId);
    setEvidence(ev);
    setMessage(`已读取 ${podId} 号舱的关停信封、探活信封、先后栈与指纹格`);
  };

  const collide = async (podId) => {
    setBusyPod(podId);
    setMessage(`正在让 ${podId} 号舱的关停与探活同舱对砸…`);
    try {
      const result = await api.collideShutdownProbe({ pod_id: podId, color: "绿", stack_timeout_sec: 2 });
      setEvidence(result.证据);
      setMessage(
        `对砸完成：关停=${result.关停?.state || result.关停?.error}，探活=${result.探活?.state || result.探活?.error}`
      );
      await load();
    } finally {
      setBusyPod(null);
    }
  };

  const timeoutDrill = async (podId) => {
    setBusyPod(podId);
    setMessage(`正在演练 ${podId} 号舱先后栈超时与整笔回滚…`);
    try {
      const result = await api.drillStackTimeout({ pod_id: podId, color: "红", probe_timeout_sec: 0.05 });
      setEvidence(result.证据);
      setMessage(`超时演练完成：${result.关停?.state || result.关停?.error} / ${result.探活?.state || result.探活?.error}`);
      await load();
    } finally {
      setBusyPod(null);
    }
  };

  const rollback = async (podId) => {
    setBusyPod(podId);
    try {
      const ev = await api.rollbackDoubleTrace(podId);
      if (ev?.ok === false || ev?.错误) {
        setEvidence(ev);
        setMessage(`回滚未执行：${ev.错误 || "核验未通过"}`);
        return;
      }
      setEvidence(ev);
      setMessage("双痕迹已按关停前快照回滚");
      await load();
    } finally {
      setBusyPod(null);
    }
  };

  const replay = async (podId) => {
    setBusyPod(podId);
    try {
      const fp = await api.replayFingerprint(podId);
      setMessage(`指纹格已重放：${fp.state || fp.verdict} ${shortHash(fp.fingerprint_hash)}`);
      await showEvidence(podId);
      await load();
    } finally {
      setBusyPod(null);
    }
  };

  if (!data) return <div className="panel">正在读取对读屏…</div>;

  return (
    <>
      <div className="hero">
        <h1>对读屏</h1>
        <p>
          策略：{data.竞态策略}。指纹格把关停信封、探活信封、先后栈和回滚记录绑成同一哈希；
          半截指纹可由信封重放修复。
        </p>
      </div>

      <div className="panel">
        <div className="row-actions">
          {data.舱体投影.map((p) => (
            <span key={`act-${p.id}`} className="race-actions">
              <strong>{p.name}</strong>
              <button className="btn" disabled={busyPod === p.id} onClick={() => collide(p.id)}>
                同舱对砸
              </button>
              <button className="btn" disabled={busyPod === p.id} onClick={() => timeoutDrill(p.id)}>
                栈超时演练
              </button>
              <button className="btn" disabled={busyPod === p.id} onClick={() => showEvidence(p.id)}>
                证据
              </button>
              <button className="btn" disabled={busyPod === p.id} onClick={() => replay(p.id)}>
                重放指纹
              </button>
              <button className="btn danger" disabled={busyPod === p.id} onClick={() => rollback(p.id)}>
                回滚双痕迹
              </button>
            </span>
          ))}
        </div>
        {message ? <p className="race-message">{message}</p> : null}
      </div>

      <div className="panel">
        <table>
          <thead>
            <tr>
              <th>舱</th><th>运行</th><th>探针</th><th>镜像</th><th>最近启停</th>
              <th>指纹格 / 互证 ID</th><th>操作</th>
            </tr>
          </thead>
          <tbody>
            {data.舱体投影.map((r) => (
              <tr key={r.id}>
                <td>{r.name}</td>
                <td><span className={`tag ${r.run_state === "运行中" ? "ok" : "warn"}`}>{r.run_state}</span></td>
                <td>
                  <span className={`tag ${r.probe_color === "绿" ? "ok" : r.probe_color === "灰" ? "muted" : "bad"}`}>
                    {r.probe_color} · {r.fail_streak}
                  </span>
                </td>
                <td>{r.pull_state}</td>
                <td>{r.last_order_status || "—"} {r.last_order_note || ""}</td>
                <td>
                  <div className="fingerprint-cell" title={r.fingerprint_hash || ""}>
                    <span className={`tag ${r.fingerprint_state === "完整" ? "ok" : "bad"}`}>
                      {r.fingerprint_state || "无指纹"} · {r.fingerprint_verdict || "待重放"}
                    </span>
                    <code>{shortHash(r.fingerprint_hash)}</code>
                    <small>
                      SE#{r.shutdown_envelope_id || "—"} / PE#{r.probe_envelope_id || "—"} /
                      栈#{r.stack_id || "—"} / RB#{r.rollback_id || "—"}
                    </small>
                  </div>
                </td>
                <td>
                  <button className="btn" onClick={() => showEvidence(r.id)}>互证</button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      {evidence ? (
        <div className="panel evidence-panel">
          <h2>信封 / 先后栈 / 指纹格互证</h2>
          {evidence.核验 ? (
            <p className={`tag ${evidence.核验.ok ? "ok" : "bad"}`}>
              {evidence.核验.ok ? "核验通过" : "核验未过"}：{evidence.核验.conclusion}
            </p>
          ) : null}
          <div className="evidence-grid">
            <section>
              <h3>关停信封（{evidence.关停信封?.length ?? 0}）</h3>
              {evidence.关停信封?.map((x) => (
                <div key={x.id} className="evidence-line">
                  SE#{x.id} <code>{x.envelope_no}</code><br />
                  {x.state} · epoch {x.epoch} · fp {shortHash(x.fingerprint_hash)}
                </div>
              )) || "—"}
            </section>
            <section>
              <h3>探活信封（{evidence.探活信封?.length ?? 0}）</h3>
              {evidence.探活信封?.map((x) => (
                <div key={x.id} className="evidence-line">
                  PE#{x.id} → SE#{x.shutdown_envelope_id || "—"} / 栈#{x.stack_id || "—"}<br />
                  请求 {x.requested_color}/{x.requested_fail_streak} → 有效 {x.effective_color}/{x.effective_fail_streak}
                  <br />{x.state}
                </div>
              )) || "—"}
            </section>
            <section>
              <h3>先后栈（{evidence.先后栈?.length ?? 0}）</h3>
              {evidence.先后栈?.map((x) => (
                <div key={x.id} className="evidence-line">
                  栈#{x.id} · SE#{x.shutdown_envelope_id} · PE#{x.probe_envelope_id}<br />
                  pos {x.position} · {x.state}
                </div>
              )) || "—"}
            </section>
            <section>
              <h3>回滚记录（{evidence.回滚记录?.length ?? 0}）</h3>
              {evidence.回滚记录?.map((x) => (
                <div key={x.id} className="evidence-line">
                  RB#{x.id} · {x.kind}<br />{x.state} · fp {shortHash(x.fingerprint_hash)}
                </div>
              )) || "—"}
            </section>
          </div>
          <details>
            <summary>原始证据 JSON</summary>
            <pre className="evidence-json">{JSON.stringify(evidence, null, 2)}</pre>
          </details>
        </div>
      ) : null}
    </>
  );
}
