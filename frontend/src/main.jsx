import React, { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";

function Infrastructure() {
  const [status, setStatus] = useState("Checking connectivity…");

  async function refresh() {
    try {
      const response = await fetch("/api/health", { cache: "no-store" });
      if (!response.ok) throw new Error();
      const health = await response.json();
      setStatus(`Connected to ${health.brokers} Kafka brokers and ${health.topics} application topics. Redis is ${health.redis ? "online" : "unavailable"}.`);
    } catch {
      setStatus("Infrastructure health check unavailable.");
    }
  }

  useEffect(() => { refresh(); }, []);
  return <><h1>FraudShield</h1><h2>Infrastructure status</h2>
    <p role="status">{status}</p><button onClick={refresh}>Check again</button></>;
}

createRoot(document.getElementById("root")).render(<Infrastructure />);
