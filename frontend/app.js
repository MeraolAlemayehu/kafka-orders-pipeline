const state = {
  filter: "all",
  isPoisonMode: false,
  streaming: false,
  csrfToken: "",
  latestData: null,
};

const el = {
  kafkaPill: document.getElementById("kafka-pill"),
  kafkaStatusText: document.getElementById("kafka-status-text"),
  modelStatusText: document.getElementById("model-status-text"),
  executionMode: document.getElementById("execution-mode"),
  btnStreamToggle: document.getElementById("btn-stream-toggle"),
  btnSampleBatch: document.getElementById("btn-sample-batch"),
  btnReset: document.getElementById("btn-reset"),
  btnLogout: document.getElementById("btn-logout"),
  orderForm: document.getElementById("order-form"),
  inputOrderId: document.getElementById("input-order-id"),
  inputCustomerId: document.getElementById("input-customer-id"),
  inputItem: document.getElementById("input-item"),
  inputCustomItem: document.getElementById("input-custom-item"),
  inputQuantity: document.getElementById("input-quantity"),
  inputUnitPrice: document.getElementById("input-unit-price"),
  inputRawPayload: document.getElementById("input-raw-payload"),
  poisonBox: document.getElementById("poison-box"),
  orderTotalBadge: document.getElementById("order-total-badge"),
  btnGenId: document.getElementById("btn-gen-id"),
  inventoryList: document.getElementById("inventory-list"),
  eventFeed: document.getElementById("event-feed"),
  toast: document.getElementById("toast"),
  kpiPayOk: document.getElementById("kpi-pay-ok"),
  kpiPayFail: document.getElementById("kpi-pay-fail"),
  kpiInvOk: document.getElementById("kpi-inv-ok"),
  kpiInvFail: document.getElementById("kpi-inv-fail"),
  kpiRiskHigh: document.getElementById("kpi-risk-high"),
  kpiDlq: document.getElementById("kpi-dlq"),
};

function generateOrderId() {
  const hex = Math.random().toString(16).slice(2, 10);
  return `ord-${hex}`;
}

function showToast(message) {
  el.toast.textContent = message;
  el.toast.classList.remove("hidden");
  clearTimeout(showToast._timer);
  showToast._timer = setTimeout(() => {
    el.toast.classList.add("hidden");
  }, 3200);
}

function updateTotalPreview() {
  if (state.isPoisonMode) {
    el.orderTotalBadge.textContent = "RAW BYTES";
    return;
  }
  const qty = Number(el.inputQuantity.value);
  const price = Number(el.inputUnitPrice.value);
  if (!Number.isFinite(qty) || !Number.isFinite(price)) {
    el.orderTotalBadge.textContent = "Invalid";
    return;
  }
  el.orderTotalBadge.textContent = `$${(qty * price).toFixed(2)}`;
}

function setPoisonMode(enabled) {
  state.isPoisonMode = enabled;
  el.poisonBox.classList.toggle("hidden", !enabled);
  updateTotalPreview();
}

function applyPreset(preset) {
  setPoisonMode(false);
  el.inputOrderId.value = generateOrderId();

  if (preset === "normal") {
    el.inputCustomerId.value = "customer-001";
    el.inputItem.value = "coffee";
    el.inputCustomItem.classList.add("hidden");
    el.inputQuantity.value = "2";
    el.inputUnitPrice.value = "4.50";
  } else if (preset === "high-value") {
    el.inputCustomerId.value = "customer-003";
    el.inputItem.value = "sandwich";
    el.inputCustomItem.classList.add("hidden");
    el.inputQuantity.value = "12";
    el.inputUnitPrice.value = "9.50";
  } else if (preset === "over-stock") {
    el.inputCustomerId.value = "customer-001";
    el.inputItem.value = "muffin";
    el.inputCustomItem.classList.add("hidden");
    el.inputQuantity.value = "15";
    el.inputUnitPrice.value = "3.25";
  } else if (preset === "invalid-fields") {
    el.inputCustomerId.value = "";
    el.inputItem.value = "__custom__";
    el.inputCustomItem.classList.remove("hidden");
    el.inputCustomItem.value = "spaceship";
    el.inputQuantity.value = "-2";
    el.inputUnitPrice.value = "0";
  } else if (preset === "poison-pill") {
    setPoisonMode(true);
  }

  updateTotalPreview();
}

function matchesFilter(topic) {
  if (state.filter === "all") return true;
  if (state.filter === "payment") return topic.startsWith("payments.");
  if (state.filter === "inventory") return topic.startsWith("inventory.");
  if (state.filter === "risk") return topic === "orders.risk_scored";
  if (state.filter === "dlq") return topic === "orders.dlq";
  return true;
}

function escapeHtml(value) {
  return String(value)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function formatEventCard(entry) {
  const { topic, payload, source, received_at } = entry;
  const timeStr = new Date(received_at).toLocaleTimeString();

  let cardClass = "ok";
  let badgeClass = "badge-ok";
  let badgeText = "OK";
  let summary = "";
  let detail = "";

  if (topic === "payments.completed") {
    badgeText = "PAYMENT OK";
    summary = `Order <strong>${escapeHtml(payload.order_id)}</strong> · Customer <code>${escapeHtml(payload.customer_id)}</code> charged <strong>$${Number(payload.amount).toFixed(2)}</strong>`;
  } else if (topic === "payments.failed") {
    cardClass = "fail";
    badgeClass = "badge-fail";
    badgeText = "PAYMENT FAILED";
    summary = `Order <strong>${escapeHtml(payload.order_id)}</strong> · Customer <code>${escapeHtml(payload.customer_id)}</code> declined`;
    detail = payload.reason || "Exceeds limit";
  } else if (topic === "inventory.reserved") {
    badgeText = "STOCK RESERVED";
    summary = `Order <strong>${escapeHtml(payload.order_id)}</strong> · Reserved <strong>${payload.quantity}x ${escapeHtml(payload.item)}</strong> (remaining: ${payload.remaining})`;
  } else if (topic === "inventory.rejected") {
    cardClass = "warn";
    badgeClass = "badge-warn";
    badgeText = "STOCK REJECTED";
    summary = `Order <strong>${escapeHtml(payload.order_id)}</strong> · ${payload.quantity}x ${escapeHtml(payload.item)}`;
    detail = payload.reason || "Insufficient stock";
  } else if (topic === "orders.risk_scored") {
    const level = String(payload.risk_level || "low").toUpperCase();
    cardClass = level === "HIGH" ? "fail" : level === "MEDIUM" ? "warn" : "risk";
    badgeClass = level === "HIGH" ? "badge-fail" : level === "MEDIUM" ? "badge-warn" : "badge-risk";
    badgeText = `RISK ${level}`;
    summary = `Order <strong>${escapeHtml(payload.order_id)}</strong> · Score <strong>${Number(payload.risk_score).toFixed(4)}</strong> · Anomaly: <strong>${payload.is_anomaly}</strong>`;
    detail = `customer_order_count=${payload.customer_order_count} | model=${payload.model_version}`;
  } else if (topic === "orders.dlq") {
    cardClass = "fail";
    badgeClass = "badge-fail";
    badgeText = "DLQ";
    summary = `Dead-lettered from <code>${escapeHtml(payload.source_topic)}[${payload.source_partition}]@${payload.source_offset}</code>`;
    detail = `Errors: ${JSON.stringify(payload.errors)} | Payload: ${JSON.stringify(payload.payload)}`;
  } else {
    summary = escapeHtml(JSON.stringify(payload));
  }

  return `
    <article class="event-card ${cardClass}">
      <div class="event-top">
        <div class="event-badges">
          <span class="badge ${badgeClass}">${badgeText}</span>
          <span class="topic-tag">${escapeHtml(topic)}</span>
        </div>
        <span class="event-meta">${escapeHtml(source)} · ${escapeHtml(timeStr)}</span>
      </div>
      <div class="event-body">${summary}</div>
      ${detail ? `<div class="event-detail">${escapeHtml(detail)}</div>` : ""}
    </article>
  `;
}

function renderState(data) {
  state.latestData = data;
  if (data.csrf_token) {
    state.csrfToken = data.csrf_token;
  }

  // Status pills
  if (data.kafka_connected) {
    el.kafkaPill.className = "pill pill-online";
    el.kafkaStatusText.textContent = `Kafka Live (${data.bootstrap_servers})`;
  } else {
    el.kafkaPill.className = "pill pill-sim";
    el.kafkaStatusText.textContent = "Broker Offline · Local Sim Ready";
  }
  el.modelStatusText.textContent = data.model_loaded
    ? "IsolationForest: Loaded"
    : "IsolationForest: Missing";

  state.streaming = Boolean(data.streaming);
  el.btnStreamToggle.classList.toggle("active", state.streaming);
  el.btnStreamToggle.textContent = state.streaming ? "Stop Live Stream" : "Start Live Stream";

  // KPIs
  el.kpiPayOk.textContent = data.stats.payments_completed;
  el.kpiPayFail.textContent = data.stats.payments_failed;
  el.kpiInvOk.textContent = data.stats.inventory_reserved;
  el.kpiInvFail.textContent = data.stats.inventory_rejected;
  el.kpiRiskHigh.textContent = data.stats.risk_high;
  el.kpiDlq.textContent = data.stats.dlq_count;

  // Inventory bars
  const invEntries = Object.entries(data.inventory || {});
  el.inventoryList.innerHTML = invEntries
    .map(([item, qty]) => {
      const maxQty = data.default_inventory?.[item] || 50;
      const pct = Math.max(0, Math.min(100, (qty / maxQty) * 100));
      const lowClass = pct <= 25 ? "low" : "";
      return `
        <div class="inv-item">
          <div class="inv-top">
            <span class="inv-name">${escapeHtml(item)}</span>
            <span class="inv-qty">${qty} / ${maxQty}</span>
          </div>
          <div class="inv-bar-track">
            <div class="inv-bar-fill ${lowClass}" style="width: ${pct}%"></div>
          </div>
        </div>
      `;
    })
    .join("");

  // Event stream
  const filtered = (data.events || []).filter((entry) => matchesFilter(entry.topic));
  if (filtered.length === 0) {
    el.eventFeed.innerHTML = `
      <div class="empty-state">
        <p>No matching events yet.</p>
        <span>Click <strong>Run Sample Batch (7)</strong> or submit an order on the left.</span>
      </div>
    `;
  } else {
    el.eventFeed.innerHTML = filtered.map(formatEventCard).join("");
  }
}

async function fetchState() {
  try {
    const res = await fetch("/api/state");
    if (res.status === 401) {
      window.location.href = "/login";
      return;
    }
    if (!res.ok) return;
    const data = await res.json();
    renderState(data);
  } catch {
    // Ignore transient poll errors during shutdown/restart
  }
}

async function postJson(url, payload) {
  const res = await fetch(url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "X-CSRF-Token": state.csrfToken,
    },
    body: JSON.stringify(payload),
  });
  if (res.status === 401) {
    window.location.href = "/login";
    throw new Error("Session expired");
  }
  const data = await res.json();
  if (!res.ok) {
    throw new Error(data.error || "Request failed");
  }
  return data;
}

// Event Listeners
el.btnGenId.addEventListener("click", () => {
  el.inputOrderId.value = generateOrderId();
});

el.inputItem.addEventListener("change", () => {
  const isCustom = el.inputItem.value === "__custom__";
  el.inputCustomItem.classList.toggle("hidden", !isCustom);
});

el.inputQuantity.addEventListener("input", updateTotalPreview);
el.inputUnitPrice.addEventListener("input", updateTotalPreview);

document.querySelectorAll(".preset-chip").forEach((btn) => {
  btn.addEventListener("click", () => applyPreset(btn.dataset.preset));
});

document.querySelectorAll(".tab").forEach((tab) => {
  tab.addEventListener("click", () => {
    document.querySelectorAll(".tab").forEach((t) => t.classList.remove("active"));
    tab.classList.add("active");
    state.filter = tab.dataset.filter;
    if (state.latestData) {
      renderState(state.latestData);
    }
  });
});

el.orderForm.addEventListener("submit", async (event) => {
  event.preventDefault();
  const mode = el.executionMode.value;
  try {
    if (state.isPoisonMode) {
      const result = await postJson("/api/orders", {
        mode,
        raw_payload: el.inputRawPayload.value,
      });
      showToast(`Poison pill sent (${result.mode})`);
    } else {
      const itemVal =
        el.inputItem.value === "__custom__"
          ? el.inputCustomItem.value
          : el.inputItem.value;
      const orderId = el.inputOrderId.value.trim() || generateOrderId();
      el.inputOrderId.value = generateOrderId();

      const order = {
        order_id: orderId,
        customer_id: el.inputCustomerId.value.trim(),
        item: itemVal,
        quantity: Number(el.inputQuantity.value),
        unit_price: Number(el.inputUnitPrice.value),
        created_at: new Date().toISOString(),
      };
      const result = await postJson("/api/orders", { mode, order });
      showToast(`Submitted ${orderId} (${result.mode})`);
    }
    await fetchState();
  } catch (err) {
    showToast(`Error: ${err.message}`);
  }
});

el.btnStreamToggle.addEventListener("click", async () => {
  try {
    if (state.streaming) {
      await postJson("/api/stream/stop", {});
      showToast("Live random stream stopped");
    } else {
      const mode = el.executionMode.value;
      await postJson("/api/stream/start", { mode, interval_ms: 800 });
      showToast("Live random byte & order stream started");
    }
    await fetchState();
  } catch (err) {
    showToast(`Error: ${err.message}`);
  }
});

el.btnSampleBatch.addEventListener("click", async () => {
  try {
    const mode = el.executionMode.value;
    const result = await postJson("/api/orders/sample-batch", { mode });
    showToast(`Submitted ${result.submitted} sample orders`);
    await fetchState();
  } catch (err) {
    showToast(`Error: ${err.message}`);
  }
});

el.btnReset.addEventListener("click", async () => {
  try {
    await postJson("/api/reset", {});
    showToast("Reset SQLite inventory & cleared event stream");
    await fetchState();
  } catch (err) {
    showToast(`Error: ${err.message}`);
  }
});

el.btnLogout.addEventListener("click", async () => {
  try {
    await postJson("/api/logout", {});
  } finally {
    window.location.href = "/login";
  }
});

// Initialize
el.inputOrderId.value = generateOrderId();
updateTotalPreview();
fetchState();
setInterval(fetchState, 650);
