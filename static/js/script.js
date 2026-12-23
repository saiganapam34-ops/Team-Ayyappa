/* ==========================================================================
   BLISSFULL ABODES — Shared Frontend Utilities & API Helper
   ========================================================================== */

window.BA = {
  formatINR(value) {
    const num = Number(value || 0);
    return "₹" + num.toLocaleString("en-IN", { maximumFractionDigits: 0 });
  },

  formatDate(iso) {
    if (!iso) return "";
    const d = new Date(iso.length === 10 ? iso + "T00:00:00" : iso);
    if (isNaN(d.getTime())) return iso;
    return d.toLocaleDateString("en-IN", { day: "numeric", month: "short", year: "numeric" });
  },

  escapeHtml(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  },

  toast(message, type = "info") {
    let wrap = document.getElementById("toast-container");
    if (!wrap) {
      wrap = document.createElement("div");
      wrap.id = "toast-container";
      wrap.className = "toast-container";
      document.body.appendChild(wrap);
    }
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    el.textContent = message;
    wrap.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transform = "translateY(8px)";
      el.style.transition = "all 0.2s ease";
      setTimeout(() => el.remove(), 220);
    }, 3800);
  },

  async api(url, options = {}) {
    const opts = {
      headers: { "Content-Type": "application/json", ...(options.headers || {}) },
      credentials: "same-origin",
      ...options,
    };
    const resp = await fetch(url, opts);
    let data = {};
    try {
      data = await resp.json();
    } catch (_) {
      data = {};
    }
    if (!resp.ok) {
      const err = new Error(data.error || `Request failed (${resp.status})`);
      err.status = resp.status;
      err.data = data;
      throw err;
    }
    return data;
  },

  openModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.add("open");
  },

  closeModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.remove("open");
  },

  async logout() {
    try {
      await BA.api("/api/auth/logout", { method: "POST" });
      window.location.href = "/";
    } catch (err) {
      BA.toast(err.message, "error");
    }
  },

  statusLabel(status) {
    return String(status || "").replace(/_/g, " ");
  },

  renderRoomCard(room, queryParams = "") {
    const rating = room.rating_avg ? Number(room.rating_avg).toFixed(1) : "New";
    const availBadge =
      room.is_available === false
        ? `<span class="badge badge-cancelled">${BA.escapeHtml(room.unavailable_reason || "Unavailable")}</span>`
        : `<span class="badge badge-available">Available</span>`;
    const estLine = room.estimated_total
      ? `<div style="font-size:12px;color:var(--sage);margin-bottom:8px;">Est. ${BA.formatINR(room.estimated_total)} total (${room.estimated_nights} night${room.estimated_nights > 1 ? "s" : ""} incl. GST)</div>`
      : "";
    return `
      <article class="room-card">
        <a href="/rooms/${encodeURIComponent(room.room_id)}${queryParams}" class="room-card-img">
          <img src="${BA.escapeHtml(room.image_url)}" alt="${BA.escapeHtml(room.name)}" loading="lazy">
          <div class="room-card-badges">
            <span class="chip-dark">${BA.escapeHtml(room.category)}</span>
            <span class="chip-rating"><span class="star">★</span> ${rating}</span>
          </div>
        </a>
        <div class="room-card-body">
          <div class="room-card-location">${BA.escapeHtml(room.city)} · ${BA.escapeHtml(room.property_name)}</div>
          <h3><a href="/rooms/${encodeURIComponent(room.room_id)}${queryParams}">${BA.escapeHtml(room.name)}</a></h3>
          <p class="room-card-desc">${BA.escapeHtml(room.description)}</p>
          <div class="room-specs">
            <span>Up to ${room.capacity} guests</span>
            <span>${room.size_sqft} sq ft</span>
            <span>${BA.escapeHtml(room.view_type)}</span>
          </div>
          ${estLine}
          <div style="margin-bottom:12px;">${availBadge}</div>
          <div class="room-card-footer">
            <div class="price-tag">
              <strong>${BA.formatINR(room.price_per_night)}</strong>
              <span>/ night</span>
            </div>
            <a href="/rooms/${encodeURIComponent(room.room_id)}${queryParams}" class="btn btn-primary btn-sm">View Suite</a>
          </div>
        </div>
      </article>
    `;
  },
};

document.addEventListener("DOMContentLoaded", () => {
  // Mobile nav toggle
  const toggle = document.getElementById("nav-toggle");
  const navbar = document.getElementById("navbar");
  if (toggle && navbar) {
    toggle.addEventListener("click", () => navbar.classList.toggle("menu-open"));
  }

  // Close modal when clicking backdrop
  document.querySelectorAll(".modal-backdrop").forEach((backdrop) => {
    backdrop.addEventListener("click", (e) => {
      if (e.target === backdrop) backdrop.classList.remove("open");
    });
  });

  // Escape closes modals
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
      document.querySelectorAll(".modal-backdrop.open").forEach((m) => m.classList.remove("open"));
    }
  });
});
