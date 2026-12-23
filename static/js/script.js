/* ==========================================================================
   Travel Go — Interactive Frontend Controller (Vanilla JS + Flask REST APIs)
   ========================================================================== */

const TG = (() => {
  const CURRENCY_META = window.TRAVEL_GO_CURRENCIES || {
    USD: { symbol: "$", rate: 1.0 },
    EUR: { symbol: "€", rate: 0.92 },
    GBP: { symbol: "£", rate: 0.79 },
    INR: { symbol: "₹", rate: 83.5 },
  };

  function getCurrency() {
    return localStorage.getItem("tg_currency") || (window.TRAVEL_GO_USER?.preferred_currency) || "USD";
  }

  function formatMoney(usdAmount) {
    const code = getCurrency();
    const meta = CURRENCY_META[code] || CURRENCY_META.USD;
    const val = Number(usdAmount || 0) * Number(meta.rate || 1);
    const decimals = code === "INR" ? 0 : 2;
    return `${meta.symbol}${val.toLocaleString(undefined, {
      minimumFractionDigits: decimals,
      maximumFractionDigits: decimals,
    })}`;
  }

  function refreshAllPrices() {
    document.querySelectorAll("[data-price-usd]").forEach((el) => {
      el.textContent = formatMoney(el.getAttribute("data-price-usd"));
    });
  }

  function escapeHtml(str) {
    return String(str ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;")
      .replaceAll("'", "&#39;");
  }

  async function api(url, options = {}) {
    const cfg = {
      headers: { "Content-Type": "application/json", ...(options.headers || {}) },
      ...options,
    };
    const res = await fetch(url, cfg);
    let data = {};
    try {
      data = await res.json();
    } catch {
      data = {};
    }
    if (!res.ok) {
      const err = new Error(data.error || `Request failed (${res.status})`);
      err.status = res.status;
      err.payload = data;
      throw err;
    }
    return data;
  }

  function toast(message, type = "info", timeoutMs = 4500) {
    let wrap = document.getElementById("toast-container");
    if (!wrap) {
      wrap = document.createElement("div");
      wrap.id = "toast-container";
      wrap.className = "toast-container";
      document.body.appendChild(wrap);
    }
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    const icon = type === "success" ? "✓" : type === "error" ? "!" : type === "sns" ? "🔔" : "i";
    el.innerHTML = `<span style="font-weight:800;">${icon}</span><div>${escapeHtml(message)}</div>`;
    wrap.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transition = "opacity 0.25s ease";
      setTimeout(() => el.remove(), 260);
    }, timeoutMs);
  }

  function setUnreadBadge(count) {
    const badge = document.getElementById("nav-notif-badge");
    if (!badge) return;
    if (count > 0) {
      badge.textContent = count > 99 ? "99+" : String(count);
      badge.classList.remove("hidden");
    } else {
      badge.classList.add("hidden");
    }
  }

  async function syncNotifCount() {
    if (!window.TRAVEL_GO_USER) return;
    try {
      const data = await api("/api/auth/me");
      if (data.authenticated) {
        setUnreadBadge(data.unread_notifications || 0);
      }
    } catch {
      // silent
    }
  }

  async function toggleSave(listingId, btnEl) {
    if (!window.TRAVEL_GO_USER) {
      toast("Please sign in to save trips to your wishlist.", "info");
      setTimeout(() => (window.location.href = `/auth?next=${encodeURIComponent(window.location.pathname)}`), 900);
      return;
    }
    try {
      const res = await api(`/api/listings/${encodeURIComponent(listingId)}/save`, { method: "POST" });
      if (btnEl) {
        btnEl.classList.toggle("saved", res.saved);
        btnEl.textContent = res.saved ? "♥" : "♡";
        btnEl.title = res.saved ? "Saved to Wishlist" : "Save trip";
        btnEl.setAttribute("aria-pressed", res.saved ? "true" : "false");
      }
      if (window.TRAVEL_GO_USER) {
        window.TRAVEL_GO_USER.saved_listings = res.saved_listings || [];
      }
      toast(res.message, "success");
    } catch (err) {
      toast(err.message, "error");
    }
  }

  function openModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.add("open");
  }

  function closeModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.remove("open");
  }

  function renderListingCard(item) {
    const savedList = window.TRAVEL_GO_USER?.saved_listings || [];
    const isSaved = savedList.includes(item.listing_id);
    const catLabel = item.category === "flight" ? "Flight" : item.category === "hotel" ? "Hotel" : "Package";
    const unitLabel = item.category === "hotel" ? "per night" : "per traveler";
    const seatsLabel =
      item.category === "flight"
        ? `${item.available_units} seats left`
        : item.category === "hotel"
        ? `${item.available_units} rooms left`
        : `${item.available_units} spots left`;
    const chips = (item.amenities || [])
      .slice(0, 3)
      .map((a) => `<span class="chip">${escapeHtml(a)}</span>`)
      .join("");

    return `
      <article class="card listing-card">
        <div class="card-media">
          <a href="/listings/${encodeURIComponent(item.listing_id)}">
            <img src="${escapeHtml(item.image)}" alt="${escapeHtml(item.title)}" loading="lazy" />
          </a>
          <div class="card-media-top">
            <span class="badge badge-${escapeHtml(item.category)}">${catLabel}</span>
            <button type="button" class="save-heart ${isSaved ? "saved" : ""}"
              title="${isSaved ? "Saved to Wishlist" : "Save trip"}"
              aria-pressed="${isSaved ? "true" : "false"}"
              onclick="TG.toggleSave('${escapeHtml(item.listing_id)}', this)">${isSaved ? "♥" : "♡"}</button>
          </div>
        </div>
        <div class="card-body">
          <div class="card-meta-row">
            <span>${escapeHtml(item.destination)}${item.country ? `, ${escapeHtml(item.country)}` : ""}</span>
            <span class="rating-chip"><span class="star">★</span> ${Number(item.rating || 4.8).toFixed(1)}</span>
          </div>
          <h3 class="card-title">
            <a href="/listings/${encodeURIComponent(item.listing_id)}">${escapeHtml(item.title)}</a>
          </h3>
          <p class="card-sub">${escapeHtml(item.provider)} · ${escapeHtml(item.duration)}</p>
          <div class="chip-row">${chips}</div>
          <div class="card-footer">
            <div class="price-block">
              <small>${unitLabel} · ${escapeHtml(seatsLabel)}</small>
              <strong data-price-usd="${escapeHtml(item.price)}">${formatMoney(item.price)}</strong>
            </div>
            <a class="btn btn-primary btn-sm" href="/listings/${encodeURIComponent(item.listing_id)}">View & Book</a>
          </div>
        </div>
      </article>`;
  }

  function formatDateTime(iso) {
    if (!iso) return "—";
    try {
      return new Date(iso).toLocaleString(undefined, {
        year: "numeric",
        month: "short",
        day: "numeric",
        hour: "2-digit",
        minute: "2-digit",
      });
    } catch {
      return iso;
    }
  }

  function bindGlobalUI() {
    // Mobile nav toggle
    const toggle = document.getElementById("nav-toggle");
    const links = document.getElementById("nav-links");
    if (toggle && links) {
      toggle.addEventListener("click", () => links.classList.toggle("open"));
    }

    // Currency selector
    const currSelect = document.getElementById("currency-switcher");
    if (currSelect) {
      currSelect.value = getCurrency();
      currSelect.addEventListener("change", async () => {
        const code = currSelect.value;
        localStorage.setItem("tg_currency", code);
        refreshAllPrices();
        window.dispatchEvent(new CustomEvent("tg:currency-changed", { detail: code }));
        if (window.TRAVEL_GO_USER) {
          try {
            await api("/api/auth/profile", {
              method: "PUT",
              body: JSON.stringify({ preferred_currency: code }),
            });
          } catch {
            // silent
          }
        }
      });
    }

    // Logout button
    const logoutBtn = document.getElementById("nav-logout-btn");
    if (logoutBtn) {
      logoutBtn.addEventListener("click", async (e) => {
        e.preventDefault();
        try {
          await api("/api/auth/logout", { method: "POST" });
          window.location.href = "/";
        } catch (err) {
          toast(err.message, "error");
        }
      });
    }

    // Close modals when clicking backdrop
    document.querySelectorAll(".modal-backdrop").forEach((backdrop) => {
      backdrop.addEventListener("click", (e) => {
        if (e.target === backdrop) backdrop.classList.remove("open");
      });
    });

    // Promo code copy chips
    document.querySelectorAll("[data-copy-promo]").forEach((chip) => {
      chip.addEventListener("click", () => {
        const code = chip.getAttribute("data-copy-promo");
        navigator.clipboard?.writeText(code).catch(() => {});
        toast(`Promo code ${code} copied! Apply it at checkout.`, "success");
      });
    });

    refreshAllPrices();
  }

  document.addEventListener("DOMContentLoaded", bindGlobalUI);

  return {
    api,
    toast,
    escapeHtml,
    formatMoney,
    refreshAllPrices,
    toggleSave,
    openModal,
    closeModal,
    renderListingCard,
    setUnreadBadge,
    syncNotifCount,
    formatDateTime,
  };
})();
