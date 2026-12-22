/* Expandable lightbox for content images and Mermaid diagrams.
 *
 * Zensical renders Mermaid charts inside a closed shadow root on <div class="mermaid">,
 * so when a diagram is expanded we temporarily move the live node into the modal stage
 * (leaving a sized placeholder behind) and return it on close. This preserves the closed
 * shadow DOM, theme variables, and crisp vector rendering.
 */
(function () {
  "use strict";

  const MIN_ZOOM = 0.5;
  const MAX_ZOOM = 4;
  const ZOOM_STEP = 0.25;
  const EXPAND_ICON =
    '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" ' +
    'stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' +
    '<path d="M15 3h6v6M9 21H3v-6M21 3l-7 7M3 21l7-7"/></svg>';
  const CLOSE_ICON =
    '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" ' +
    'stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' +
    '<path d="M18 6 6 18M6 6l12 12"/></svg>';

  let modal = null;
  let stage = null;
  let titleEl = null;
  let zoomLabelEl = null;
  let activePlaceholder = null;
  let activeMermaid = null;
  let activeMermaidPrevStyle = "";
  let activeTrigger = null;
  let activeContent = null;
  let currentZoom = 1;
  let baseWidth = 0;
  let prevBodyOverflow = "";
  let observer = null;

  function ensureModal() {
    if (modal) return modal;

    modal = document.createElement("div");
    modal.className = "rz-lightbox";
    modal.setAttribute("role", "dialog");
    modal.setAttribute("aria-modal", "true");
    modal.setAttribute("aria-hidden", "true");

    modal.innerHTML =
      '<div class="rz-lightbox__bar">' +
        '<span class="rz-lightbox__title"></span>' +
        '<div class="rz-lightbox__controls">' +
          '<button type="button" class="rz-lightbox__btn" data-action="zoom-out" aria-label="Zoom out">&minus;</button>' +
          '<button type="button" class="rz-lightbox__btn rz-lightbox__zoom" data-action="zoom-reset" aria-label="Reset zoom">100%</button>' +
          '<button type="button" class="rz-lightbox__btn" data-action="zoom-in" aria-label="Zoom in">+</button>' +
          '<button type="button" class="rz-lightbox__btn rz-lightbox__close" data-action="close" aria-label="Close">' +
            CLOSE_ICON +
          "</button>" +
        "</div>" +
      "</div>" +
      '<div class="rz-lightbox__viewport">' +
        '<div class="rz-lightbox__stage"></div>' +
      "</div>";

    titleEl = modal.querySelector(".rz-lightbox__title");
    zoomLabelEl = modal.querySelector(".rz-lightbox__zoom");
    stage = modal.querySelector(".rz-lightbox__stage");

    modal.addEventListener("click", (ev) => {
      const btn = ev.target.closest("[data-action]");
      if (btn) {
        const action = btn.getAttribute("data-action");
        if (action === "close") close();
        else if (action === "zoom-in") setZoom(currentZoom + ZOOM_STEP);
        else if (action === "zoom-out") setZoom(currentZoom - ZOOM_STEP);
        else if (action === "zoom-reset") setZoom(1);
        return;
      }
      if (ev.target === modal || ev.target.classList.contains("rz-lightbox__viewport")) {
        close();
      }
    });

    modal.addEventListener(
      "wheel",
      (ev) => {
        if (!ev.ctrlKey && !ev.metaKey) return;
        ev.preventDefault();
        const delta = ev.deltaY < 0 ? ZOOM_STEP : -ZOOM_STEP;
        setZoom(currentZoom + delta);
      },
      { passive: false }
    );

    document.addEventListener("keydown", (ev) => {
      if (!modal || !modal.classList.contains("is-open")) return;
      if (ev.key === "Escape") {
        ev.preventDefault();
        close();
      } else if (ev.key === "+" || ev.key === "=") {
        ev.preventDefault();
        setZoom(currentZoom + ZOOM_STEP);
      } else if (ev.key === "-") {
        ev.preventDefault();
        setZoom(currentZoom - ZOOM_STEP);
      } else if (ev.key === "0") {
        ev.preventDefault();
        setZoom(1);
      }
    });

    document.body.appendChild(modal);
    return modal;
  }

  function applyZoom() {
    if (!activeContent) return;
    zoomLabelEl.textContent = Math.round(currentZoom * 100) + "%";
    if (activeMermaid) {
      activeMermaid.style.width = Math.round(baseWidth * currentZoom) + "px";
      activeMermaid.style.maxWidth = "none";
      if ("zoom" in activeMermaid.style) {
        activeMermaid.style.zoom = String(currentZoom);
        activeMermaid.style.width = Math.round(baseWidth) + "px";
      }
    } else if (activeContent.tagName === "IMG") {
      activeContent.style.width = Math.round(baseWidth * currentZoom) + "px";
      activeContent.style.maxWidth = "none";
      activeContent.style.maxHeight = currentZoom <= 1 ? "calc(100vh - 7rem)" : "none";
    }
  }

  function setZoom(next) {
    currentZoom = Math.min(MAX_ZOOM, Math.max(MIN_ZOOM, Math.round(next * 100) / 100));
    applyZoom();
  }

  function openImage(img, trigger) {
    ensureModal();
    close();

    const clone = document.createElement("img");
    clone.className = "rz-lightbox__img";
    clone.src = img.currentSrc || img.src;
    clone.alt = img.alt || "";

    titleEl.textContent = img.alt || "Image";
    stage.innerHTML = "";
    stage.appendChild(clone);

    const vw = window.innerWidth - 64;
    const natW = img.naturalWidth || img.getBoundingClientRect().width || 800;
    baseWidth = Math.max(Math.min(natW * 1.25, vw, 1600), Math.min(vw, 900));
    activeContent = clone;
    activeTrigger = trigger || img;
    currentZoom = 1;
    applyZoom();
    showModal();
  }

  function openMermaid(mermaidEl, trigger) {
    ensureModal();
    close();

    const rect = mermaidEl.getBoundingClientRect();
    const placeholder = document.createElement("div");
    placeholder.className = "rz-lightbox__placeholder";
    placeholder.style.width = rect.width + "px";
    placeholder.style.height = rect.height + "px";

    activeMermaid = mermaidEl;
    activePlaceholder = placeholder;
    activeMermaidPrevStyle = mermaidEl.getAttribute("style") || "";
    activeTrigger = trigger || mermaidEl;

    mermaidEl.parentNode.insertBefore(placeholder, mermaidEl);

    titleEl.textContent = "Diagram";
    stage.innerHTML = "";
    stage.appendChild(mermaidEl);
    mermaidEl.classList.add("rz-lightbox__mermaid");

    const vw = window.innerWidth - 80;
    baseWidth = Math.max(rect.width, Math.min(vw, 1400));
    activeContent = mermaidEl;
    currentZoom = 1;
    applyZoom();
    showModal();
  }

  function showModal() {
    prevBodyOverflow = document.body.style.overflow;
    document.body.style.overflow = "hidden";
    modal.classList.add("is-open");
    modal.setAttribute("aria-hidden", "false");
    const closeBtn = modal.querySelector("[data-action='close']");
    if (closeBtn) closeBtn.focus();
  }

  function close() {
    if (!modal || !modal.classList.contains("is-open")) return;

    if (activeMermaid && activePlaceholder && activePlaceholder.parentNode) {
      activeMermaid.classList.remove("rz-lightbox__mermaid");
      if (activeMermaidPrevStyle) {
        activeMermaid.setAttribute("style", activeMermaidPrevStyle);
      } else {
        activeMermaid.removeAttribute("style");
      }
      activePlaceholder.parentNode.replaceChild(activeMermaid, activePlaceholder);
    }

    stage.innerHTML = "";
    modal.classList.remove("is-open");
    modal.setAttribute("aria-hidden", "true");
    document.body.style.overflow = prevBodyOverflow;

    const trigger = activeTrigger;
    activeMermaid = null;
    activePlaceholder = null;
    activeMermaidPrevStyle = "";
    activeContent = null;
    activeTrigger = null;

    if (trigger && typeof trigger.focus === "function" && document.contains(trigger)) {
      trigger.focus();
    }
  }

  function isExpandableImage(img) {
    if (img.dataset.rzZoomable === "false") return false;
    if (img.closest("a, .rz-lightbox, .rz-logo-card, .rz-expand-wrap")) return false;
    if (img.classList.contains("twemoji") || img.classList.contains("emojione")) return false;
    if (/(^|\/)logo(-animated)?\.svg(\?|#|$)/.test(img.getAttribute("src") || "")) return false;
    return true;
  }

  function wrapElement(el, kind, label) {
    if (el.closest(".rz-expand-wrap") || el.closest(".rz-lightbox")) return;

    const wrap = document.createElement("div");
    wrap.className = "rz-expand-wrap rz-expand-wrap--" + kind;
    el.parentNode.insertBefore(wrap, el);
    wrap.appendChild(el);

    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "rz-expand-btn";
    btn.setAttribute("aria-label", label);
    btn.setAttribute("title", label);
    btn.innerHTML = EXPAND_ICON;
    wrap.appendChild(btn);

    const open = (ev) => {
      if (ev.target.closest("a")) return;
      ev.preventDefault();
      ev.stopPropagation();
      if (kind === "mermaid") openMermaid(el, btn);
      else openImage(el, btn);
    };

    btn.addEventListener("click", open);
    el.addEventListener("click", open);
  }

  function enhance() {
    close();
    const root = document.querySelector(".md-content__inner");
    if (!root) return;

    root.querySelectorAll("div.mermaid").forEach((el) => {
      wrapElement(el, "mermaid", "Expand diagram");
    });

    root.querySelectorAll("img").forEach((img) => {
      if (isExpandableImage(img)) {
        wrapElement(img, "image", "Expand image");
      }
    });

    if (observer) observer.disconnect();
    observer = new MutationObserver((mutations) => {
      for (const m of mutations) {
        for (const node of m.addedNodes) {
          if (node.nodeType !== 1) continue;
          if (node.matches && node.matches("div.mermaid")) {
            wrapElement(node, "mermaid", "Expand diagram");
          } else if (node.querySelectorAll) {
            node.querySelectorAll("div.mermaid").forEach((el) => {
              wrapElement(el, "mermaid", "Expand diagram");
            });
          }
          if (node.matches && node.matches("img") && isExpandableImage(node)) {
            wrapElement(node, "image", "Expand image");
          }
        }
      }
    });
    observer.observe(root, { childList: true, subtree: true });
  }

  if (typeof window.document$ !== "undefined" && window.document$.subscribe) {
    window.document$.subscribe(enhance);
  } else if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", enhance);
  } else {
    enhance();
  }
})();
