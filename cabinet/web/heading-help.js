/* Provide short, dismissible help beside cabinet headings and disclosure labels. */
let activeHeadingHelp = null;
let headingHelpCount = 0;

/** Close the tooltip and release any temporary click state. */
function closeHeadingHelp() {
  if (!activeHeadingHelp) return;
  activeHeadingHelp.tip.hidden = true;
  activeHeadingHelp = null;
}

/** Keep the tooltip inside the viewport and flip above the button if space is limited. */
function positionHeadingHelp() {
  if (!activeHeadingHelp) return;
  const { button, tip } = activeHeadingHelp;
  const anchor = button.getBoundingClientRect();
  if (!anchor.width || anchor.bottom <= 0 || anchor.top >= window.innerHeight) {
    closeHeadingHelp();
    return;
  }
  const gap = 8;
  const left = Math.max(gap, Math.min(anchor.left, window.innerWidth - tip.offsetWidth - gap));
  const top = anchor.bottom + tip.offsetHeight > window.innerHeight - gap && anchor.top > tip.offsetHeight + gap
    ? anchor.top - tip.offsetHeight : anchor.bottom;
  tip.style.left = `${left}px`;
  tip.style.top = `${top}px`;
}

/** Add a help button that stays beside its heading even when the heading text changes. */
function addHeadingHelp(heading) {
  const wrapper = document.createElement("span");
  wrapper.className = "heading-help";
  const button = document.createElement("button");
  button.type = "button";
  button.className = "heading-help-button";
  const mark = document.createElement("span");
  mark.textContent = "?";
  mark.setAttribute("aria-hidden", "true");
  button.append(mark);
  button.setAttribute("aria-label", "Подсказка");
  const tip = document.createElement("span");
  tip.id = `heading-help-${++headingHelpCount}`;
  tip.className = "heading-help-tip";
  tip.setAttribute("role", "tooltip");
  tip.textContent = heading.dataset.help;
  tip.hidden = true;
  button.setAttribute("aria-describedby", tip.id);
  wrapper.append(button, tip);
  if (heading.localName === "summary") {
    heading.append(wrapper);
  } else {
    const row = document.createElement("div");
    row.className = "heading-help-row";
    heading.before(row);
    row.append(heading, wrapper);
  }

  const show = (pinned = false) => {
    if (activeHeadingHelp?.button !== button) closeHeadingHelp();
    tip.textContent = heading.dataset.help;
    tip.hidden = false;
    activeHeadingHelp = { button, tip, pinned: pinned || activeHeadingHelp?.pinned };
    positionHeadingHelp();
  };
  wrapper.addEventListener("pointerenter", (event) => {
    if (event.pointerType === "mouse") show();
  });
  wrapper.addEventListener("pointerleave", () => {
    if (activeHeadingHelp?.button === button && !activeHeadingHelp.pinned && !button.matches(":focus-visible")) closeHeadingHelp();
  });
  button.addEventListener("focus", () => {
    if (button.matches(":focus-visible")) show();
  });
  button.addEventListener("blur", () => {
    if (activeHeadingHelp?.button === button) closeHeadingHelp();
  });
  button.addEventListener("click", (event) => {
    // Help next to a disclosure label should leave that disclosure at its current state.
    event.preventDefault();
    if (activeHeadingHelp?.button === button && activeHeadingHelp.pinned) closeHeadingHelp();
    else show(true);
  });
  if (heading.localName === "summary") wrapper.addEventListener("click", (event) => event.preventDefault());
}

/** Mount a generated heading and its help inside regular chat and diagnostic views. */
function helpHeading(title, description) {
  const heading = document.createElement("h3");
  heading.textContent = title;
  heading.dataset.help = description;
  const container = document.createDocumentFragment();
  container.append(heading);
  addHeadingHelp(heading);
  return container;
}

document.querySelectorAll("[data-help]").forEach(addHeadingHelp);
document.addEventListener("pointerdown", (event) => {
  if (activeHeadingHelp && !activeHeadingHelp.button.parentElement.contains(event.target)) closeHeadingHelp();
});
document.addEventListener("keydown", (event) => {
  if (event.key === "Escape") closeHeadingHelp();
});
window.addEventListener("scroll", positionHeadingHelp, { capture: true, passive: true });
window.addEventListener("resize", positionHeadingHelp);
