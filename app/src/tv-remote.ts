// The remote control: arrows move the focus to the nearest thing in that direction, OK presses
// it, Back closes what is open. The card lives in nested shadow roots, which the browser's own
// focus order does not help with. The pointer of the Magic Remote works by itself.

const LEFT = 37;
const UP = 38;
const RIGHT = 39;
const DOWN = 40;
const OK = 13;
const BACK = 461;
const ESCAPE = 27;

const FOCUSABLE = 'button, a[href], input, select, textarea, summary, [tabindex], [role="button"], [role="slider"], [role="tab"]';

/** Everything that can take the focus, through all shadow roots. */
function focusables(root: Document | ShadowRoot, out: HTMLElement[] = []): HTMLElement[] {
  root.querySelectorAll<HTMLElement>("*").forEach((element) => {
    if (element.matches(FOCUSABLE) && element.tabIndex >= 0 && !(element as HTMLButtonElement).disabled) out.push(element);
    if (element.shadowRoot) focusables(element.shadowRoot, out);
  });
  return out;
}

function focused(): HTMLElement | null {
  let active = document.activeElement;
  while (active?.shadowRoot?.activeElement) active = active.shadowRoot.activeElement;
  return active && active !== document.body ? (active as HTMLElement) : null;
}

function parent(element: Element): Element | null {
  return element.assignedSlot ?? element.parentElement ?? ((element.getRootNode() as ShadowRoot).host || null);
}

function inside(element: Element, box: Element): boolean {
  for (let at: Element | null = element; at; at = parent(at)) if (at === box) return true;
  return false;
}

/** Whether something else lies over the middle of the element (an open menu, a dialog). */
function covered(element: HTMLElement, box: DOMRect): boolean {
  const x = Math.min(Math.max(box.left + box.width / 2, 1), window.innerWidth - 1);
  const y = Math.min(Math.max(box.top + box.height / 2, 1), window.innerHeight - 1);
  let hit = document.elementFromPoint(x, y);
  while (hit?.shadowRoot) {
    const deeper = hit.shadowRoot.elementFromPoint(x, y);
    if (!deeper || deeper === hit) break;
    hit = deeper;
  }
  return !!hit && !inside(hit, element) && !inside(element, hit);
}

/** The box that scrolls the element up and down, if any. */
function scroller(element: Element): Element | null {
  for (let at = parent(element); at; at = parent(at)) {
    if (at.scrollHeight > at.clientHeight + 1 && /auto|scroll/.test(getComputedStyle(at).overflowY)) return at;
  }
  return null;
}

/** How far a box is in a direction: the way there, and three times what it lies beside it. */
function distance(from: DOMRect, to: DOMRect, key: number): number {
  const across = key === LEFT || key === RIGHT;
  const ahead =
    key === LEFT ? from.left - to.right : key === RIGHT ? to.left - from.right : key === UP ? from.top - to.bottom : to.top - from.bottom;
  const [size, start, end] = across ? [from.width, to.top - from.bottom, from.top - to.bottom] : [from.height, to.left - from.right, from.left - to.right];
  // a little overlap counts as beside each other, more does not lie in that direction
  if (ahead < -Math.min(size, across ? to.width : to.height) / 2) return Infinity;
  const beside = Math.max(0, start, end);
  const middles = across ? Math.abs(from.top + from.height / 2 - to.top - to.height / 2) : Math.abs(from.left + from.width / 2 - to.left - to.width / 2);
  return Math.max(0, ahead) + beside * 3 + middles * 0.1;
}

function move(key: number): boolean {
  const current = focused();
  const from = current?.getBoundingClientRect();
  const list = current && (key === UP || key === DOWN) ? scroller(current) : null;
  let best: HTMLElement | null = null;
  let least = Infinity;
  for (const element of focusables(document)) {
    if (element === current) continue;
    const box = element.getBoundingClientRect();
    if (box.width < 2 || box.height < 2) continue;
    const visible = box.bottom > 0 && box.right > 0 && box.top < window.innerHeight && box.left < window.innerWidth;
    // out of sight only within the list the focus is in: it scrolls there
    const sameList = !!list && inside(element, list);
    if (!visible && !sameList) continue;
    if (getComputedStyle(element).visibility === "hidden") continue;
    if (visible && covered(element, box) && !sameList) continue;
    const far = from ? distance(from, box, key) : box.top + box.left / 10;
    // rather on in the same list than out of it
    const cost = list && !sameList ? far + 400 : far;
    if (cost < least) [best, least] = [element, cost];
  }
  if (!best) return false;
  best.focus({ preventScroll: true });
  best.scrollIntoView({ block: "nearest", inline: "nearest" });
  return true;
}

const typing = (element: HTMLElement | null): boolean =>
  !!element && (element.tagName === "TEXTAREA" || (element.tagName === "INPUT" && !/^(button|checkbox|radio|range|submit)$/.test((element as HTMLInputElement).type)));

window.addEventListener(
  "keydown",
  (event) => {
    const current = focused();
    switch (event.keyCode) {
      case LEFT:
      case RIGHT:
        // the caret in a text, the value of a slider
        if (typing(current) || (current as HTMLInputElement | null)?.type === "range" || current?.getAttribute("role") === "slider") return;
        break;
      case UP:
      case DOWN:
        break;
      case OK:
        if (!current || typing(current) || current.tagName === "SELECT") return;
        event.preventDefault();
        event.stopPropagation();
        if (!event.repeat) current.click();
        return;
      case BACK:
        event.preventDefault();
        back();
        return;
      default:
        return;
    }
    if (move(event.keyCode)) {
      event.preventDefault();
      event.stopPropagation();
    }
  },
  true,
);

/** Back: the card closes its topmost sheet or view on Escape; with nothing open, the app closes. */
function back(): void {
  const target = focused() ?? document.body;
  const escape = new KeyboardEvent("keydown", { key: "Escape", bubbles: true, composed: true, cancelable: true });
  Object.defineProperty(escape, "keyCode", { value: ESCAPE });
  const before = document.querySelector("cloudless-mixtape-panel") ? shape() : "";
  target.dispatchEvent(escape);
  window.setTimeout(() => {
    if (before === shape()) (window as { PalmSystem?: { platformBack?(): void } }).PalmSystem?.platformBack?.();
  }, 400);
}

/** A rough picture of what is open: when Escape changed nothing, nothing was open. */
function shape(): string {
  return String(focusables(document).length);
}

export {};
