// The television's service in place of Tauri: the same commands, over HTTP on the television
// itself. Loaded before the page, which looks for the bridge at its start.

async function invoke<T>(command: string, args: Record<string, unknown> = {}): Promise<T> {
  const response = await fetch(`/invoke/${command}`, {
    method: "POST",
    headers: { "Content-Type": "application/json", "X-Mixtape": "1" },
    body: JSON.stringify(args),
  });
  if (!response.ok) throw new Error((await response.text()) || `${command}: ${response.status}`);
  if (response.headers.get("Content-Type") === "application/octet-stream") return (await response.arrayBuffer()) as unknown as T;
  const answer = (await response.json()) as T;
  // The service cannot steer the page: it names Home Assistant's login page, which sends the
  // browser back to the service.
  if (command === "login_start") window.location.href = String(answer);
  return answer;
}

window.__TAURI__ = { core: { invoke } };
window.MIXTAPE_CARD_ORIGIN = "";

// Chrome 68
const element = Element.prototype as { replaceChildren?: (...nodes: (Node | string)[]) => void };
element.replaceChildren ??= function (this: Element, ...nodes: (Node | string)[]): void {
  while (this.lastChild) this.lastChild.remove();
  this.append(...nodes);
};

// A weak device: without blur and moving backgrounds, unless chosen otherwise in the card.
const DISPLAY = "cloudless_mixtape_tv_display";
try {
  const prefs = JSON.parse(localStorage.getItem("cloudless_mixtape_prefs") ?? "{}") as { display?: Record<string, unknown> };
  if (!localStorage.getItem(DISPLAY)) {
    localStorage.setItem("cloudless_mixtape_prefs", JSON.stringify({ ...prefs, display: { effects: "lite", ...prefs.display } }));
    localStorage.setItem(DISPLAY, "1");
  }
} catch {
  // no storage: the card shows its usual look
}
