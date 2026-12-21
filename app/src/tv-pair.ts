// The code to scan with a phone while the television shows its sign-in: the phone signs in on
// Home Assistant's page, and the television follows by itself.

interface Pairing {
  url: string;
  code: { size: number; path: string };
}

let shown = "";

async function refresh(): Promise<void> {
  const signin = document.getElementById("signin")!;
  const box = document.getElementById("scan")!;
  if (signin.hidden || document.hidden) return;
  let pairing: Pairing;
  try {
    pairing = await window.__TAURI__!.core.invoke<Pairing>("pair_start");
  } catch {
    // Without the network there is nothing to scan; the field below stays.
    box.hidden = true;
    shown = "";
    return;
  }
  if (pairing.url === shown) return;
  shown = pairing.url;
  const { size, path } = pairing.code;
  // four modules of light around it, as readers want it
  box.querySelector("svg")!.setAttribute("viewBox", `-4 -4 ${size + 8} ${size + 8}`);
  box.querySelector("path")!.setAttribute("d", path);
  box.hidden = false;
}

window.setInterval(() => void refresh(), 3000);
window.setTimeout(() => void refresh(), 1200);

export {};
