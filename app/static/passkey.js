// Passkeys via the browser's own JSON helpers (Chrome/Edge 129+, Firefox 119+, Safari 18.4+); elsewhere the buttons stay hidden
const pkSupported = !!(window.PublicKeyCredential && PublicKeyCredential.parseCreationOptionsFromJSON);

async function pkPost(url, body) {
  const r = await fetch(url, {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body || {})});
  const j = await r.json().catch(() => ({}));
  if (!r.ok || j.ok === false) throw new Error(j.error || "Request failed (" + r.status + ")");
  return j;
}

// step "2fa": as the second step after the password; otherwise a login without password
async function passkeyLogin(step) {
  const opts = await pkPost("/login/passkey/options" + (step ? "?step=" + step : ""));
  const cred = await navigator.credentials.get({publicKey: PublicKeyCredential.parseRequestOptionsFromJSON(opts)});
  location.href = (await pkPost("/login/passkey", cred.toJSON())).redirect;
}

async function passkeyAdd(password, name) {
  const opts = await pkPost("/account/passkey/options", {password});
  const cred = await navigator.credentials.create({publicKey: PublicKeyCredential.parseCreationOptionsFromJSON(opts)});
  await pkPost("/account/passkey", {credential: cred.toJSON(), name});
  location.reload();
}

// buttons: data-passkey="login|2fa|add"; errors go to #pk-error
document.addEventListener("DOMContentLoaded", () => {
  document.querySelectorAll("[data-passkey]").forEach(btn => {
    if (!pkSupported) return;
    const blk = btn.closest(".pk-block") || document.querySelector(".pk-block");
    if (blk) blk.hidden = false;
    btn.addEventListener("click", async e => {
      e.preventDefault();
      const err = document.getElementById("pk-error");
      err.hidden = true;
      try {
        const mode = btn.dataset.passkey;
        if (mode === "add") {
          const f = btn.form;
          if (!f.reportValidity()) return;
          await passkeyAdd(f.elements.current_password.value, f.elements.pk_name.value);
        } else {
          await passkeyLogin(mode === "2fa" ? "2fa" : "");
        }
      } catch (ex) {
        err.textContent = ex.name === "NotAllowedError" ? "Cancelled or timed out" : ex.message;
        err.hidden = false;
      }
    });
  });
});
