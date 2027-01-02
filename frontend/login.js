const loginForm = document.getElementById("login-form");
const loginError = document.getElementById("login-error");
const usernameInput = document.getElementById("login-username");
const passwordInput = document.getElementById("login-password");

loginForm.addEventListener("submit", async (event) => {
  event.preventDefault();
  loginError.classList.add("hidden");

  try {
    const res = await fetch("/api/login", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        username: usernameInput.value.trim(),
        password: passwordInput.value,
      }),
    });
    const data = await res.json();
    if (!res.ok) {
      loginError.textContent = data.error || "Invalid credentials";
      loginError.classList.remove("hidden");
      return;
    }
    window.location.href = "/";
  } catch {
    loginError.textContent = "Unable to reach server";
    loginError.classList.remove("hidden");
  }
});
