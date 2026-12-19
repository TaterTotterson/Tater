export async function responseJson<T>(response: Response): Promise<T> {
  if (response.ok) {
    return (await response.json()) as T;
  }
  let detail = response.statusText || "Request failed";
  try {
    const body = (await response.json()) as { detail?: unknown; message?: unknown };
    if (typeof body.detail === "string") {
      detail = body.detail;
    } else if (typeof body.message === "string") {
      detail = body.message;
    } else if (Array.isArray(body.detail)) {
      const validationMessages = body.detail.flatMap((item) => {
        if (!item || typeof item !== "object") return [];
        const row = item as { loc?: unknown; msg?: unknown };
        const message = typeof row.msg === "string" ? row.msg.trim() : "";
        if (!message) return [];
        const location = Array.isArray(row.loc)
          ? row.loc.map(String).filter((part) => part !== "body").join(".")
          : "";
        return [location ? `${location}: ${message}` : message];
      });
      if (validationMessages.length) detail = validationMessages.join("; ");
    } else if (body.detail && typeof body.detail === "object") {
      const nested = body.detail as { message?: string; detail?: string };
      detail = nested.message || nested.detail || detail;
    }
  } catch {
    // Keep the HTTP status text when the response is not JSON.
  }
  throw new Error(detail);
}

export async function getJson<T>(endpoint: string, options: { signal?: AbortSignal; cache?: RequestCache } = {}): Promise<T> {
  return responseJson<T>(
    await fetch(endpoint, {
      credentials: "same-origin",
      signal: options.signal,
      cache: options.cache,
      headers: { Accept: "application/json" },
    }),
  );
}

export async function postJson<T>(endpoint: string, body: unknown = {}): Promise<T> {
  return responseJson<T>(
    await fetch(endpoint, {
      method: "POST",
      credentials: "same-origin",
      headers: {
        Accept: "application/json",
        "Content-Type": "application/json",
        ...csrfHeaders(),
      },
      body: JSON.stringify(body),
    }),
  );
}
export function appEndpoint(path: string): string {
  return `${window.location.pathname.replace(/\/+$/, "")}${path}`;
}

export function csrfHeaders(): Record<string, string> {
  const value = document.cookie.split(";").map(part => part.trim()).find(part => part.startsWith("tater_webui_csrf="));
  return value ? { "X-Tater-CSRF": decodeURIComponent(value.slice(value.indexOf("=") + 1)) } : {};
}
