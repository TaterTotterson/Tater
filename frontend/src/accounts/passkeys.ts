// WebAuthn's browser API uses binary buffers; the server uses base64url JSON.
function decode(value: string): Uint8Array<ArrayBuffer> {
  const raw = atob(value.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - value.length % 4) % 4));
  return Uint8Array.from(raw, char => char.charCodeAt(0));
}
function encode(value: ArrayBuffer | null): string | null {
  if (value === null) return null;
  return btoa(String.fromCharCode(...new Uint8Array(value))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
export async function usePasskey(options: Record<string, any>, register = false): Promise<Record<string, any>> {
  if (!window.isSecureContext || !window.PublicKeyCredential) throw new Error("Passkeys need a compatible browser at Tater's HTTPS public URL.");
  const publicKey: Record<string, any> = { ...options, challenge: decode(options.challenge) };
  if (register) {
    publicKey.user = { ...options.user, id: decode(options.user.id) };
    publicKey.excludeCredentials = (options.excludeCredentials || []).map((row: any) => ({ ...row, id: decode(row.id) }));
  } else {
    publicKey.allowCredentials = (options.allowCredentials || []).map((row: any) => ({ ...row, id: decode(row.id) }));
  }
  const credential = (register
    ? await navigator.credentials.create({ publicKey: publicKey as unknown as PublicKeyCredentialCreationOptions })
    : await navigator.credentials.get({ publicKey: publicKey as unknown as PublicKeyCredentialRequestOptions })) as PublicKeyCredential | null;
  if (!credential) throw new Error("Passkey request was cancelled.");
  const result: Record<string, any> = { id: credential.id, rawId: encode(credential.rawId), type: credential.type,
    authenticatorAttachment: credential.authenticatorAttachment, clientExtensionResults: credential.getClientExtensionResults() };
  if (register) {
    const response = credential.response as AuthenticatorAttestationResponse;
    result.response = { clientDataJSON: encode(response.clientDataJSON), attestationObject: encode(response.attestationObject), transports: response.getTransports?.() || [] };
  } else {
    const response = credential.response as AuthenticatorAssertionResponse;
    result.response = { clientDataJSON: encode(response.clientDataJSON), authenticatorData: encode(response.authenticatorData), signature: encode(response.signature), userHandle: encode(response.userHandle) };
  }
  return result;
}
