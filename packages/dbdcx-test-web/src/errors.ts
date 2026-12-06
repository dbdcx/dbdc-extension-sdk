/// The message and the stack of an error. The stack begins with the message only in Chromium.
export function errorText(error: unknown): string {
    if (!(error instanceof Error)) return String(error);
    const stack = error.stack ?? '';
    return stack.includes(error.message) ? stack : `${error}\n${stack}`;
}
