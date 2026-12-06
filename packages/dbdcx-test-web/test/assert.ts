export function assert(condition: unknown, message: string): asserts condition {
    if (!condition) throw new Error(message);
}

export function assertEqual<T>(actual: T, expected: T, message: string): void {
    const [a, e] = [JSON.stringify(actual), JSON.stringify(expected)];
    assert(a === e, `${message}: expected ${e}, got ${a}`);
}
