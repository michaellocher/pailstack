export class PailstackError extends Error {
  override name = 'PailstackError';
}

export interface StorageErrorOptions extends ErrorOptions {
  /** An earlier attempt (timeout, network error, 5xx after sending) may have taken effect, so the error does not prove the write did not happen. */
  ambiguous?: boolean;
}

/** S3 rejected a conditional request (412, or 409 ConditionalRequestConflict). */
export class PreconditionFailedError extends PailstackError {
  override name = 'PreconditionFailedError';
  readonly key: string;
  /** See StorageErrorOptions.ambiguous: an earlier attempt may have changed the object itself. */
  readonly ambiguous: boolean;
  constructor(key: string, { ambiguous = false, ...options }: StorageErrorOptions = {}) {
    super(`Precondition failed for ${key}`, options);
    this.key = key;
    this.ambiguous = ambiguous;
  }
}

export class StorageError extends PailstackError {
  override name = 'StorageError';
  /** HTTP status, or 0 for network errors and timeouts. */
  readonly status: number;
  readonly code: string;
  /** See StorageErrorOptions.ambiguous. Always true for network errors and timeouts (status 0). */
  readonly ambiguous: boolean;
  constructor(message: string, status: number, code: string, { ambiguous = status === 0, ...options }: StorageErrorOptions = {}) {
    super(message, options);
    this.status = status;
    this.code = code;
    this.ambiguous = ambiguous;
  }
}

export class NotFoundError extends PailstackError {
  override name = 'NotFoundError';
}

/** Domain-level conflict: stale version, duplicate id, unique constraint violation. */
export class ConflictError extends PailstackError {
  override name = 'ConflictError';
}

export class ValidationError extends PailstackError {
  override name = 'ValidationError';
  readonly issues: readonly unknown[];
  constructor(message: string, issues: readonly unknown[] = [], options?: ErrorOptions) {
    super(message, options);
    this.issues = issues;
  }
}

export class LockedError extends PailstackError {
  override name = 'LockedError';
}

/** A streamed upload exceeded its `maxBytes`. */
export class TooLargeError extends PailstackError {
  override name = 'TooLargeError';
  readonly maxBytes: number;
  constructor(maxBytes: number, options?: ErrorOptions) {
    super(`Upload exceeds the limit of ${maxBytes} bytes`, options);
    this.maxBytes = maxBytes;
  }
}

/** Missing, wrong or expired credentials (HTTP 401). The message never says which. */
export class AuthenticationError extends PailstackError {
  override name = 'AuthenticationError';
}

/** Authenticated, but not allowed (HTTP 403). */
export class ForbiddenError extends PailstackError {
  override name = 'ForbiddenError';
}

/** Too many attempts; retry after `retryAfterSeconds` (HTTP 429). */
export class RateLimitedError extends PailstackError {
  override name = 'RateLimitedError';
  readonly retryAfterSeconds: number;
  constructor(message: string, retryAfterSeconds: number, options?: ErrorOptions) {
    super(message, options);
    this.retryAfterSeconds = retryAfterSeconds;
  }
}

/** A dependency (e.g. the identity provider) is temporarily unreachable (HTTP 503). */
export class UnavailableError extends PailstackError {
  override name = 'UnavailableError';
  readonly retryAfterSeconds: number;
  constructor(message: string, retryAfterSeconds = 5, options?: ErrorOptions) {
    super(message, options);
    this.retryAfterSeconds = retryAfterSeconds;
  }
}
