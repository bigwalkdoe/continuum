export class ContinuumError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ContinuumError";
  }
}

export class ConfigurationError extends ContinuumError {
  constructor(message: string) {
    super(message);
    this.name = "ConfigurationError";
  }
}

export class ApiError extends ContinuumError {
  readonly status: number;
  readonly message: string;
  readonly body?: string;

  constructor(status: number, message: string, body?: string) {
    super(`HTTP ${status}: ${message}`);
    this.name = "ApiError";
    this.status = status;
    this.message = message;
    this.body = body;
  }
}

export class TransportError extends ContinuumError {
  readonly cause?: unknown;

  constructor(message: string, cause?: unknown) {
    super(message);
    this.name = "TransportError";
    this.cause = cause;
  }
}