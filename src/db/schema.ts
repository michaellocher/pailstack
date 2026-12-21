import { ValidationError } from '../errors.ts';

/** Minimal Standard Schema v1 surface, so zod / valibot / arktype schemas plug in without a dependency. */
export interface StandardSchemaV1<Output = unknown> {
  readonly '~standard': {
    readonly version: 1;
    readonly vendor: string;
    readonly validate: (
      value: unknown,
    ) =>
      | { readonly value: Output; readonly issues?: undefined }
      | { readonly issues: readonly { readonly message: string }[] }
      | Promise<{ readonly value: Output; readonly issues?: undefined } | { readonly issues: readonly { readonly message: string }[] }>;
  };
}

/** Either a Standard Schema or a plain parse function that returns the value or throws. */
export type Schema<T> = StandardSchemaV1<T> | ((input: unknown) => T);

export async function parse<T>(schema: Schema<T> | undefined, input: unknown): Promise<T> {
  if (!schema) return input as T;
  if (typeof schema === 'function') {
    try {
      return schema(input);
    } catch (error) {
      if (error instanceof ValidationError) throw error;
      throw new ValidationError(Error.isError(error) ? error.message : String(error), [], { cause: error });
    }
  }
  const result = await schema['~standard'].validate(input);
  if (result.issues) {
    throw new ValidationError(result.issues.map((i) => i.message).join('; '), result.issues);
  }
  return result.value;
}
