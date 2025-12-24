import { z } from "zod";
import { type PipeErrorResponse, eventIngestReponseData, pipeResponseWithoutData } from "./util";

export type Config = {
  baseUrl?: string;
} & (
  | {
      token: string;
      noop?: never;
    }
  | {
      token?: never;
      noop: true;
    }
);

export class Tinybird {
  private readonly baseUrl: string;
  private readonly token: string;
  private readonly noop: boolean;

  constructor(config: Config) {
    this.baseUrl = config.baseUrl ?? "https://api.tinybird.co";
    if (config.noop) {
      this.token = "";
      this.noop = true;
    } else {
      this.token = config.token;
      this.noop = false;
    }
  }

  private async fetch(
    url: string | URL,
    opts: {
      method: string;
      headers?: Record<string, string>;
      body?: string;
      cache?: RequestCache;
      next?: {
        revalidate?: number;
      };
      /**
       * Timeout in milliseconds for each request attempt.
       * @default 10000
       */
      timeout?: number;
      /**
       * Number of retries for each request attempt.
       * @default 10
       */
      retries?: number;
    }
  ): Promise<unknown> {
    const { timeout = 10000, retries = 10, ...fetchOpts } = opts;

    for (let i = 0; i < retries; i++) {
      // Create a new controller and timeout for each attempt
      const controller = new AbortController();
      const timeoutId = setTimeout(() => controller.abort(), timeout);

      try {
        const res = await fetch(url, {
          ...fetchOpts,
          signal: controller.signal,
        });

        // If we get a successful response, we're done.
        if (res.ok) {
          return await res.json();
        }

        // Handle non-retryable errors by throwing immediately.
        if (res.status === 403) {
          throw new Error("Unauthorized");
        }
        if (res.status >= 400 && res.status < 500 && res.status !== 429) {
          // First try to get the response as text to preserve the full error message
          const responseText = await res.text();
          try {
            const error = JSON.parse(responseText) as PipeErrorResponse;
            throw new Error(error.error);
          } catch {
            // If we can't parse the JSON response, include the raw response text
            throw new Error(`HTTP ${res.status}: ${responseText}`);
          }
        }

        // For retryable errors (429, 5xx), wait and continue the loop.
        if (res.status === 429 || res.status >= 500) {
          await new Promise((r) => setTimeout(r, 1000 + i ** 2 * 50));
        }
      } catch (error) {
        // If the error is a timeout, throw a specific message.
        if (error instanceof Error && error.name === "AbortError") {
          // If we've exhausted retries, throw the timeout error.
          if (i === retries - 1) {
            throw new Error(
              `Tinybird request ${url.toString()} timed out after ${timeout}ms on the final attempt. Please check your network connection and try again.`,
            );
          }
          // Otherwise, we can just let it retry.
          await new Promise((r) => setTimeout(r, 1000 + i ** 2 * 50));
          continue;
        }
        // Re-throw other unexpected errors (e.g., network connection failed)
        throw error;
      } finally {
        // CRITICAL: Always clear the timeout for the current attempt
        // to prevent memory leaks.
        clearTimeout(timeoutId);
      }
    }

    // This is reached only if all 10 retries fail with a retryable status.
    throw new Error(`Tinybird request ${url.toString()} failed after ${retries} retries`);
  }

  public buildPipe<TParameters extends z.ZodSchema<any>, TData extends z.ZodSchema<any>>(req: {
    pipe: string;
    parameters?: TParameters;
    data: TData;
    opts?: {
      cache?: RequestCache;
      /**
       * Nextjs specific options
       */
      next?: {
        /**
         * Number of seconds to revalidate the cache (nextjs specific)
         */
        revalidate?: number;
      };
      /**
       * Timeout in milliseconds for each request attempt.
       * @default 10000
       */
      timeout?: number;
      /**
       * Number of retries for each request attempt.
       * @default 10
       */
      retries?: number;
    };
  }): (
    params: z.input<TParameters>,
  ) => Promise<z.infer<typeof pipeResponseWithoutData> & { data: z.output<TData>[] }> {
    const outputSchema = pipeResponseWithoutData.setKey("data", z.array(req.data));
    return async (params: z.input<TParameters>) => {
      let validatedParams: z.input<TParameters> | undefined = undefined;
      if (req.parameters) {
        const v = req.parameters.safeParse(params);
        if (!v.success) {
          throw new Error(v.error.message);
        }
        validatedParams = v.data;
      }
      if (this.noop) {
        return { meta: [], data: [] };
      }
      const url = new URL(`/v0/pipes/${req.pipe}.json`, this.baseUrl);
      if (validatedParams) {
        for (const [key, value] of Object.entries(validatedParams)) {
          if (typeof value === "undefined" || value === null) {
            continue;
          }
          url.searchParams.set(key, value.toString());
        }
      }
      const res = await this.fetch(url, {
        ...req.opts,
        method: "GET",
        headers: { Authorization: `Bearer ${this.token}` },
      });
      const validatedResponse = outputSchema.safeParse(res);
      if (!validatedResponse.success) {
        throw new Error(validatedResponse.error.message);
      }

      return validatedResponse.data;
    };
  }

  public buildIngestEndpoint<TSchema extends z.ZodSchema<any>>(req: {
    datasource: string;
    event: TSchema;
    wait?: boolean;
  }): (
    events: z.input<TSchema> | z.input<TSchema>[],
  ) => Promise<z.infer<typeof eventIngestReponseData>> {
    return async (events: z.input<TSchema> | z.input<TSchema>[]) => {
      let validatedEvents: z.output<TSchema> | z.output<TSchema>[] | undefined = undefined;
      if (req.event) {
        const v = Array.isArray(events)
          ? req.event.array().safeParse(events)
          : req.event.safeParse(events);
        if (!v.success) {
          throw new Error(v.error.message);
        }
        validatedEvents = v.data;
      }

      if (this.noop) {
        return {
          successful_rows: Array.isArray(validatedEvents) ? validatedEvents.length : 1,
          quarantined_rows: 0,
        };
      }
      const url = new URL("/v0/events", this.baseUrl);
      url.searchParams.set("name", req.datasource);

      if (req.wait) {
        url.searchParams.set("wait", "true");
      }

      const body = (Array.isArray(validatedEvents) ? validatedEvents : [validatedEvents])
        .map((p) => JSON.stringify(p))
        .join("\n");

      const res = await this.fetch(url, {
        method: "POST",
        body,
        headers: { Authorization: `Bearer ${this.token}`, "Content-Type": "application/json" },
      }).catch((err) => {
        // Provide more detailed error information
        const errorDetails = err instanceof Error ? err.message : String(err);
        throw new Error(`Unable to ingest to ${req.datasource}: ${errorDetails}`);
      });

      const validatedResponse = eventIngestReponseData.safeParse(res);

      if (!validatedResponse.success) {
        throw new Error(validatedResponse.error.message);
      }

      return validatedResponse.data;
    };
  }
}
